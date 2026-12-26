mod buffer;

#[cfg(feature = "python-extension")]
use std::collections::HashMap;
use std::collections::VecDeque;
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use pyo3::conversion::IntoPyObject;
use pyo3::exceptions::{PyKeyError, PyRuntimeError};
use pyo3::prelude::PyModuleMethods;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyModule};
use pyo3_async_runtimes::tokio::future_into_py;
use tokio::sync::Mutex;
use tokio::sync::mpsc;
use tracing::info;
use tracing_subscriber::EnvFilter;

use nextmini::node::conductor::Conductor;
use nextmini::node::config::LocalConfig;
#[cfg(feature = "python-extension")]
use nextmini::node::controller::interface::ControllerInterfaceHandle;
use nextmini::node::packet::Packet;
use nextmini::node::processor::ProcessorHandle;
use nextmini::node::python::interface::{
    PayloadDelivery as RustPayloadDelivery, PythonDelivery, PythonEvent, PythonInterfaceHandle,
};
#[cfg(feature = "python-extension")]
use nextmini::node::session;
use nextmini::node::session::api::deterministic_multicast_session_id;
#[cfg(feature = "python-extension")]
use nextmini::node::session::api::{LosslessRuntimeHandle, LosslessSessionHandle, SessionOutcome};
#[cfg(feature = "python-extension")]
use nextmini::node::session::runtime::TbpSenderSpec;
use nextmini::node::{NodeId, NodeIdExt};
#[cfg(feature = "python-extension")]
use nextmini_messages::DataplaneToController;

pub use crate::buffer::{PacketBuilder, PacketView};

static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
static TRACING: OnceLock<()> = OnceLock::new();

#[cfg(feature = "python-extension")]
type BufferRegistry = Arc<Mutex<HashMap<u64, Arc<Mutex<Vec<u8>>>>>>;
#[cfg(feature = "python-extension")]
type SessionRegistry = Arc<Mutex<HashMap<u64, LosslessSessionHandle>>>;

#[cfg(feature = "python-extension")]
async fn store_session_handle(
    session_registry: &SessionRegistry,
    session: LosslessSessionHandle,
) -> u64 {
    let session_id = session.id();
    let mut guard = session_registry.lock().await;
    guard.insert(session_id, session);
    session_id
}

/// Removes a session's sink buffer when dropped while armed (failed or cancelled waits), so a
/// sink pre-sized to the whole object never leaks.
#[cfg(feature = "python-extension")]
struct PurgeBufferOnDrop {
    buffer_registry: BufferRegistry,
    session_id: u64,
    armed: bool,
}

#[cfg(feature = "python-extension")]
impl Drop for PurgeBufferOnDrop {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Ok(mut guard) = self.buffer_registry.try_lock() {
            guard.remove(&self.session_id);
            return;
        }
        let buffer_registry = self.buffer_registry.clone();
        let session_id = self.session_id;
        rt().spawn(async move {
            buffer_registry.lock().await.remove(&session_id);
        });
    }
}

/// Waits for one session. Cancel-safe: if this future is dropped mid-wait (e.g. a cancelled
/// asyncio task), the session is aborted; a session that does not complete (aborted, timed
/// out, or cancelled) also loses its sink buffer.
#[cfg(feature = "python-extension")]
async fn wait_for_session_handle(
    mut session: LosslessSessionHandle,
    timeout_ms: Option<u64>,
    buffer_registry: BufferRegistry,
) -> bool {
    let mut abort_guard = session.abort_on_drop();
    let mut purge_guard = PurgeBufferOnDrop {
        buffer_registry,
        session_id: session.id(),
        armed: true,
    };
    let completed = if let Some(ms) = timeout_ms {
        match tokio::time::timeout(Duration::from_millis(ms), session.wait()).await {
            Ok(outcome) => outcome == SessionOutcome::Completed,
            Err(_) => {
                session.abort();
                let _ = session.wait().await;
                false
            }
        }
    } else {
        session.wait().await == SessionOutcome::Completed
    };
    abort_guard.disarm();
    // a completed session keeps its buffer for get_data_buffer
    purge_guard.armed = !completed;
    completed
}

/// IP address of `node_id` in the user-space subnet, or `None` outside it.
fn checked_node_ip(node_id: usize, base_addr: Ipv4Addr, netmask: Ipv4Addr) -> Option<Ipv4Addr> {
    let base = u32::from(base_addr);
    let mask = u32::from(netmask);
    let ip = base.checked_add(u32::try_from(node_id).ok()?)?;
    (base & mask == ip & mask).then_some(Ipv4Addr::from(ip))
}

/// TBP options of one `send_data*` call.
#[derive(Default)]
struct SendOptions {
    block_size: Option<usize>,
    src_port: Option<u16>,
    dst_port: Option<u16>,
    epoch: u64,
    ready_grace_ms: Option<u64>,
    trees: Option<Vec<Vec<(usize, usize)>>>,
    directed_edges: Option<Vec<(usize, usize)>>,
    use_tbp: Option<bool>,
}

fn rt() -> &'static tokio::runtime::Runtime {
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("nextmini-py")
            .build()
            .expect("unable to create tokio runtime for nextmini_py")
    })
}

fn init_tracing_subscriber() {
    TRACING.get_or_init(|| {
        let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug"));
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_thread_ids(true)
            .with_target(true)
            .try_init();
    });
}

static PY_MESSAGE_ID_SEQ: AtomicU64 = AtomicU64::new(1);

#[pyclass]
struct PacketReceiver {
    inner: Arc<Mutex<mpsc::Receiver<PythonDelivery>>>,
}

#[pymethods]
impl PacketReceiver {
    #[pyo3(signature = (timeout_ms=None))]
    fn recv(&self, timeout_ms: Option<u64>, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        let inner = self.inner.clone();
        let maybe_delivery = Python::detach(py, move || {
            rt().block_on(async move {
                match timeout_ms {
                    Some(ms) => tokio::time::timeout(
                        std::time::Duration::from_millis(ms),
                        inner.lock().await.recv(),
                    )
                    .await
                    .unwrap_or_default(),
                    None => inner.lock().await.recv().await,
                }
            })
        });
        maybe_delivery
            .map(|delivery| delivery_to_pyobject(py, delivery))
            .transpose()
    }

    fn recv_async<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let delivery = inner.lock().await.recv().await;
            Python::attach(|py| {
                delivery
                    .map(|delivery| delivery_to_pyobject(py, delivery))
                    .transpose()
            })
        })
    }
}

fn delivery_to_pyobject(py: Python<'_>, delivery: PythonDelivery) -> PyResult<Py<PyAny>> {
    // PythonDelivery is now just PayloadDelivery (type alias)
    let obj = Py::new(py, PyPayloadDelivery::from(delivery))?;

    Ok(obj.into_pyobject(py)?.unbind().into())
}

#[pyclass(name = "PayloadDelivery")]
struct PyPayloadDelivery {
    buffer: PacketView,
    flow_id: u128,
    src_ip: String,
    dst_ip: String,
    src_port: u16,
    dst_port: u16,
    message_id: Option<u64>,
    total_len: Option<u32>,
    fragment_count: Option<u16>,
}

#[pymethods]
impl PyPayloadDelivery {
    #[getter]
    fn payload<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.buffer.inner.as_ref())
    }

    #[getter]
    fn frozen_payload(&self) -> PacketView {
        self.buffer.clone()
    }

    #[getter]
    fn flow_id(&self) -> u128 {
        self.flow_id
    }

    #[getter]
    fn src_ip(&self) -> &str {
        &self.src_ip
    }

    #[getter]
    fn dst_ip(&self) -> &str {
        &self.dst_ip
    }

    #[getter]
    fn src_port(&self) -> u16 {
        self.src_port
    }

    #[getter]
    fn dst_port(&self) -> u16 {
        self.dst_port
    }

    #[getter]
    fn message_id(&self) -> Option<u64> {
        self.message_id
    }

    #[getter]
    fn total_len(&self) -> Option<u32> {
        self.total_len
    }

    #[getter]
    fn fragment_count(&self) -> Option<u16> {
        self.fragment_count
    }
}

impl From<RustPayloadDelivery> for PyPayloadDelivery {
    fn from(payload: RustPayloadDelivery) -> Self {
        Self {
            buffer: PacketView::from_bytes(payload.bytes),
            flow_id: payload.flow_id,
            src_ip: payload.src_ip.to_string(),
            dst_ip: payload.dst_ip.to_string(),
            src_port: payload.src_port,
            dst_port: payload.dst_port,
            message_id: payload.message_id,
            total_len: payload.total_len,
            fragment_count: payload.fragment_count,
        }
    }
}

#[pyclass]
struct Dataplane {
    cfg: LocalConfig,
    py_if: PythonInterfaceHandle,
    processor: ProcessorHandle,
    controller: ControllerInterfaceHandle,
    _conductor_task: tokio::task::JoinHandle<()>,
    #[cfg(feature = "python-extension")]
    lossless_runtime: Option<LosslessRuntimeHandle>,
    #[cfg(feature = "python-extension")]
    session_registry: SessionRegistry,
    #[cfg(feature = "python-extension")]
    buffer_registry: BufferRegistry,
    event_stash: Arc<Mutex<VecDeque<PythonEvent>>>,
    /// Latched once any waiter observed `TopologyReady`: later `wait_for_topology_ready` calls
    /// return at once (the controller sends it once per node registration).
    topology_ready_seen: Arc<AtomicBool>,
}

/// What a waiter does with an event it did not ask for: `TopologyReady` only latches `seen`
/// (it is never stashed, so repeats cannot pile up); every other event is stashed for a later
/// waiter. Returns whether to stash it.
fn stash_unmatched_event(event: &PythonEvent, topology_ready_seen: &AtomicBool) -> bool {
    if matches!(event, PythonEvent::TopologyReady) {
        topology_ready_seen.store(true, Ordering::Release);
        return false;
    }
    true
}

impl Dataplane {
    #[cfg(feature = "python-extension")]
    fn remember_session(&self, session: LosslessSessionHandle) -> u64 {
        rt().block_on(store_session_handle(&self.session_registry, session))
    }

    /// Whether a session requesting `use_tbp` runs TBP on this node.
    fn effective_use_tbp(&self, use_tbp: Option<bool>) -> PyResult<bool> {
        match use_tbp {
            Some(true) if !self.cfg.tbp_enabled() => Err(PyRuntimeError::new_err(
                "use_tbp=True but TBP is not enabled in this node's configuration \
                 (lossless_runtime_config.tbp.enabled)",
            )),
            Some(requested) => Ok(requested),
            None => Ok(self.cfg.tbp_enabled()),
        }
    }

    /// Explicit TBP sender spec for `send_data` overrides: `directed_edges` (else the
    /// configured `tbp.directed_edges`) and `trees` (else the trees installed for
    /// `(group_id, this node)` by `set_group_routes[_multi]`). Without overrides the runtime
    /// resolves the same spec itself from `group_id` (see `SenderRequest::group_id`).
    #[cfg(feature = "python-extension")]
    fn tbp_sender_spec(
        &self,
        group_id: u64,
        trees: Option<Vec<Vec<(usize, usize)>>>,
        directed_edges: Option<Vec<(usize, usize)>>,
    ) -> PyResult<TbpSenderSpec> {
        let family_trees: Vec<(u16, Vec<(usize, usize)>)> = match trees {
            Some(trees) => trees
                .into_iter()
                .enumerate()
                .map(|(index, edges)| {
                    u16::try_from(index)
                        .map(|tree_id| (tree_id, edges))
                        .map_err(|_| PyRuntimeError::new_err("too many trees (at most 65536)"))
                })
                .collect::<PyResult<_>>()?,
            None => self
                .controller
                .group_tree_topologies(group_id, self.cfg.node_id)
                .unwrap_or_default()
                .into_iter()
                .map(|tree| {
                    let edges = tree
                        .edges
                        .into_iter()
                        .map(|(u, v)| (u as usize, v as usize))
                        .collect();
                    (tree.tree_id, edges)
                })
                .collect(),
        };
        let directed_edges: Vec<[usize; 2]> = match directed_edges {
            Some(edges) => edges.into_iter().map(|(u, v)| [u, v]).collect(),
            None => self.cfg.lossless_runtime_config.tbp.directed_edges.clone(),
        };
        Ok(TbpSenderSpec::from_config(&directed_edges, family_trees))
    }

    /// Shared body of `send_data` and `send_data_from_file`.
    fn send_source(
        &self,
        group_id: u64,
        dest_ip: &str,
        receiver_ids: Vec<usize>,
        source: Bytes,
        options: SendOptions,
    ) -> PyResult<u64> {
        #[allow(unused_variables)]
        let dest_ip_addr = parse_ipv4(dest_ip)?;
        if receiver_ids.is_empty() {
            return Err(PyRuntimeError::new_err(
                "receiver_ids must contain at least one entry.",
            ));
        }
        let use_tbp = self.effective_use_tbp(options.use_tbp)?;
        let runtime_config = &self.cfg.lossless_runtime_config;
        let block_size = options
            .block_size
            .unwrap_or_else(|| runtime_config.effective_default_block_size(use_tbp));
        if block_size == 0 {
            return Err(PyRuntimeError::new_err("block_size must be positive."));
        }

        let total_bytes = source.len() as u64;
        if total_bytes == 0 {
            return Err(PyRuntimeError::new_err(
                "source is empty; nothing to transmit.",
            ));
        }

        // Both sides derive the same single-use session id from (group, source, epoch).
        #[allow(unused_variables)]
        let sid = deterministic_multicast_session_id(group_id, self.cfg.node_id, options.epoch);
        #[cfg(feature = "python-extension")]
        {
            if let Some(handle) = &self.lossless_runtime {
                let sp = options.src_port.unwrap_or(self.cfg.user_space_client_port);
                let dp = options.dst_port.unwrap_or(self.cfg.user_space_server_port);
                let session_cfg = session::runtime::SessionConfig {
                    session_id: sid,
                    block_size,
                };
                let route = session::runtime::TransportRoute {
                    src_ip: self
                        .cfg
                        .node_id
                        .ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask),
                    dst_ip: dest_ip_addr,
                    src_port: sp,
                    dst_port: dp,
                };
                let overrides = options.trees.is_some() || options.directed_edges.is_some();
                let tbp = if use_tbp && overrides {
                    Some(self.tbp_sender_spec(group_id, options.trees, options.directed_edges)?)
                } else {
                    None
                };
                let cfg = session::runtime::SenderRequest {
                    session: session_cfg,
                    route,
                    // TBP tree windows set the rate; the token bucket is legacy-only
                    pacing: if use_tbp {
                        None
                    } else {
                        runtime_config.data_bucket.clone()
                    },
                    receiver_ids,
                    total_bytes,
                    source_buffer: source,
                    ready_grace_ms: options
                        .ready_grace_ms
                        .unwrap_or(runtime_config.ready_grace_ms),
                    peer_report_timeout_ms: runtime_config.peer_report_timeout_ms,
                    tbp,
                    use_tbp: Some(use_tbp),
                    group_id: Some(group_id),
                };
                let session = rt().block_on(handle.start_sender(cfg)).map_err(|err| {
                    PyRuntimeError::new_err(format!(
                        "lossless sender preflight rejected session {sid}: {err}"
                    ))
                })?;
                return Ok(self.remember_session(session));
            }
        }

        #[cfg(not(feature = "python-extension"))]
        let _ = (total_bytes, options);

        Ok(sid)
    }

    #[cfg(feature = "python-extension")]
    fn remember_buffer_sink(&self, session_id: u64, buf: Arc<Mutex<Vec<u8>>>) {
        let mut guard = rt().block_on(self.buffer_registry.lock());
        guard.insert(session_id, buf);
    }
}

/// Memory-map `path` read-only and expose it as zero-copy `Bytes`.
fn map_file_bytes(path: &std::path::Path) -> PyResult<Bytes> {
    let file = std::fs::File::open(path).map_err(|err| {
        PyRuntimeError::new_err(format!("failed to open {}: {err}", path.display()))
    })?;
    let meta = file.metadata().map_err(|err| {
        PyRuntimeError::new_err(format!("failed to stat {}: {err}", path.display()))
    })?;
    if meta.len() == 0 {
        return Err(PyRuntimeError::new_err(
            "source is empty; nothing to transmit.",
        ));
    }
    // SAFETY: the mapping is read-only; callers are documented to keep the file unchanged while
    // the session runs, as with any mmap-backed buffer.
    let mmap = unsafe { memmap2::Mmap::map(&file) }.map_err(|err| {
        PyRuntimeError::new_err(format!("failed to mmap {}: {err}", path.display()))
    })?;
    Ok(Bytes::from_owner(mmap))
}

#[pymethods]
impl Dataplane {
    /// Send `buffer` to `receiver_ids` as one lossless session and return its session id.
    ///
    /// `epoch` selects the transfer: session ids are single-use, so every transfer between the
    /// same group and source needs a new epoch, and receivers must pass the same one.
    /// `block_size=None` uses the configured default (TBP: `tbp.default_block_size`, 128 KiB).
    /// TBP only: `ready_grace_ms` bounds the all-or-nothing startup quorum; `trees` (TBP-Family,
    /// lists of directed `(parent, child)` edges) override the trees installed by
    /// `set_group_routes[_multi]`; `directed_edges` override `tbp.directed_edges`.
    /// `use_tbp=None` follows the node configuration; `False` forces a legacy session.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (group_id, dest_ip, receiver_ids, buffer, *, block_size=None, src_port=None, dst_port=None, epoch=0, ready_grace_ms=None, trees=None, directed_edges=None, use_tbp=None))]
    fn send_data(
        &self,
        group_id: u64,
        dest_ip: &str,
        receiver_ids: Vec<usize>,
        buffer: PacketView,
        block_size: Option<usize>,
        src_port: Option<u16>,
        dst_port: Option<u16>,
        epoch: u64,
        ready_grace_ms: Option<u64>,
        trees: Option<Vec<Vec<(usize, usize)>>>,
        directed_edges: Option<Vec<(usize, usize)>>,
        use_tbp: Option<bool>,
    ) -> PyResult<u64> {
        self.send_source(
            group_id,
            dest_ip,
            receiver_ids,
            buffer.inner.clone(),
            SendOptions {
                block_size,
                src_port,
                dst_port,
                epoch,
                ready_grace_ms,
                trees,
                directed_edges,
                use_tbp,
            },
        )
    }

    /// Send a file's contents without copying it into Python memory first.
    ///
    /// The file is memory-mapped read-only and handed to the sender as the source buffer, so it
    /// must not be modified or truncated while the session is running.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (group_id, dest_ip, receiver_ids, path, *, block_size=None, src_port=None, dst_port=None, epoch=0, ready_grace_ms=None, trees=None, directed_edges=None, use_tbp=None))]
    fn send_data_from_file(
        &self,
        group_id: u64,
        dest_ip: &str,
        receiver_ids: Vec<usize>,
        path: std::path::PathBuf,
        block_size: Option<usize>,
        src_port: Option<u16>,
        dst_port: Option<u16>,
        epoch: u64,
        ready_grace_ms: Option<u64>,
        trees: Option<Vec<Vec<(usize, usize)>>>,
        directed_edges: Option<Vec<(usize, usize)>>,
        use_tbp: Option<bool>,
    ) -> PyResult<u64> {
        let source = map_file_bytes(&path)?;
        self.send_source(
            group_id,
            dest_ip,
            receiver_ids,
            source,
            SendOptions {
                block_size,
                src_port,
                dst_port,
                epoch,
                ready_grace_ms,
                trees,
                directed_edges,
                use_tbp,
            },
        )
    }

    /// Post a receiver for transfer `epoch` from `source_node_id` (see `send_data`) into an
    /// in-memory buffer; fails at once if that session was already aborted.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (group_id, source_node_id, *, src_port=None, dst_port=None, epoch=0, use_tbp=None))]
    fn receive_data(
        &self,
        group_id: u64,
        source_node_id: usize,
        src_port: Option<u16>,
        dst_port: Option<u16>,
        epoch: u64,
        use_tbp: Option<bool>,
    ) -> PyResult<u64> {
        let use_tbp = self.effective_use_tbp(use_tbp)?;
        #[allow(unused_variables)]
        let sid = deterministic_multicast_session_id(group_id, source_node_id, epoch);
        #[cfg(feature = "python-extension")]
        {
            if let Some(handle) = &self.lossless_runtime {
                let sink_buf = Arc::new(Mutex::new(Vec::new()));
                let route = session::runtime::TransportRoute {
                    src_ip: self
                        .cfg
                        .node_id
                        .ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask),
                    dst_ip: source_node_id
                        .ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask),
                    src_port: src_port.unwrap_or(self.cfg.user_space_client_port),
                    dst_port: dst_port.unwrap_or(self.cfg.user_space_server_port),
                };
                let cfg = session::runtime::ReceiverRequest {
                    session_id: sid,
                    route,
                    local_node_id: self.cfg.node_id,
                    sink_buffer: Some(sink_buf.clone()),
                    sink_file: None,
                    progress: Some(Arc::new(session::runtime::ReceiverProgress::default())),
                    verify_synthetic: false,
                    use_tbp: Some(use_tbp),
                };
                // Direct registration - both sender and receiver compute same session_id
                let session = rt().block_on(handle.start_receiver(cfg)).map_err(|err| {
                    PyRuntimeError::new_err(format!(
                        "lossless receiver start rejected session {sid}: {err}"
                    ))
                })?;
                let session_id = session.id();
                self.remember_buffer_sink(session_id, sink_buf);
                self.remember_session(session);
                return Ok(session_id);
            }
        }

        #[cfg(not(feature = "python-extension"))]
        let _ = (src_port, dst_port);

        Ok(sid)
    }

    /// `receive_data` into `output_path` (written at block offsets as blocks decode).
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (group_id, source_node_id, output_path, *, src_port=None, dst_port=None, epoch=0, use_tbp=None))]
    fn receive_data_to_file(
        &self,
        group_id: u64,
        source_node_id: usize,
        output_path: &str,
        src_port: Option<u16>,
        dst_port: Option<u16>,
        epoch: u64,
        use_tbp: Option<bool>,
    ) -> PyResult<u64> {
        let use_tbp = self.effective_use_tbp(use_tbp)?;
        let sid = deterministic_multicast_session_id(group_id, source_node_id, epoch);
        #[cfg(feature = "python-extension")]
        {
            if let Some(handle) = &self.lossless_runtime {
                let path = std::path::Path::new(output_path);
                if let Some(parent) = path.parent()
                    && !parent.as_os_str().is_empty()
                {
                    std::fs::create_dir_all(parent).map_err(|err| {
                        PyRuntimeError::new_err(format!(
                            "failed to create receiver output directory {parent:?}: {err}"
                        ))
                    })?;
                }
                let file = std::fs::OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .write(true)
                    .open(path)
                    .map_err(|err| {
                        PyRuntimeError::new_err(format!(
                            "failed to open receiver output file {output_path}: {err}"
                        ))
                    })?;
                let route = session::runtime::TransportRoute {
                    src_ip: self
                        .cfg
                        .node_id
                        .ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask),
                    dst_ip: source_node_id
                        .ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask),
                    src_port: src_port.unwrap_or(self.cfg.user_space_client_port),
                    dst_port: dst_port.unwrap_or(self.cfg.user_space_server_port),
                };
                let cfg = session::runtime::ReceiverRequest {
                    session_id: sid,
                    route,
                    local_node_id: self.cfg.node_id,
                    sink_buffer: None,
                    sink_file: Some(Arc::new(Mutex::new(file))),
                    progress: Some(Arc::new(session::runtime::ReceiverProgress::default())),
                    verify_synthetic: false,
                    use_tbp: Some(use_tbp),
                };
                let session = rt().block_on(handle.start_receiver(cfg)).map_err(|err| {
                    PyRuntimeError::new_err(format!(
                        "lossless receiver start rejected session {sid}: {err}"
                    ))
                })?;
                let session_id = session.id();
                self.remember_session(session);
                return Ok(session_id);
            }
        }

        #[cfg(not(feature = "python-extension"))]
        let _ = (src_port, dst_port, output_path);

        Ok(sid)
    }

    /// Awaitable `receive_data` (pre-posting a receiver before the transfer starts).
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (group_id, source_node_id, *, src_port=None, dst_port=None, epoch=0, use_tbp=None))]
    fn receive_data_async<'py>(
        &self,
        py: Python<'py>,
        group_id: u64,
        source_node_id: usize,
        src_port: Option<u16>,
        dst_port: Option<u16>,
        epoch: u64,
        use_tbp: Option<bool>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let use_tbp = self.effective_use_tbp(use_tbp)?;
        let sid = deterministic_multicast_session_id(group_id, source_node_id, epoch);

        #[cfg(feature = "python-extension")]
        {
            if let Some(handle) = &self.lossless_runtime {
                let handle = handle.clone();
                let session_registry = self.session_registry.clone();
                let buffer_registry = self.buffer_registry.clone();
                let sp = src_port.unwrap_or(self.cfg.user_space_client_port);
                let dp = dst_port.unwrap_or(self.cfg.user_space_server_port);
                let local_node_id = self.cfg.node_id;
                let base_addr = self.cfg.user_space_base_addr;
                let netmask = self.cfg.local_netmask;

                return future_into_py(py, async move {
                    let sink_buf = Arc::new(Mutex::new(Vec::new()));
                    let route = session::runtime::TransportRoute {
                        src_ip: local_node_id.ip_addr(base_addr, netmask),
                        dst_ip: source_node_id.ip_addr(base_addr, netmask),
                        src_port: sp,
                        dst_port: dp,
                    };
                    let cfg = session::runtime::ReceiverRequest {
                        session_id: sid,
                        route,
                        local_node_id,
                        sink_buffer: Some(sink_buf.clone()),
                        sink_file: None,
                        progress: Some(Arc::new(session::runtime::ReceiverProgress::default())),
                        verify_synthetic: false,
                        use_tbp: Some(use_tbp),
                    };

                    // Direct registration - both sender and receiver compute same session_id
                    let session = handle.start_receiver(cfg).await.map_err(|err| {
                        PyRuntimeError::new_err(format!(
                            "lossless receiver start rejected session {sid}: {err}"
                        ))
                    })?;
                    let session_id = session.id();
                    // until the handle is stored, a cancelled asyncio task (this future dropped
                    // at an await below) aborts the receiver and drops its sink buffer instead of
                    // leaving a pre-posted receiver nobody can reach
                    let mut abort_guard = session.abort_on_drop();
                    let mut purge_guard = PurgeBufferOnDrop {
                        buffer_registry: buffer_registry.clone(),
                        session_id,
                        armed: true,
                    };

                    {
                        let mut guard = buffer_registry.lock().await;
                        guard.insert(session_id, sink_buf);
                    }

                    let _ = store_session_handle(&session_registry, session).await;
                    abort_guard.disarm();
                    purge_guard.armed = false;

                    Ok(session_id)
                });
            }
        }

        #[cfg(not(feature = "python-extension"))]
        let _ = (src_port, dst_port, use_tbp);

        // Fallback if feature disabled (immediate return)
        future_into_py(py, async move {
            info!("receive_data_async: lossless runtime not available, returning immediate sid");
            Ok(sid)
        })
    }

    /// Block until the session ends (the GIL is released meanwhile); True only when it
    /// completed. A session that did not complete (aborted, or still running at `timeout_ms`,
    /// which aborts it) also drops its receive buffer. Each session can be waited on once.
    #[pyo3(signature = (session_id, timeout_ms=None))]
    fn lossless_wait(
        &self,
        py: Python<'_>,
        session_id: u64,
        timeout_ms: Option<u64>,
    ) -> PyResult<bool> {
        #[cfg(feature = "python-extension")]
        {
            let session_registry = self.session_registry.clone();
            let buffer_registry = self.buffer_registry.clone();
            return Ok(py.detach(move || {
                rt().block_on(async move {
                    let session = session_registry.lock().await.remove(&session_id);
                    match session {
                        Some(session) => {
                            wait_for_session_handle(session, timeout_ms, buffer_registry).await
                        }
                        None => false,
                    }
                })
            }));
        }
        // feature disabled ⇒ nothing to wait for
        #[allow(unreachable_code)]
        {
            let _ = (py, session_id, timeout_ms);
            Ok(false)
        }
    }

    #[pyo3(signature = (session_id, timeout_ms=None))]
    fn lossless_wait_async<'py>(
        &self,
        py: Python<'py>,
        session_id: u64,
        timeout_ms: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        #[cfg(feature = "python-extension")]
        {
            if self.lossless_runtime.is_some() {
                let session_registry = self.session_registry.clone();
                let buffer_registry = self.buffer_registry.clone();
                // cancelling the awaiting task aborts the session (wait_for_session_handle)
                return future_into_py(py, async move {
                    let session = {
                        let mut guard = session_registry.lock().await;
                        guard.remove(&session_id)
                    };
                    let ok = match session {
                        Some(session) => {
                            wait_for_session_handle(session, timeout_ms, buffer_registry).await
                        }
                        None => false,
                    };

                    Ok(ok)
                });
            }
        }
        // Fallback
        future_into_py(py, async move {
            info!("lossless_wait_async: lossless runtime not available, returning false");
            Ok(false)
        })
    }

    #[cfg(feature = "python-extension")]
    #[pyo3(signature = (session_id, consume=true))]
    fn get_data_buffer(&self, session_id: u64, consume: bool) -> PyResult<PacketView> {
        let buf_arc = {
            let guard = rt().block_on(self.buffer_registry.lock());
            guard
                .get(&session_id)
                .cloned()
                .ok_or_else(|| PyKeyError::new_err(format!("no buffer for session {session_id}")))?
        };

        let bytes = {
            let mut guard = rt().block_on(buf_arc.lock());
            if consume {
                Bytes::from(std::mem::take(&mut *guard))
            } else {
                Bytes::copy_from_slice(&guard)
            }
        };

        if consume {
            let mut guard = rt().block_on(self.buffer_registry.lock());
            guard.remove(&session_id);
        }

        Ok(PacketView::from_bytes(bytes))
    }

    /// Abort a session by id (sender or receiver; no wait needed): TBP peers are told, a
    /// pending `lossless_wait` returns False, and the session's receive buffer is dropped.
    /// Session ids are single-use, so the aborted id cannot be started again.
    #[cfg(feature = "python-extension")]
    fn abort_session(&self, py: Python<'_>, session_id: u64) -> PyResult<()> {
        let Some(handle) = self.lossless_runtime.clone() else {
            return Ok(());
        };
        let session_registry = self.session_registry.clone();
        let buffer_registry = self.buffer_registry.clone();
        py.detach(move || {
            rt().block_on(async move {
                handle.abort_session(session_id).await;
                session_registry.lock().await.remove(&session_id);
                buffer_registry.lock().await.remove(&session_id);
            })
        });
        Ok(())
    }

    /// Whether this node runs TBP sessions by default (`lossless_runtime_config.tbp.enabled`).
    fn tbp_enabled(&self) -> bool {
        self.cfg.tbp_enabled()
    }

    /// User-space IP address of `node_id` (as used for session routes).
    fn node_ip(&self, node_id: usize) -> PyResult<String> {
        checked_node_ip(
            node_id,
            self.cfg.user_space_base_addr,
            self.cfg.local_netmask,
        )
        .map(|ip| ip.to_string())
        .ok_or_else(|| {
            PyRuntimeError::new_err(format!(
                "node {node_id} has no address in the user-space subnet {}/{}",
                self.cfg.user_space_base_addr, self.cfg.local_netmask
            ))
        })
    }

    #[new]
    fn new(config_path: &str) -> PyResult<Self> {
        let toml_str = std::fs::read_to_string(config_path)
            .map_err(|e| PyRuntimeError::new_err(format!("failed to read config: {e}")))?;
        let mut initial_cfg = LocalConfig::from_toml_str(&toml_str)
            .map_err(|e| PyRuntimeError::new_err(format!("failed to parse config: {e}")))?;
        initial_cfg.enable_local_interface = false;
        initial_cfg.config_path = config_path.to_string();
        initial_cfg.populate_runtime_defaults();

        let conductor = rt()
            .block_on(async { Conductor::try_new(initial_cfg.clone()).await })
            .map_err(|err| {
                PyRuntimeError::new_err(format!("failed to start the dataplane: {err}"))
            })?;
        let processor = conductor.processor_handle();
        let mut cfg = conductor.local_config();
        cfg.config_path = config_path.to_string();
        let controller = conductor.controller_handle();

        #[cfg(feature = "python-extension")]
        let lossless_runtime = conductor.lossless_runtime_handle();

        // enters the bindings runtime so tokio::spawn inside PythonInterfaceHandle::new() succeeds
        let py_if = {
            let _rt_guard = rt().enter();

            PythonInterfaceHandle::new(cfg.channel_capacity, cfg.channel_backpressure)
        };

        processor.connect_python_interface(py_if.clone());
        rt().block_on(controller.attach_python_interface(py_if.clone()));

        let conductor_task = rt().spawn(async move {
            conductor.run().await;
        });

        #[cfg(feature = "python-extension")]
        let session_registry = Arc::new(Mutex::new(HashMap::new()));
        #[cfg(feature = "python-extension")]
        let buffer_registry = Arc::new(Mutex::new(HashMap::new()));

        Ok(Self {
            cfg,
            py_if,
            processor,
            controller,
            _conductor_task: conductor_task,
            #[cfg(feature = "python-extension")]
            lossless_runtime: Some(lossless_runtime),
            #[cfg(feature = "python-extension")]
            session_registry,
            #[cfg(feature = "python-extension")]
            buffer_registry,
            event_stash: Arc::new(Mutex::new(VecDeque::new())),
            topology_ready_seen: Arc::new(AtomicBool::new(false)),
        })
    }

    #[pyo3(signature = (src_node_id, src_port=None, dst_port=None))]
    fn register_receiver_from_node(
        &self,
        py: Python<'_>,
        src_node_id: usize,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<Py<PacketReceiver>> {
        let src_ip =
            (src_node_id as NodeId).ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask);
        let dst_ip = self.cfg.user_space_address;
        let sp = src_port.unwrap_or(self.cfg.user_space_client_port);
        let dp = dst_port.unwrap_or(self.cfg.user_space_server_port);
        let flow_id = Packet::flow_id_from_parts(src_ip, sp, dst_ip, dp);
        let rx = rt().block_on(self.py_if.register_receiver(flow_id));
        Py::new(
            py,
            PacketReceiver {
                inner: Arc::new(Mutex::new(rx)),
            },
        )
    }

    #[pyo3(signature = (src_node_id, group_ip, src_port=None, dst_port=None))]
    fn register_receiver_for_group(
        &self,
        py: Python<'_>,
        src_node_id: usize,
        group_ip: &str,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<Py<PacketReceiver>> {
        let src_ip =
            (src_node_id as NodeId).ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask);
        let dst_ip = parse_ipv4(group_ip)?;
        let sp = src_port.unwrap_or(self.cfg.user_space_client_port);
        let dp = dst_port.unwrap_or(self.cfg.user_space_server_port);
        let flow_id = Packet::flow_id_from_parts(src_ip, sp, dst_ip, dp);
        let rx = rt().block_on(self.py_if.register_receiver(flow_id));
        Py::new(
            py,
            PacketReceiver {
                inner: Arc::new(Mutex::new(rx)),
            },
        )
    }

    #[pyo3(signature = (dst_node_id, frozen, src_port=None, dst_port=None))]
    fn send_to_node(
        &self,
        dst_node_id: usize,
        frozen: PacketView,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<u64> {
        let body = frozen.inner.clone();

        let src_ip = self.cfg.user_space_address;
        let dst_ip =
            (dst_node_id as NodeId).ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask);
        let sp = src_port.unwrap_or(self.cfg.user_space_client_port);
        let dp = dst_port.unwrap_or(self.cfg.user_space_server_port);
        self.transmit_python_payload(src_ip, dst_ip, sp, dp, body)
    }

    #[pyo3(signature = (label))]
    fn create_group(&self, label: String) -> PyResult<()> {
        rt().block_on(async {
            self.controller
                .send(DataplaneToController::CreateGroup { label })
                .await;
        });
        Ok(())
    }

    #[pyo3(signature = (group_id))]
    fn join_group(&self, group_id: usize) -> PyResult<()> {
        rt().block_on(async {
            self.controller
                .send(DataplaneToController::JoinGroup { group_id })
                .await;
        });
        Ok(())
    }

    #[pyo3(signature = (group_id))]
    fn leave_group(&self, group_id: usize) -> PyResult<()> {
        rt().block_on(async {
            self.controller
                .send(DataplaneToController::LeaveGroup { group_id })
                .await;
        });
        self.emit_python_event(PythonEvent::LocalMemberLeft {
            group_id,
            node_id: self.cfg.node_id,
        });
        Ok(())
    }

    /// Set multicast DAG edges for a group (directed edges).
    ///
    /// Intended for external optimizers (e.g. LP solvers) that want the controller to install a
    /// specific multicast tree without rewriting unicast routes.
    #[pyo3(signature = (group_id, edges))]
    fn set_group_routes(&self, group_id: usize, edges: Vec<(u32, u32)>) -> PyResult<()> {
        rt().block_on(async {
            self.controller
                .send(DataplaneToController::SetGroupRoutes { group_id, edges })
                .await;
        });
        Ok(())
    }

    /// Set multiple multicast trees for a group.
    ///
    /// Each tree is described as `(tree_id, edges)` where `edges` is a list of directed edges
    /// `(from_node_id, to_node_id)`.
    #[pyo3(signature = (group_id, trees))]
    fn set_group_routes_multi(
        &self,
        group_id: usize,
        trees: Vec<(usize, Vec<(u32, u32)>)>,
    ) -> PyResult<()> {
        let trees = trees
            .into_iter()
            .map(|(tree_id, edges)| nextmini_messages::GroupRouteTree {
                tree_id,
                weight: None,
                edges,
            })
            .collect();

        rt().block_on(async {
            self.controller
                .send(DataplaneToController::SetGroupRoutesMulti { group_id, trees })
                .await;
        });
        Ok(())
    }

    #[pyo3(signature = (timeout_ms=None))]
    fn group_is_ready(&self, timeout_ms: Option<u64>) -> PyResult<Option<(usize, String, usize)>> {
        let timeout = timeout_ms.map(Duration::from_millis);
        let matched = self.wait_for_event_matching(timeout, |event| {
            matches!(event, PythonEvent::GroupCreated { .. })
        });

        match matched {
            Some(PythonEvent::GroupCreated {
                group_id,
                src_node_id,
                group_ip,
            }) => Ok(Some((group_id, group_ip.to_string(), src_node_id))),
            _ => Ok(None),
        }
    }

    #[pyo3(signature = (group_id, timeout_ms=None))]
    fn wait_for_local_membership(
        &self,
        group_id: usize,
        timeout_ms: Option<u64>,
    ) -> PyResult<bool> {
        let timeout = timeout_ms.map(Duration::from_millis);
        let local_node = self.cfg.node_id;
        let matched = self.wait_for_event_matching(timeout, |event| {
            matches!(
                event,
                PythonEvent::LocalMemberJoined {
                    group_id: gid,
                    node_id
                } if *gid == group_id && *node_id == local_node
            )
        });

        Ok(matched.is_some())
    }

    #[pyo3(signature = (group_id, src_node_id, min_routes=1, timeout_ms=None))]
    fn wait_for_group_routes(
        &self,
        group_id: usize,
        src_node_id: usize,
        min_routes: usize,
        timeout_ms: Option<u64>,
    ) -> PyResult<bool> {
        let timeout = timeout_ms.map(Duration::from_millis);
        let matched = self.wait_for_event_matching(timeout, |event| {
            matches!(
                event,
                PythonEvent::GroupRoutesInstalled {
                    group_id: gid,
                    src_node_id: sid,
                    routes,
                } if *gid == group_id && *sid == src_node_id && routes.len() >= min_routes
            )
        });

        Ok(matched.is_some())
    }

    /// Waits for the controller's topology-ready signal (every node connected and wired).
    /// Returns True once it was seen (immediately on every later call), False on timeout.
    #[pyo3(signature = (timeout_ms=None))]
    fn wait_for_topology_ready(&self, timeout_ms: Option<u64>) -> PyResult<bool> {
        if self.topology_ready_seen.load(Ordering::Acquire) {
            return Ok(true);
        }
        let timeout = timeout_ms.map(Duration::from_millis);
        let matched = self
            .wait_for_event_matching(timeout, |event| matches!(event, PythonEvent::TopologyReady));
        if matched.is_some() {
            self.topology_ready_seen.store(true, Ordering::Release);
        }

        Ok(matched.is_some() || self.topology_ready_seen.load(Ordering::Acquire))
    }

    /// Returns the local node ID.
    #[getter]
    fn node_id(&self) -> usize {
        self.cfg.node_id
    }

    /// Returns a dictionary with all network configuration for this node.
    /// Useful for throughput testing to get underlay addresses.
    fn get_network_info(&self) -> PyResult<std::collections::HashMap<String, String>> {
        let mut info = std::collections::HashMap::new();
        info.insert("node_id".to_string(), self.cfg.node_id.to_string());
        info.insert(
            "private_network_addr".to_string(),
            self.cfg.private_network_addr.clone(),
        );
        info.insert(
            "public_network_addr".to_string(),
            self.cfg.public_network_addr.clone(),
        );
        info.insert(
            "private_network_port".to_string(),
            self.cfg.private_network_port.clone(),
        );
        info.insert(
            "public_network_port".to_string(),
            self.cfg.public_network_port.clone(),
        );
        info.insert(
            "private_network_interface".to_string(),
            self.cfg.private_network_interface.clone(),
        );
        info.insert(
            "controller_addr".to_string(),
            self.cfg.controller_addr.clone(),
        );
        info.insert(
            "user_space_address".to_string(),
            self.cfg.user_space_address.to_string(),
        );
        Ok(info)
    }
}

impl Dataplane {
    fn transmit_python_payload(
        &self,
        src_ip: Ipv4Addr,
        dst_ip: Ipv4Addr,
        src_port: u16,
        dst_port: u16,
        body: Bytes,
    ) -> PyResult<u64> {
        let message_id = next_py_message_id();
        let packet = Packet::build_ipv4_tcp_packet(src_ip, src_port, dst_ip, dst_port, &body);
        self.processor.process_packet_blocking(packet);

        Ok(message_id)
    }

    fn wait_for_event_matching<F>(
        &self,
        timeout: Option<Duration>,
        mut matcher: F,
    ) -> Option<PythonEvent>
    where
        F: FnMut(&PythonEvent) -> bool,
    {
        let deadline = timeout.map(|dur| Instant::now() + dur);

        // First, check the stash
        {
            let mut stash = rt().block_on(self.event_stash.lock());
            // We need to find the first matching event, remove it, and keep the rest in order.
            // VecDeque doesn't have a "remove_first_matching" that preserves order easily without iteration.
            // We can iterate indices.
            for i in 0..stash.len() {
                if matcher(&stash[i]) {
                    return stash.remove(i);
                }
            }
        }

        // If not found in stash, poll the channel
        loop {
            if let Some(dl) = deadline
                && Instant::now() >= dl
            {
                return None;
            }

            let remaining = deadline.map(|dl| dl.saturating_duration_since(Instant::now()));
            let event = self.recv_event_with_timeout(remaining)?;

            if matcher(&event) {
                return Some(event);
            } else if stash_unmatched_event(&event, &self.topology_ready_seen) {
                // Not a match, stash it at the back
                rt().block_on(self.event_stash.lock()).push_back(event);
            }
        }
    }

    fn recv_event_with_timeout(&self, timeout: Option<Duration>) -> Option<PythonEvent> {
        match timeout {
            Some(duration) => {
                let handle = self.py_if.clone();
                rt().block_on(async {
                    tokio::time::timeout(duration, handle.next_event())
                        .await
                        .ok()
                        .flatten()
                })
            }
            None => rt().block_on(self.py_if.next_event()),
        }
    }

    fn emit_python_event(&self, event: PythonEvent) {
        let handle = self.py_if.clone();
        rt().block_on(async move {
            handle.publish_event(event).await;
        });
    }
}

fn next_py_message_id() -> u64 {
    PY_MESSAGE_ID_SEQ.fetch_add(1, Ordering::Relaxed)
}

#[pymodule]
fn nextmini_py(_py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    init_tracing_subscriber();

    m.add_class::<Dataplane>()?;
    m.add_class::<PacketReceiver>()?;
    m.add_class::<PyPayloadDelivery>()?;
    m.add_class::<PacketView>()?;
    m.add_class::<PacketBuilder>()?;

    Ok(())
}

fn parse_ipv4(addr: &str) -> PyResult<Ipv4Addr> {
    addr.parse::<Ipv4Addr>()
        .map_err(|e| PyRuntimeError::new_err(format!("invalid IPv4 address \"{addr}\": {e}")))
}

#[cfg(test)]
mod topology_ready_tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use nextmini::node::python::interface::PythonEvent;

    use super::stash_unmatched_event;

    /// `TopologyReady` seen by any waiter latches (never stashed, so repeats from a node
    /// re-registration cannot pile up); other events are stashed for their waiters.
    #[test]
    fn topology_ready_latches_and_other_events_are_stashed() {
        let seen = AtomicBool::new(false);
        let joined = PythonEvent::LocalMemberJoined {
            group_id: 1,
            node_id: 2,
        };
        assert!(stash_unmatched_event(&joined, &seen));
        assert!(!seen.load(Ordering::Acquire));
        assert!(!stash_unmatched_event(&PythonEvent::TopologyReady, &seen));
        assert!(seen.load(Ordering::Acquire));
        assert!(!stash_unmatched_event(&PythonEvent::TopologyReady, &seen));
        assert!(seen.load(Ordering::Acquire));
    }
}

#[cfg(test)]
mod node_ip_tests {
    use std::net::Ipv4Addr;

    use super::checked_node_ip;

    #[test]
    fn node_ips_stay_inside_the_subnet() {
        let base = Ipv4Addr::new(10, 0, 0, 0);
        let mask = Ipv4Addr::new(255, 255, 255, 0);
        assert_eq!(
            checked_node_ip(1, base, mask),
            Some(Ipv4Addr::new(10, 0, 0, 1))
        );
        assert_eq!(
            checked_node_ip(254, base, mask),
            Some(Ipv4Addr::new(10, 0, 0, 254))
        );
        assert_eq!(checked_node_ip(256, base, mask), None);
        assert_eq!(checked_node_ip(usize::MAX, base, mask), None);
    }
}

#[cfg(test)]
mod file_source_tests {
    use super::map_file_bytes;

    fn temp_path(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("nextmini-py-{tag}-{}", std::process::id()))
    }

    #[test]
    fn maps_file_contents_without_copying() {
        let path = temp_path("map");
        std::fs::write(&path, b"hello mmap").expect("temp file should write");
        let bytes = map_file_bytes(&path).expect("file should map");
        assert_eq!(&bytes[..], b"hello mmap");
        assert_eq!(&bytes.slice(6..)[..], b"mmap");
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn rejects_empty_file() {
        let path = temp_path("empty");
        std::fs::write(&path, b"").expect("temp file should write");
        assert!(map_file_bytes(&path).is_err());
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn rejects_missing_file() {
        assert!(map_file_bytes(&temp_path("missing")).is_err());
    }
}
