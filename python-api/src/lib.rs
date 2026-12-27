mod buffer;

#[cfg(feature = "python-extension")]
use std::collections::HashMap;
use std::collections::VecDeque;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use pyo3::conversion::IntoPyObject;
use pyo3::exceptions::{PyKeyError, PyRuntimeError};
use pyo3::prelude::PyModuleMethods;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyModule};
use pyo3_async_runtimes::tokio::future_into_py;
use tokio::sync::{Mutex, Notify, mpsc};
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
#[cfg(feature = "python-extension")]
use nextmini::node::session::api::{LosslessRuntimeHandle, LosslessSessionHandle, SessionOutcome};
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

#[cfg(feature = "python-extension")]
async fn wait_for_session_handle(
    session: &mut LosslessSessionHandle,
    timeout_ms: Option<u64>,
) -> PyResult<bool> {
    let result = if let Some(ms) = timeout_ms {
        match tokio::time::timeout(Duration::from_millis(ms), session.wait_result()).await {
            Ok(outcome) => outcome,
            Err(_) => {
                session.abort();
                let _ = session.wait().await;
                return Ok(false);
            }
        }
    } else {
        session.wait_result().await
    };
    result
        .map(|outcome| outcome == SessionOutcome::Completed)
        .map_err(PyRuntimeError::new_err)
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

/// Keep the same future alive across signal checks so a pending send or a timeout
/// is never restarted. Dropping it on KeyboardInterrupt cancels the wait.
fn block_on<F: Future + Send>(py: Python<'_>, future: F) -> PyResult<F::Output>
where
    F::Output: Send,
{
    let mut future = std::pin::pin!(future);
    loop {
        let result = py.detach(|| {
            rt().block_on(async {
                tokio::time::timeout(Duration::from_millis(50), future.as_mut()).await
            })
        });
        match result {
            Ok(value) => return Ok(value),
            Err(_) => py.check_signals()?,
        }
    }
}

fn file_io<T: Send + 'static>(
    py: Python<'_>,
    op: impl FnOnce() -> PyResult<T> + Send + 'static,
) -> PyResult<T> {
    block_on(py, rt().spawn_blocking(op))?
        .map_err(|err| PyRuntimeError::new_err(format!("file operation failed: {err}")))?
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
        let maybe_delivery = block_on(py, async {
            let receive = async { self.inner.lock().await.recv().await };
            match timeout_ms {
                Some(ms) => tokio::time::timeout(Duration::from_millis(ms), receive)
                    .await
                    .unwrap_or_default(),
                None => receive.await,
            }
        })?;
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
    event_stash: EventStash,
}

impl Dataplane {
    #[cfg(feature = "python-extension")]
    fn start_receiver(
        &self,
        handle: &LosslessRuntimeHandle,
        sid: u64,
        source_node_id: usize,
        src_port: Option<u16>,
        dst_port: Option<u16>,
        file: Option<std::fs::File>,
    ) -> impl Future<Output = PyResult<u64>> + use<> {
        let handle = handle.clone();
        let sessions = self.session_registry.clone();
        let buffers = self.buffer_registry.clone();
        let route = session::runtime::TransportRoute {
            src_ip: self
                .cfg
                .node_id
                .ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask),
            dst_ip: source_node_id.ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask),
            src_port: src_port.unwrap_or(self.cfg.user_space_client_port),
            dst_port: dst_port.unwrap_or(self.cfg.user_space_server_port),
        };
        let buffer = file.is_none().then(|| Arc::new(Mutex::new(Vec::new())));
        let cfg = session::runtime::ReceiverRequest {
            session_id: sid,
            route,
            local_node_id: self.cfg.node_id,
            sink_buffer: buffer.clone(),
            sink_file: file.map(|file| Arc::new(Mutex::new(file))),
            progress: Some(Arc::new(session::runtime::ReceiverProgress::default())),
        };
        async move {
            let session = handle.start_receiver(cfg).await.map_err(|err| {
                PyRuntimeError::new_err(format!(
                    "lossless receiver start rejected session {sid}: {err}"
                ))
            })?;
            if let Some(buffer) = buffer {
                buffers.lock().await.insert(sid, buffer);
            }
            Ok(store_session_handle(&sessions, session).await)
        }
    }

    /// Shared body of `send_data` and `send_data_from_file`.
    #[allow(clippy::too_many_arguments)]
    fn send_source(
        &self,
        py: Python<'_>,
        group_id: u64,
        dest_ip: &str,
        receiver_ids: Vec<usize>,
        source: Bytes,
        block_size: usize,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<u64> {
        #[allow(unused_variables)]
        let dest_ip_addr = parse_ipv4(dest_ip)?;
        if receiver_ids.is_empty() {
            return Err(PyRuntimeError::new_err(
                "receiver_ids must contain at least one entry.",
            ));
        }

        if block_size == 0 {
            return Err(PyRuntimeError::new_err("block_size must be positive."));
        }

        let total_bytes = source.len() as u64;
        if total_bytes == 0 {
            return Err(PyRuntimeError::new_err(
                "source is empty; nothing to transmit.",
            ));
        }

        // Compute deterministic session_id from group_id and source_node_id
        #[allow(unused_variables)]
        let sid = multicast_session_id(group_id, self.cfg.node_id);
        #[cfg(feature = "python-extension")]
        {
            if let Some(handle) = &self.lossless_runtime {
                let runtime_config = &self.cfg.lossless_runtime_config;
                let sp = src_port.unwrap_or(self.cfg.user_space_client_port);
                let dp = dst_port.unwrap_or(self.cfg.user_space_server_port);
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
                let cfg = session::runtime::SenderRequest {
                    session: session_cfg,
                    route,
                    pacing: runtime_config.data_bucket.clone(),
                    receiver_ids,
                    total_bytes,
                    source_buffer: source,
                    ready_grace_ms: runtime_config.ready_grace_ms,
                    peer_report_timeout_ms: runtime_config.peer_report_timeout_ms,
                };
                return block_on(py, async {
                    let session = handle.start_sender(cfg).await.map_err(|err| {
                        PyRuntimeError::new_err(format!(
                            "lossless sender preflight rejected session {sid}: {err}"
                        ))
                    })?;
                    Ok(store_session_handle(&self.session_registry, session).await)
                })?;
            }
        }

        #[cfg(not(feature = "python-extension"))]
        let _ = total_bytes;

        Ok(sid)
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
    /// Plain and Cloudcast sessions accept blocks up to 65,451 bytes. For FEC,
    /// each encoded symbol must fit in 65,443 bytes.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (group_id, dest_ip, receiver_ids, buffer, *, block_size=8500, src_port=None, dst_port=None))]
    fn send_data(
        &self,
        py: Python<'_>,
        group_id: u64,
        dest_ip: &str,
        receiver_ids: Vec<usize>,
        buffer: PacketView,
        block_size: usize,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<u64> {
        self.send_source(
            py,
            group_id,
            dest_ip,
            receiver_ids,
            buffer.inner.clone(),
            block_size,
            src_port,
            dst_port,
        )
    }

    /// Send a file's contents without copying it into Python memory first.
    ///
    /// The file is memory-mapped read-only and handed to the sender as the source buffer, so it
    /// must not be modified or truncated while the session is running.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (group_id, dest_ip, receiver_ids, path, *, block_size=8500, src_port=None, dst_port=None))]
    fn send_data_from_file(
        &self,
        py: Python<'_>,
        group_id: u64,
        dest_ip: &str,
        receiver_ids: Vec<usize>,
        path: std::path::PathBuf,
        block_size: usize,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<u64> {
        let source = file_io(py, move || map_file_bytes(&path))?;
        self.send_source(
            py,
            group_id,
            dest_ip,
            receiver_ids,
            source,
            block_size,
            src_port,
            dst_port,
        )
    }

    #[pyo3(signature = (group_id, source_node_id, *, src_port=None, dst_port=None))]
    fn receive_data(
        &self,
        py: Python<'_>,
        group_id: u64,
        source_node_id: usize,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<u64> {
        // Compute deterministic session_id from group_id and source_node_id
        #[allow(unused_variables)]
        let sid = multicast_session_id(group_id, source_node_id);
        #[cfg(feature = "python-extension")]
        {
            if let Some(handle) = &self.lossless_runtime {
                return block_on(
                    py,
                    self.start_receiver(handle, sid, source_node_id, src_port, dst_port, None),
                )?;
            }
        }

        #[cfg(not(feature = "python-extension"))]
        let _ = (src_port, dst_port);

        Ok(sid)
    }

    #[pyo3(signature = (group_id, source_node_id, output_path, *, src_port=None, dst_port=None))]
    fn receive_data_to_file(
        &self,
        py: Python<'_>,
        group_id: u64,
        source_node_id: usize,
        output_path: &str,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<u64> {
        let sid = multicast_session_id(group_id, source_node_id);
        #[cfg(feature = "python-extension")]
        {
            if let Some(handle) = &self.lossless_runtime {
                let output_path = output_path.to_owned();
                let file = file_io(py, move || {
                    let path = std::path::Path::new(&output_path);
                    if let Some(parent) = path.parent()
                        && !parent.as_os_str().is_empty()
                    {
                        std::fs::create_dir_all(parent).map_err(|err| {
                            PyRuntimeError::new_err(format!(
                                "failed to create receiver output directory {parent:?}: {err}"
                            ))
                        })?;
                    }
                    std::fs::OpenOptions::new()
                        .create(true)
                        .truncate(true)
                        .write(true)
                        .open(path)
                        .map_err(|err| {
                            PyRuntimeError::new_err(format!(
                                "failed to open receiver output file {output_path}: {err}"
                            ))
                        })
                })?;
                return block_on(
                    py,
                    self.start_receiver(
                        handle,
                        sid,
                        source_node_id,
                        src_port,
                        dst_port,
                        Some(file),
                    ),
                )?;
            }
        }

        #[cfg(not(feature = "python-extension"))]
        let _ = (src_port, dst_port, output_path);

        Ok(sid)
    }

    #[pyo3(signature = (group_id, source_node_id, *, src_port=None, dst_port=None))]
    fn receive_data_async<'py>(
        &self,
        py: Python<'py>,
        group_id: u64,
        source_node_id: usize,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<Bound<'py, PyAny>> {
        // Compute deterministic session_id from group_id and source_node_id
        let sid = multicast_session_id(group_id, source_node_id);

        #[cfg(feature = "python-extension")]
        {
            if let Some(handle) = &self.lossless_runtime {
                return future_into_py(
                    py,
                    self.start_receiver(handle, sid, source_node_id, src_port, dst_port, None),
                );
            }
        }

        #[cfg(not(feature = "python-extension"))]
        let _ = (src_port, dst_port);

        // Fallback if feature disabled (immediate return)
        future_into_py(py, async move {
            info!("receive_data_async: lossless runtime not available, returning immediate sid");
            Ok(sid)
        })
    }

    /// Return True on completion and False on abort or timeout. A local sink
    /// failure raises RuntimeError with its cause. Ctrl-C interrupts the wait
    /// and leaves the transfer available for a later wait.
    #[pyo3(signature = (session_id, timeout_ms=None))]
    fn lossless_wait(
        &self,
        py: Python<'_>,
        session_id: u64,
        timeout_ms: Option<u64>,
    ) -> PyResult<bool> {
        #[cfg(feature = "python-extension")]
        {
            let session = block_on(py, async {
                self.session_registry.lock().await.remove(&session_id)
            })?;
            if let Some(mut session) = session {
                return match block_on(py, wait_for_session_handle(&mut session, timeout_ms)) {
                    Ok(outcome) => outcome,
                    Err(err) => {
                        // An interrupted caller can resume waiting for the same transfer.
                        block_on(py, async {
                            self.session_registry
                                .lock()
                                .await
                                .entry(session_id)
                                .or_insert(session);
                        })?;
                        Err(err)
                    }
                };
            }
        }
        // feature disabled ⇒ nothing to wait for
        let _ = (session_id, timeout_ms);
        Ok(false)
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
                return future_into_py(py, async move {
                    let session = {
                        let mut guard = session_registry.lock().await;
                        guard.remove(&session_id)
                    };
                    match session {
                        Some(mut session) => {
                            wait_for_session_handle(&mut session, timeout_ms).await
                        }
                        None => Ok(false),
                    }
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
    fn get_data_buffer(
        &self,
        py: Python<'_>,
        session_id: u64,
        consume: bool,
    ) -> PyResult<PacketView> {
        block_on(py, async {
            let buf_arc = {
                let guard = self.buffer_registry.lock().await;
                guard.get(&session_id).cloned().ok_or_else(|| {
                    PyKeyError::new_err(format!("no buffer for session {session_id}"))
                })?
            };

            let bytes = {
                let mut guard = buf_arc.lock().await;
                if consume {
                    Bytes::from(std::mem::take(&mut *guard))
                } else {
                    Bytes::copy_from_slice(&guard)
                }
            };

            if consume {
                let mut guard = self.buffer_registry.lock().await;
                guard.remove(&session_id);
            }

            Ok(PacketView::from_bytes(bytes))
        })?
    }

    #[new]
    fn new(py: Python<'_>, config_path: &str) -> PyResult<Self> {
        block_on(py, async {
            let toml_str = tokio::fs::read_to_string(config_path)
                .await
                .map_err(|e| PyRuntimeError::new_err(format!("failed to read config: {e}")))?;
            let mut initial_cfg = LocalConfig::from_toml_str(&toml_str)
                .map_err(|e| PyRuntimeError::new_err(format!("failed to parse config: {e}")))?;
            initial_cfg.enable_local_interface = false;
            initial_cfg.config_path = config_path.to_string();
            initial_cfg.populate_runtime_defaults();

            let conductor = Conductor::new(initial_cfg)
                .await
                .map_err(|e| PyRuntimeError::new_err(format!("failed to start the node: {e}")))?;
            let processor = conductor.processor_handle();
            let mut cfg = conductor.local_config();
            cfg.config_path = config_path.to_string();
            let controller = conductor.controller_handle();

            #[cfg(feature = "python-extension")]
            let lossless_runtime = conductor.lossless_runtime_handle();

            let py_if = PythonInterfaceHandle::new(cfg.channel_capacity, cfg.channel_backpressure);
            processor.connect_python_interface(py_if.clone());
            controller.attach_python_interface(py_if.clone()).await;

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
                event_stash: EventStash::default(),
            })
        })?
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
        let rx = block_on(py, self.py_if.register_receiver(flow_id))?;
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
        let rx = block_on(py, self.py_if.register_receiver(flow_id))?;
        Py::new(
            py,
            PacketReceiver {
                inner: Arc::new(Mutex::new(rx)),
            },
        )
    }

    /// Send one IPv4/TCP payload of at most 65,495 bytes.
    #[pyo3(signature = (dst_node_id, frozen, src_port=None, dst_port=None))]
    fn send_to_node(
        &self,
        py: Python<'_>,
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
        Self::transmit_python_payload(py, &self.processor, src_ip, dst_ip, sp, dp, body)
    }

    #[pyo3(signature = (label))]
    fn create_group(&self, py: Python<'_>, label: String) -> PyResult<()> {
        block_on(
            py,
            self.controller
                .send(DataplaneToController::CreateGroup { label }),
        )
    }

    #[pyo3(signature = (group_id))]
    fn join_group(&self, py: Python<'_>, group_id: usize) -> PyResult<()> {
        block_on(
            py,
            self.controller
                .send(DataplaneToController::JoinGroup { group_id }),
        )
    }

    #[pyo3(signature = (group_id))]
    fn leave_group(&self, py: Python<'_>, group_id: usize) -> PyResult<()> {
        block_on(py, async {
            self.controller
                .send(DataplaneToController::LeaveGroup { group_id })
                .await;
            self.py_if
                .publish_event(PythonEvent::LocalMemberLeft {
                    group_id,
                    node_id: self.cfg.node_id,
                })
                .await;
        })
    }

    /// Set multicast DAG edges for a group (directed edges).
    ///
    /// Intended for external optimizers (e.g. LP solvers) that want the controller to install a
    /// specific multicast tree without rewriting unicast routes.
    #[pyo3(signature = (group_id, edges))]
    fn set_group_routes(
        &self,
        py: Python<'_>,
        group_id: usize,
        edges: Vec<(u32, u32)>,
    ) -> PyResult<()> {
        block_on(
            py,
            self.controller
                .send(DataplaneToController::SetGroupRoutes { group_id, edges }),
        )
    }

    /// Set multiple multicast trees for a group.
    ///
    /// Each tree is described as `(tree_id, edges)` where `edges` is a list of directed edges
    /// `(from_node_id, to_node_id)`.
    #[pyo3(signature = (group_id, trees))]
    fn set_group_routes_multi(
        &self,
        py: Python<'_>,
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

        block_on(
            py,
            self.controller
                .send(DataplaneToController::SetGroupRoutesMulti { group_id, trees }),
        )
    }

    #[pyo3(signature = (timeout_ms=None))]
    fn group_is_ready(
        &self,
        py: Python<'_>,
        timeout_ms: Option<u64>,
    ) -> PyResult<Option<(usize, String, usize)>> {
        let timeout = timeout_ms.map(Duration::from_millis);
        let matched = self.wait_for_event_matching(py, timeout, |event| {
            matches!(event, PythonEvent::GroupCreated { .. })
        })?;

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
        py: Python<'_>,
        group_id: usize,
        timeout_ms: Option<u64>,
    ) -> PyResult<bool> {
        let timeout = timeout_ms.map(Duration::from_millis);
        let local_node = self.cfg.node_id;
        let matched = self.wait_for_event_matching(py, timeout, |event| {
            matches!(
                event,
                PythonEvent::LocalMemberJoined {
                    group_id: gid,
                    node_id
                } if *gid == group_id && *node_id == local_node
            )
        })?;

        Ok(matched.is_some())
    }

    #[pyo3(signature = (group_id, src_node_id, min_routes=1, timeout_ms=None))]
    fn wait_for_group_routes(
        &self,
        py: Python<'_>,
        group_id: usize,
        src_node_id: usize,
        min_routes: usize,
        timeout_ms: Option<u64>,
    ) -> PyResult<bool> {
        let timeout = timeout_ms.map(Duration::from_millis);
        let matched = self.wait_for_event_matching(py, timeout, |event| {
            matches!(
                event,
                PythonEvent::GroupRoutesInstalled {
                    group_id: gid,
                    src_node_id: sid,
                    routes,
                } if *gid == group_id && *sid == src_node_id && routes.len() >= min_routes
            )
        })?;

        Ok(matched.is_some())
    }

    /// Waits for the topology to be ready (all nodes connected and routes installed).
    /// Returns True if topology is ready, False if timeout occurred.
    #[pyo3(signature = (timeout_ms=None))]
    fn wait_for_topology_ready(&self, py: Python<'_>, timeout_ms: Option<u64>) -> PyResult<bool> {
        let timeout = timeout_ms.map(Duration::from_millis);
        let matched = self.wait_for_event_matching(py, timeout, |event| {
            matches!(event, PythonEvent::TopologyReady)
        })?;

        Ok(matched.is_some())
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
        py: Python<'_>,
        processor: &ProcessorHandle,
        src_ip: Ipv4Addr,
        dst_ip: Ipv4Addr,
        src_port: u16,
        dst_port: u16,
        body: Bytes,
    ) -> PyResult<u64> {
        // The unicast wrapper uses minimal IPv4 and TCP headers, without session options.
        const MAX_PAYLOAD: usize = u16::MAX as usize - 20 - 20;
        if body.len() > MAX_PAYLOAD {
            return Err(PyRuntimeError::new_err(format!(
                "payload of {} bytes exceeds the {MAX_PAYLOAD}-byte IPv4/TCP limit",
                body.len()
            )));
        }
        let packet = Packet::build_ipv4_tcp_packet(src_ip, src_port, dst_ip, dst_port, &body);
        block_on(py, processor.process_packet(packet))?;
        Ok(next_py_message_id())
    }

    fn wait_for_event_matching<F>(
        &self,
        py: Python<'_>,
        timeout: Option<Duration>,
        matcher: F,
    ) -> PyResult<Option<PythonEvent>>
    where
        F: FnMut(&PythonEvent) -> bool + Send,
    {
        block_on(py, async {
            let wait = self.event_stash.next_matching(&self.py_if, matcher);
            match timeout {
                Some(duration) => tokio::time::timeout(duration, wait)
                    .await
                    .unwrap_or_default(),
                None => wait.await,
            }
        })
    }
}

#[derive(Default)]
struct EventStash {
    pending: std::sync::Mutex<VecDeque<PythonEvent>>,
    changed: Notify,
}

impl EventStash {
    async fn next_matching(
        &self,
        py_if: &PythonInterfaceHandle,
        mut matcher: impl FnMut(&PythonEvent) -> bool,
    ) -> Option<PythonEvent> {
        loop {
            // With the GIL released, another waiter may receive our event. Register
            // before looking in the stash to also cover that race during the lookup.
            let changed = self.changed.notified();
            {
                let mut pending = self.pending.lock().expect("event stash poisoned");
                if let Some(index) = pending.iter().position(&mut matcher) {
                    return pending.remove(index);
                }
            }

            let event = tokio::select! {
                _ = changed => continue,
                event = py_if.next_event() => event?,
            };
            if matcher(&event) {
                return Some(event);
            }
            // An await after dequeue would let cancellation discard another waiter's event.
            self.pending
                .lock()
                .expect("event stash poisoned")
                .push_back(event);
            self.changed.notify_waiters();
        }
    }
}

fn next_py_message_id() -> u64 {
    PY_MESSAGE_ID_SEQ.fetch_add(1, Ordering::Relaxed)
}

/// Generates a deterministic session ID from group_id and source_node_id.
/// Both sender and receiver compute the same session_id, enabling direct matching
/// without needing the pending receiver mechanism.
fn multicast_session_id(group_id: u64, source_node_id: usize) -> u64 {
    let mut hasher = DefaultHasher::new();
    group_id.hash(&mut hasher);
    source_node_id.hash(&mut hasher);
    let raw = hasher.finish() & 0x7FFF_FFFF_FFFF_FFFF;
    raw | 0x8000_0000_0000_0000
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn timed_out_python_waiters_preserve_every_unmatched_event() {
        const EVENTS: usize = 2_048;
        let events = PythonInterfaceHandle::new(1, true);
        let stash = Arc::new(EventStash::default());
        for node_id in 0..EVENTS {
            events
                .publish_event(PythonEvent::LocalMemberJoined {
                    group_id: 1,
                    node_id,
                })
                .await;
        }

        let mut waiters = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let events = events.clone();
            let stash = stash.clone();
            waiters.spawn(async move {
                for _ in 0..32 {
                    let wait =
                        stash.next_matching(&events, |e| matches!(e, PythonEvent::TopologyReady));
                    assert!(tokio::time::timeout(Duration::ZERO, wait).await.is_err());
                }
            });
        }
        waiters.join_all().await;

        // Drain both the stash and the channel up to a marker sent after cancellation.
        events.publish_event(PythonEvent::TopologyReady).await;
        let mut seen = Vec::new();
        while let Some(PythonEvent::LocalMemberJoined { node_id, .. }) =
            stash.next_matching(&events, |_| true).await
        {
            seen.push(node_id);
        }
        assert_eq!(seen.len(), EVENTS, "a cancelled waiter lost an event");
        seen.sort_unstable();
        assert!(seen.into_iter().eq(0..EVENTS));
    }

    #[tokio::test]
    async fn concurrent_python_waits_receive_each_others_stashed_events() {
        let events = PythonInterfaceHandle::new(1, true);
        let stash = EventStash::default();
        let waits = async {
            // Poll both waiters first, then deliver their events in reverse order.
            tokio::join!(
                biased;
                stash.next_matching(&events, |event| matches!(event, PythonEvent::LocalMemberJoined { group_id: 1, .. })),
                stash.next_matching(&events, |event| matches!(event, PythonEvent::TopologyReady)),
                async {
                    events.publish_event(PythonEvent::TopologyReady).await;
                    events.publish_event(PythonEvent::LocalMemberJoined { group_id: 1, node_id: 2 }).await;
                }
            )
        };
        let (joined, ready, ()) = tokio::time::timeout(Duration::from_secs(1), waits)
            .await
            .expect("both waiters must wake even when the other saw their event");
        assert!(matches!(
            joined,
            Some(PythonEvent::LocalMemberJoined {
                group_id: 1,
                node_id: 2
            })
        ));
        assert!(matches!(ready, Some(PythonEvent::TopologyReady)));
        assert!(stash.pending.lock().unwrap().is_empty());
    }

    #[test]
    fn python_payload_rejects_an_oversize_ipv4_packet_before_submission() {
        let processors = {
            let _guard = rt().enter();
            ProcessorHandle::new(LocalConfig {
                num_packet_processors: 1,
                ..Default::default()
            })
        };
        Python::attach(|py| {
            let send = |size| {
                Dataplane::transmit_python_payload(
                    py,
                    &processors,
                    Ipv4Addr::LOCALHOST,
                    Ipv4Addr::LOCALHOST,
                    0,
                    0,
                    Bytes::from(vec![0; size]),
                )
            };
            assert!(send(65_495).is_ok());
            assert!(send(65_496).is_err());
        });
    }
}
