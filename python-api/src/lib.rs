mod buffer;

use std::collections::hash_map::{DefaultHasher, RandomState};
use std::collections::{BTreeMap, VecDeque};
use std::hash::{BuildHasher, Hash, Hasher};
use std::mem::ManuallyDrop;
use std::net::Ipv4Addr;
use std::sync::{LazyLock, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use pyo3::conversion::IntoPyObject;
use pyo3::exceptions::{PyKeyError, PyRuntimeError};
use pyo3::prelude::PyModuleMethods;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyModule};
use pyo3_async_runtimes::tokio::get_runtime;
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, sleep_until};
use tracing_subscriber::EnvFilter;

use nextmini::node::conductor::Conductor;
use nextmini::node::config::LocalConfig;
#[cfg(feature = "python-extension")]
use nextmini::node::controller::interface::ControllerInterfaceHandle;
use nextmini::node::packet::Packet;
use nextmini::node::processor::ProcessorHandle;
use nextmini::node::python::interface::{
    PayloadDelivery as RustPayloadDelivery, PythonDelivery, PythonEvent, PythonInterfaceHandle,
    PythonReceiver,
};
use nextmini::node::python::transfer::{self, Receipt, Transfer};
use nextmini::node::{NodeId, NodeIdExt};
#[cfg(feature = "python-extension")]
use nextmini_messages::{DataplaneToController, GroupCall, Protocol};

pub use crate::buffer::{PacketBuilder, PacketView};

/// The process that made the first call. A forked child has none of its threads.
static PROCESS: OnceLock<u32> = OnceLock::new();
/// Each stopping node holds a receiver until its ports are free.
static STOPPING: LazyLock<watch::Sender<()>> = LazyLock::new(|| watch::channel(()).0);
/// Each awaited call holds a receiver until it is done. `true` says that Python exits.
static EXIT: LazyLock<watch::Sender<bool>> = LazyLock::new(|| watch::channel(false).0);
static TRACING: OnceLock<()> = OnceLock::new();

type Order = (u64, oneshot::Sender<Vec<Transfer>>);
type Snapshot = (Transfer, Option<Receipt>);

enum Request {
    Store(Transfer, Option<Order>),
    Waited(u64),
    Lookup(u64, bool, oneshot::Sender<Option<Snapshot>>),
}

#[derive(Clone)]
struct SessionRegistry(mpsc::Sender<Request>);

impl SessionRegistry {
    fn new() -> Self {
        let (tx, mut rx) = mpsc::channel(64);
        tokio::spawn(async move {
            let mut recent = VecDeque::new();
            let mut sessions = VecDeque::<(Option<u64>, Transfer)>::new();
            while let Some(request) = rx.recv().await {
                match request {
                    Request::Store(t, order) => {
                        let key = order.map(|(key, start)| {
                            // Include every predecessor so cancelling a queued send cannot let the next jump ahead.
                            let earlier = sessions
                                .iter()
                                .filter(|(k, t)| *k == Some(key) && t.result().is_none())
                                .map(|(_, t)| t.clone())
                                .collect();
                            let _ = start.send(earlier);
                            key
                        });
                        sessions.push_back((key, t));
                    }
                    Request::Waited(id) => {
                        // Pending results and unconsumed buffers stay in sessions.
                        if let Some(i) = sessions.iter().position(|(_, t)| t.id == id)
                            && sessions[i].1.result().is_some_and(|r| r.buffer.is_none())
                        {
                            recent.push_back(sessions.remove(i).unwrap().1);
                            if recent.len() > 1024 {
                                recent.pop_front();
                            }
                        }
                    }
                    Request::Lookup(id, consume, reply) => {
                        let found = sessions.iter().position(|(_, t)| t.id == id);
                        let snapshot = found
                            .map(|i| {
                                let t = sessions[i].1.clone();
                                let result = t.result();
                                if consume && result.as_ref().is_some_and(|r| r.buffer.is_some()) {
                                    sessions.remove(i);
                                }
                                (t, result)
                            })
                            .or_else(|| {
                                recent
                                    .iter()
                                    .find(|t| t.id == id)
                                    .map(|t| (t.clone(), t.result()))
                            });
                        let _ = reply.send(snapshot);
                    }
                }
            }
        });
        Self(tx)
    }

    async fn store(&self, transfer: Transfer, order: Option<Order>) -> PyResult<u64> {
        let id = transfer.id;
        self.0
            .send(Request::Store(transfer, order))
            .await
            .map_err(|_| PyRuntimeError::new_err("transfer registry stopped"))?;
        Ok(id)
    }

    async fn get(&self, id: u64, consume: bool) -> Option<Snapshot> {
        let (tx, rx) = oneshot::channel();
        self.0.send(Request::Lookup(id, consume, tx)).await.ok()?;
        rx.await.ok()?
    }

    async fn wait(&self, id: u64, ms: Option<u64>) -> PyResult<bool> {
        let Some((session, _)) = self.get(id, false).await else {
            return Ok(false);
        };
        let result = session.wait(ms).await;
        let _ = self.0.send(Request::Waited(id)).await;
        result.map_err(PyRuntimeError::new_err)
    }

    async fn result(&self, id: u64, consume: bool) -> PyResult<Receipt> {
        let (_, result) = self
            .get(id, consume)
            .await
            .ok_or_else(|| PyKeyError::new_err(id))?;
        result.ok_or_else(|| PyRuntimeError::new_err("transfer is still running"))
    }
}

fn forked() -> bool {
    let pid = std::process::id();
    *PROCESS.get_or_init(|| pid) != pid
}

fn check_process() -> PyResult<()> {
    if forked() {
        return Err(PyRuntimeError::new_err(
            "Nextmini's threads do not survive a fork: start this process with the spawn method, or fork before the first Dataplane",
        ));
    }
    Ok(())
}

fn stopped() -> PyErr {
    PyRuntimeError::new_err("the node has stopped because its Dataplane is gone")
}

/// State that needs the threads of this process. All calls reach it through `get`.
struct Local<T>(ManuallyDrop<T>);

impl<T> Local<T> {
    fn new(value: T) -> Self {
        Self(ManuallyDrop::new(value))
    }

    fn get(&self) -> PyResult<&T> {
        check_process()?;
        Ok(&self.0)
    }
}

impl<T> Drop for Local<T> {
    fn drop(&mut self) {
        // A forked child shares the sockets and the epoll set of its parent, so closing
        // anything here could silence the parent. An interpreter that is shutting down
        // can't take the errors of waiting calls, and the exit closes everything anyway.
        // SAFETY: Py_IsFinalizing has no preconditions, and the value is dropped only here.
        unsafe {
            if !forked() && pyo3::ffi::Py_IsFinalizing() == 0 {
                ManuallyDrop::drop(&mut self.0);
            }
        }
    }
}

/// Every task of one node. Dropping it stops them without holding up the interpreter.
struct NodeRuntime(Option<Runtime>);

impl NodeRuntime {
    fn start() -> PyResult<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("nextmini-py")
            .build()?;
        Ok(Self(Some(runtime)))
    }
}

impl std::ops::Deref for NodeRuntime {
    type Target = Runtime;

    fn deref(&self) -> &Runtime {
        self.0.as_ref().expect("only drop takes the runtime")
    }
}

impl Drop for NodeRuntime {
    fn drop(&mut self) {
        let runtime = self.0.take();
        let ports = STOPPING.subscribe();
        // A blocking file operation can outlast its node, but not hold up the next one for long.
        let stop = move || {
            if let Some(runtime) = runtime {
                runtime.shutdown_timeout(Duration::from_secs(5));
            }
            drop(ports);
        };
        let _ = std::thread::Builder::new()
            .name("nextmini-stop".into())
            .spawn(stop);
    }
}

/// Every awaited call. Its answer must not reach for an interpreter that is shutting down,
/// because Python then ends the thread and with it the process. So none answers after `EXIT`.
fn future_into_py<T>(
    py: Python<'_>,
    work: impl Future<Output = PyResult<T>> + Send + 'static,
) -> PyResult<Bound<'_, PyAny>>
where
    T: for<'py> IntoPyObject<'py> + Send + 'static,
{
    let mut exit = EXIT.subscribe();
    if *exit.borrow() {
        return Err(PyRuntimeError::new_err("Python is exiting"));
    }
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        tokio::select! {
            biased;
            _ = exit.wait_for(|exit| *exit) => {}
            result = work => return result,
        }
        drop(exit);
        std::future::pending().await
    })
}

/// Python calls this just before it shuts down, while other threads can still enter it.
/// The time limit is only for safety: nothing here waits for a node or for a peer.
#[pyfunction]
fn finish_calls(py: Python<'_>) {
    if PROCESS.get() != Some(&std::process::id()) {
        return;
    }
    EXIT.send_replace(true);
    py.detach(|| {
        let runtime = get_runtime();
        runtime.block_on(async {
            // A call that has just ended hands over its answer before the only worker gets to
            // this task, and the only blocking thread delivers the answers in order.
            let last = async {
                EXIT.closed().await;
                let flush = async { runtime.spawn_blocking(|| ()).await };
                let _ = runtime.spawn(flush).await;
            };
            let _ = tokio::time::timeout(Duration::from_secs(1), last).await;
        })
    });
}

/// Keep the same future alive across signal checks so a pending send or a timeout
/// is never restarted. Dropping it on KeyboardInterrupt cancels the wait.
fn block_on<F: Future + Send>(py: Python<'_>, runtime: &Runtime, future: F) -> PyResult<F::Output>
where
    F::Output: Send,
{
    let mut future = std::pin::pin!(future);
    loop {
        let result = py.detach(|| {
            runtime.block_on(async {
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
    runtime: &Runtime,
    op: impl FnOnce() -> PyResult<T> + Send + 'static,
) -> PyResult<T> {
    block_on(py, runtime, runtime.spawn_blocking(op))?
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

#[pyclass]
struct PacketReceiver(Local<PythonReceiver>);

impl PacketReceiver {
    fn new(packets: mpsc::Receiver<PythonDelivery>) -> Self {
        Self(Local::new(PythonReceiver::new(packets)))
    }

    fn closed() -> PyErr {
        PyRuntimeError::new_err(
            "this receiver is closed: its node has stopped, or its flow was registered again",
        )
    }
}

#[pymethods]
impl PacketReceiver {
    #[pyo3(signature = (timeout_ms=None))]
    fn recv(&self, timeout_ms: Option<u64>, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        let packets = self.0.get()?;
        if let Some(delivery) = py.detach(|| packets.try_recv()) {
            return delivery_to_pyobject(py, delivery).map(Some);
        }
        // The receiver can outlive its node, so it waits on the runtime of the process.
        let delivery = block_on(py, get_runtime(), async {
            match timeout_ms {
                Some(ms) => tokio::time::timeout(Duration::from_millis(ms), packets.recv())
                    .await
                    .ok(),
                None => Some(packets.recv().await),
            }
        })?;
        delivery
            .map(|delivery| delivery_to_pyobject(py, delivery.ok_or_else(Self::closed)?))
            .transpose()
    }

    fn recv_async<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        // The order counts from here. The runtime may start the tasks in another one.
        let packet = self.0.get()?.recv();
        future_into_py(py, async move {
            let delivery = packet.await.ok_or_else(Self::closed)?;
            Python::attach(|py| delivery_to_pyobject(py, delivery))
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
struct Dataplane(Local<Node>);

struct Node {
    // Dropped first: calls in progress must see the node go before its tasks fail one by one.
    alive: watch::Sender<()>,
    runtime: NodeRuntime,
    cfg: LocalConfig,
    py_if: PythonInterfaceHandle,
    processor: ProcessorHandle,
    controller: ControllerInterfaceHandle,
    #[cfg(feature = "python-extension")]
    session_registry: SessionRegistry,
    event_stash: EventStash,
}

impl Node {
    fn block_on<F: Future + Send>(&self, py: Python<'_>, future: F) -> PyResult<F::Output>
    where
        F::Output: Send,
    {
        block_on(py, &self.runtime, future)
    }

    /// Run `work` on the node for an awaiting caller, who can outlive the node or cancel.
    fn spawn<T, F>(&self, work: F) -> impl Future<Output = PyResult<T>> + use<T, F>
    where
        T: Send + 'static,
        F: Future<Output = PyResult<T>> + Send + 'static,
    {
        let mut alive = self.alive.subscribe();
        let (mut reply, result) = oneshot::channel();
        self.runtime.spawn(async move {
            tokio::select! {
                result = work => { let _ = reply.send(result); }
                _ = reply.closed() => {}
            }
        });
        async move {
            tokio::select! {
                biased;
                _ = alive.changed() => Err(stopped()),
                result = result => result.unwrap_or_else(|_| Err(stopped())),
            }
        }
    }

    #[cfg(feature = "python-extension")]
    fn start_receiver(
        &self,
        sid: u64,
        file: Option<std::fs::File>,
    ) -> impl Future<Output = PyResult<u64>> + use<> {
        let sessions = self.session_registry.clone();
        let p = self.processor.clone();
        async move {
            let t = transfer::receive(&p, sid, file, None)
                .await
                .map_err(PyRuntimeError::new_err)?;
            sessions.store(t, None).await
        }
    }

    /// Shared body of `send_data` and `send_data_from_file`.
    fn send_source(
        &self,
        py: Python<'_>,
        group_id: u64,
        dest_ip: &str,
        receiver_ids: Vec<usize>,
        source: Bytes,
        block_size: usize,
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

        #[allow(unused_variables)]
        let sid = multicast_session_id(group_id, self.cfg.node_id);
        #[cfg(feature = "python-extension")]
        {
            let request = transfer::SenderRequest {
                session_id: sid,
                block_size,
                src_ip: self
                    .cfg
                    .node_id
                    .ip_addr(self.cfg.user_space_base_addr, self.cfg.local_netmask),
                dst_ip: dest_ip_addr,
                pacing: self.cfg.lossless_runtime_config.data_bucket.clone(),
                receiver_ids,
                total_bytes,
                source_buffer: source,
            };
            self.block_on(py, async {
                let (start, earlier) = oneshot::channel();
                let sender = transfer::send(&self.processor, request, Some(earlier))
                    .await
                    .map_err(PyRuntimeError::new_err)?;
                self.session_registry
                    .store(sender, Some((sid, start)))
                    .await
            })?
        }

        #[cfg(not(feature = "python-extension"))]
        {
            let _ = total_bytes;
            Ok(sid)
        }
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
    /// Blocks can contain up to 4 MiB. Each FEC symbol must fit in 65,535 bytes.
    #[pyo3(signature = (group_id, dest_ip, receiver_ids, buffer, *, block_size=8500))]
    fn send_data(
        &self,
        py: Python<'_>,
        group_id: u64,
        dest_ip: &str,
        receiver_ids: Vec<usize>,
        buffer: PacketView,
        block_size: usize,
    ) -> PyResult<u64> {
        let node = self.0.get()?;
        node.send_source(
            py,
            group_id,
            dest_ip,
            receiver_ids,
            buffer.inner.clone(),
            block_size,
        )
    }

    /// Send a file's contents without copying it into Python memory first.
    ///
    /// The file is memory-mapped read-only and handed to the sender as the source buffer, so it
    /// must not be modified or truncated while the session is running.
    #[pyo3(signature = (group_id, dest_ip, receiver_ids, path, *, block_size=8500))]
    fn send_data_from_file(
        &self,
        py: Python<'_>,
        group_id: u64,
        dest_ip: &str,
        receiver_ids: Vec<usize>,
        path: std::path::PathBuf,
        block_size: usize,
    ) -> PyResult<u64> {
        let node = self.0.get()?;
        let source = file_io(py, &node.runtime, move || map_file_bytes(&path))?;
        node.send_source(py, group_id, dest_ip, receiver_ids, source, block_size)
    }

    #[pyo3(signature = (group_id, source_node_id))]
    fn receive_data(&self, py: Python<'_>, group_id: u64, source_node_id: usize) -> PyResult<u64> {
        let node = self.0.get()?;
        #[allow(unused_variables)]
        let sid = multicast_session_id(group_id, source_node_id);
        #[cfg(feature = "python-extension")]
        {
            node.block_on(py, node.start_receiver(sid, None))?
        }
        #[cfg(not(feature = "python-extension"))]
        Ok(sid)
    }

    #[pyo3(signature = (group_id, source_node_id, output_path))]
    fn receive_data_to_file(
        &self,
        py: Python<'_>,
        group_id: u64,
        source_node_id: usize,
        output_path: &str,
    ) -> PyResult<u64> {
        let node = self.0.get()?;
        let sid = multicast_session_id(group_id, source_node_id);
        #[cfg(feature = "python-extension")]
        {
            node.cfg
                .check_transfers()
                .map_err(PyRuntimeError::new_err)?;
            let output_path = output_path.to_owned();
            let file = file_io(py, &node.runtime, move || {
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
            node.block_on(py, node.start_receiver(sid, Some(file)))?
        }

        #[cfg(not(feature = "python-extension"))]
        {
            let _ = output_path;
            Ok(sid)
        }
    }

    #[pyo3(signature = (group_id, source_node_id))]
    fn receive_data_async<'py>(
        &self,
        py: Python<'py>,
        group_id: u64,
        source_node_id: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        let node = self.0.get()?;
        let sid = multicast_session_id(group_id, source_node_id);

        #[cfg(feature = "python-extension")]
        {
            future_into_py(py, node.spawn(node.start_receiver(sid, None)))
        }

        #[cfg(not(feature = "python-extension"))]
        future_into_py(py, async move {
            tracing::info!(
                "receive_data_async: lossless transfers not available, returning immediate sid"
            );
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
        let node = self.0.get()?;
        node.block_on(py, node.session_registry.wait(session_id, timeout_ms))?
    }

    #[pyo3(signature = (session_id, timeout_ms=None))]
    fn lossless_wait_async<'py>(
        &self,
        py: Python<'py>,
        session_id: u64,
        timeout_ms: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let node = self.0.get()?;
        let sessions = node.session_registry.clone();
        future_into_py(
            py,
            node.spawn(async move { sessions.wait(session_id, timeout_ms).await }),
        )
    }

    fn lossless_receivers(&self, py: Python<'_>, session_id: u64) -> PyResult<Vec<usize>> {
        let node = self.0.get()?;
        Ok(node
            .block_on(py, node.session_registry.result(session_id, false))??
            .receivers)
    }

    #[cfg(feature = "python-extension")]
    #[pyo3(signature = (session_id, consume=true))]
    fn get_data_buffer(
        &self,
        py: Python<'_>,
        session_id: u64,
        consume: bool,
    ) -> PyResult<PacketView> {
        let node = self.0.get()?;
        node.block_on(py, node.session_registry.result(session_id, consume))??
            .buffer
            .map(PacketView::from_bytes)
            .ok_or_else(|| PyKeyError::new_err(session_id))
    }

    #[new]
    fn new(py: Python<'_>, config_path: &str) -> PyResult<Self> {
        check_process()?;
        let runtime = NodeRuntime::start()?;
        let parts = block_on(py, &runtime, async {
            // A dropped node gives up its ports in the background, and this one may need them.
            STOPPING.closed().await;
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

            let py_if = PythonInterfaceHandle::default();
            controller.attach_python_interface(py_if.clone()).await;

            tokio::spawn(async move { conductor.run().await });
            let event_stash = EventStash::new(py_if.clone());
            let sessions = SessionRegistry::new();
            PyResult::Ok((cfg, py_if, processor, controller, sessions, event_stash))
        })??;
        let (cfg, py_if, processor, controller, session_registry, event_stash) = parts;
        Ok(Self(Local::new(Node {
            alive: watch::channel(()).0,
            runtime,
            cfg,
            py_if,
            processor,
            controller,
            session_registry,
            event_stash,
        })))
    }

    #[pyo3(signature = (src_node_id, src_port=None, dst_port=None))]
    fn register_receiver_from_node(
        &self,
        py: Python<'_>,
        src_node_id: usize,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<Py<PacketReceiver>> {
        let node = self.0.get()?;
        let src_ip =
            (src_node_id as NodeId).ip_addr(node.cfg.user_space_base_addr, node.cfg.local_netmask);
        let dst_ip = node.cfg.user_space_address;
        let sp = src_port.unwrap_or(node.cfg.user_space_client_port);
        let dp = dst_port.unwrap_or(node.cfg.user_space_server_port);
        let flow_id = Packet::flow_id_from_parts(src_ip, sp, dst_ip, dp);
        let rx = node.processor.register_python_receiver(flow_id);
        Py::new(py, PacketReceiver::new(rx))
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
        let node = self.0.get()?;
        let src_ip =
            (src_node_id as NodeId).ip_addr(node.cfg.user_space_base_addr, node.cfg.local_netmask);
        let dst_ip = parse_ipv4(group_ip)?;
        let sp = src_port.unwrap_or(node.cfg.user_space_client_port);
        let dp = dst_port.unwrap_or(node.cfg.user_space_server_port);
        let flow_id = Packet::flow_id_from_parts(src_ip, sp, dst_ip, dp);
        let rx = node.processor.register_python_receiver(flow_id);
        Py::new(py, PacketReceiver::new(rx))
    }

    /// Send one IPv4/TCP payload of at most 65,495 bytes, or the MTU minus 40 on WireGuard links.
    #[pyo3(signature = (dst_node_id, frozen, src_port=None, dst_port=None))]
    fn send_to_node(
        &self,
        py: Python<'_>,
        dst_node_id: usize,
        frozen: PacketView,
        src_port: Option<u16>,
        dst_port: Option<u16>,
    ) -> PyResult<u64> {
        let node = self.0.get()?;
        let src_ip = node.cfg.user_space_address;
        let dst_ip =
            (dst_node_id as NodeId).ip_addr(node.cfg.user_space_base_addr, node.cfg.local_netmask);
        let sp = src_port.unwrap_or(node.cfg.user_space_client_port);
        let dp = dst_port.unwrap_or(node.cfg.user_space_server_port);
        let limit = match node.cfg.protocol {
            Protocol::WireGuard => node.cfg.mtu(),
            _ => u16::MAX,
        };
        let packet = unicast_packet(src_ip, sp, dst_ip, dp, &frozen.inner, limit)?;
        node.block_on(py, node.processor.process_packet(packet))?;
        Ok(new_message_id())
    }

    #[pyo3(signature = (label))]
    fn create_group(&self, py: Python<'_>, label: String) -> PyResult<()> {
        let node = self.0.get()?;
        node.block_on(
            py,
            node.controller
                .send(DataplaneToController::CreateGroup { label }),
        )
    }

    #[pyo3(signature = (group_id))]
    fn join_group(&self, py: Python<'_>, group_id: usize) -> PyResult<()> {
        let node = self.0.get()?;
        let message = DataplaneToController::JoinGroup { group_id };
        node.repeatable_call(py, GroupCall::Join(group_id), message)
    }

    #[pyo3(signature = (group_id))]
    fn leave_group(&self, py: Python<'_>, group_id: usize) -> PyResult<()> {
        let node = self.0.get()?;
        node.block_on(py, async {
            node.controller
                .send(DataplaneToController::LeaveGroup { group_id })
                .await;
            node.py_if
                .publish_event(PythonEvent::LocalMemberLeft {
                    group_id,
                    node_id: node.cfg.node_id,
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
        let node = self.0.get()?;
        let message = DataplaneToController::SetGroupRoutes { group_id, edges };
        node.repeatable_call(py, GroupCall::SetRoutes(group_id), message)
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
        let node = self.0.get()?;
        let trees = trees
            .into_iter()
            .map(|(tree_id, edges)| nextmini_messages::GroupRouteTree {
                tree_id,
                weight: None,
                edges,
            })
            .collect();

        let message = DataplaneToController::SetGroupRoutesMulti { group_id, trees };
        node.repeatable_call(py, GroupCall::SetRoutes(group_id), message)
    }

    #[pyo3(signature = (timeout_ms=None))]
    fn group_is_ready(
        &self,
        py: Python<'_>,
        timeout_ms: Option<u64>,
    ) -> PyResult<Option<(usize, String, usize)>> {
        let node = self.0.get()?;
        let timeout = timeout_ms.map(Duration::from_millis);
        // Every create has one answer, and they come in the order of the calls.
        let refused = |call: &GroupCall| matches!(call, GroupCall::Create(_));
        let matched = node.wait_for_event_matching(py, timeout, refused, |event| {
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
        let node = self.0.get()?;
        let timeout = timeout_ms.map(Duration::from_millis);
        let local_node = node.cfg.node_id;
        let refused = move |call: &GroupCall| *call == GroupCall::Join(group_id);
        let matched = node.wait_for_event_matching(py, timeout, refused, move |event| {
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
        let node = self.0.get()?;
        let timeout = timeout_ms.map(Duration::from_millis);
        let refused = move |call: &GroupCall| *call == GroupCall::SetRoutes(group_id);
        let matched = node.wait_for_event_matching(py, timeout, refused, move |event| {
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
        let node = self.0.get()?;
        let timeout = timeout_ms.map(Duration::from_millis);
        let refused = |_: &GroupCall| false;
        let matched = node.wait_for_event_matching(py, timeout, refused, |event| {
            matches!(event, PythonEvent::TopologyReady)
        })?;

        Ok(matched.is_some())
    }

    /// Returns the local node ID.
    #[getter]
    fn node_id(&self) -> PyResult<usize> {
        let node = self.0.get()?;
        Ok(node.cfg.node_id)
    }

    /// Returns a dictionary with all network configuration for this node.
    /// Useful for throughput testing to get underlay addresses.
    fn get_network_info(&self) -> PyResult<std::collections::HashMap<String, String>> {
        let node = self.0.get()?;
        let mut info = std::collections::HashMap::new();
        info.insert("node_id".to_string(), node.cfg.node_id.to_string());
        info.insert(
            "private_network_addr".to_string(),
            node.cfg.private_network_addr.clone(),
        );
        info.insert(
            "public_network_addr".to_string(),
            node.cfg.public_network_addr.clone(),
        );
        info.insert(
            "private_network_port".to_string(),
            node.cfg.private_network_port.clone(),
        );
        info.insert(
            "public_network_port".to_string(),
            node.cfg.public_network_port.clone(),
        );
        info.insert(
            "private_network_interface".to_string(),
            node.cfg.private_network_interface.clone(),
        );
        info.insert(
            "controller_addr".to_string(),
            node.cfg.controller_addr.clone(),
        );
        info.insert(
            "user_space_address".to_string(),
            node.cfg.user_space_address.to_string(),
        );
        Ok(info)
    }
}

/// The unicast wrapper uses minimal IPv4 and TCP headers, without session options.
fn unicast_packet(
    src_ip: Ipv4Addr,
    src_port: u16,
    dst_ip: Ipv4Addr,
    dst_port: u16,
    body: &[u8],
    max_packet: u16,
) -> PyResult<Packet> {
    let max_payload = usize::from(max_packet).saturating_sub(20 + 20);
    if body.len() > max_payload {
        return Err(PyRuntimeError::new_err(format!(
            "payload of {} bytes exceeds the {max_payload}-byte IPv4/TCP limit",
            body.len()
        )));
    }
    Ok(Packet::build_ipv4_tcp_packet(
        src_ip, src_port, dst_ip, dst_port, body,
    ))
}

impl Node {
    /// Sends a call that a program may repeat for the same group, unlike a create.
    fn repeatable_call(
        &self,
        py: Python<'_>,
        call: GroupCall,
        message: DataplaneToController,
    ) -> PyResult<()> {
        self.block_on(py, async {
            self.event_stash.forget_refusals(call).await;
            self.controller.send(message).await;
        })
    }

    /// Raises if the controller refused a call that `refused` accepts.
    fn wait_for_event_matching(
        &self,
        py: Python<'_>,
        timeout: Option<Duration>,
        refused: impl Fn(&GroupCall) -> bool + Send + 'static,
        matcher: impl Fn(&PythonEvent) -> bool + Send + 'static,
    ) -> PyResult<Option<PythonEvent>> {
        self.block_on(py, self.event_stash.next_answer(timeout, refused, matcher))?
            .map_err(PyRuntimeError::new_err)
    }
}

/// An event and its place in the order of arrival.
type Numbered = (u64, PythonEvent);

enum Ask {
    Next(Wait),
    Forget(GroupCall, oneshot::Sender<()>),
    Return(Numbered),
}

struct Wait {
    matches: Box<dyn Fn(&PythonEvent) -> bool + Send>,
    deadline: Option<Instant>,
    answer: oneshot::Sender<Numbered>,
}

/// What the task behind an `EventStash` owns. No event in it matches an open wait.
#[derive(Default)]
struct Stash {
    arrived: u64,
    events: BTreeMap<u64, PythonEvent>,
    waits: Vec<Wait>,
}

impl Stash {
    fn add(&mut self, event: PythonEvent) {
        self.arrived += 1;
        self.offer((self.arrived, event));
    }

    /// Gives the event to the wait that has asked first, or keeps it.
    fn offer(&mut self, mut event: Numbered) {
        while let Some(i) = self.waits.iter().position(|w| (w.matches)(&event.1)) {
            match self.waits.remove(i).answer.send(event) {
                Ok(()) => return,
                // This wait was interrupted.
                Err(back) => event = back,
            }
        }
        self.events.insert(event.0, event.1);
    }

    fn wait(&mut self, wait: Wait) {
        let found = self.events.iter().find(|(_, e)| (wait.matches)(e));
        let found = found.map(|(&number, _)| number);
        self.waits.push(wait);
        if let Some(event) = found.and_then(|number| self.events.remove_entry(&number)) {
            self.offer(event);
        }
    }

    fn end_waits(&mut self) {
        let now = Instant::now();
        self.waits
            .retain(|w| !w.answer.is_closed() && w.deadline.is_none_or(|end| end > now));
    }
}

/// The events that no call has taken yet. One task owns them, together with the calls that wait.
struct EventStash(mpsc::UnboundedSender<Ask>);

impl EventStash {
    fn new(source: PythonInterfaceHandle) -> Self {
        let (asks, mut questions) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut stash = Stash::default();
            loop {
                let end = stash.waits.iter().filter_map(|w| w.deadline).min();
                let ask = tokio::select! {
                    ask = questions.recv() => match ask {
                        Some(ask) => Some(ask),
                        None => return,
                    },
                    Some(event) = source.next_event() => {
                        stash.add(event);
                        None
                    }
                    _ = sleep_until(end.unwrap_or_else(Instant::now)), if end.is_some() => None,
                };
                // An event counts if it came before the question, or before the time was over.
                while let Some(event) = source.try_next_event() {
                    stash.add(event);
                }
                match ask {
                    Some(Ask::Next(wait)) => stash.wait(wait),
                    Some(Ask::Forget(refused, done)) => {
                        stash.events.retain(|_, event| {
                            !matches!(event, PythonEvent::GroupRefused { call, .. } if *call == refused)
                        });
                        let _ = done.send(());
                    }
                    Some(Ask::Return(event)) => stash.offer(event),
                    None => {}
                }
                stash.end_waits();
            }
        });
        Self(asks)
    }

    /// `None` after the time or when the node has stopped. The task ends the wait and not the
    /// caller, so that even a wait without any time finds an event that is already there.
    async fn next_matching(
        &self,
        timeout: Option<Duration>,
        matches: impl Fn(&PythonEvent) -> bool + Send + 'static,
    ) -> Option<PythonEvent> {
        let (answer, result) = oneshot::channel();
        let _ = self.0.send(Ask::Next(Wait {
            matches: Box::new(matches),
            deadline: timeout.and_then(|time| Instant::now().checked_add(time)),
            answer,
        }));
        let mut answer = Answer(result, &self.0);
        (&mut answer.0).await.ok().map(|(_, event)| event)
    }

    /// The matching event, or the text of a refusal if that comes first.
    async fn next_answer(
        &self,
        timeout: Option<Duration>,
        refused: impl Fn(&GroupCall) -> bool + Send + 'static,
        matcher: impl Fn(&PythonEvent) -> bool + Send + 'static,
    ) -> Result<Option<PythonEvent>, String> {
        let event = self.next_matching(timeout, move |event| match event {
            PythonEvent::GroupRefused { call, .. } => refused(call),
            event => matcher(event),
        });
        match event.await {
            Some(PythonEvent::GroupRefused { call, reason }) => {
                Err(format!("{call} was refused: {reason}"))
            }
            event => Ok(event),
        }
    }

    /// A refusal of an earlier call must not fail the wait for a new one that may succeed.
    async fn forget_refusals(&self, call: GroupCall) {
        let (done, forgotten) = oneshot::channel();
        let _ = self.0.send(Ask::Forget(call, done));
        let _ = forgotten.await;
    }
}

/// Ctrl-C can end a wait that already has its event. It then goes back to its place.
struct Answer<'a>(oneshot::Receiver<Numbered>, &'a mpsc::UnboundedSender<Ask>);

impl Drop for Answer<'_> {
    fn drop(&mut self) {
        self.0.close();
        if let Ok(event) = self.0.try_recv() {
            let _ = self.1.send(Ask::Return(event));
        }
    }
}

/// Random like the numbers of transfers, so that the threads of a program need no common counter.
fn new_message_id() -> u64 {
    RandomState::new().hash_one(())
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
fn nextmini_py(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    init_tracing_subscriber();

    // It only passes on answers, one at a time because of the GIL. `finish_calls` needs the order.
    let mut calls = tokio::runtime::Builder::new_multi_thread();
    calls.enable_all().worker_threads(1).max_blocking_threads(1);
    pyo3_async_runtimes::tokio::init(calls);
    py.import("atexit")?
        .call_method1("register", (wrap_pyfunction!(finish_calls, m)?,))?;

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

    #[tokio::test]
    async fn the_registry_keeps_every_unwaited_result_and_the_last_1024_waited_results() {
        let processors = ProcessorHandle::new(LocalConfig {
            node_id: 1,
            n_nodes: 2,
            num_packet_processors: 1,
            ..Default::default()
        });
        let sessions = SessionRegistry::new();
        let path = std::env::temp_dir().join(format!("nextmini-registry-{}", std::process::id()));
        let file = std::fs::File::create_new(&path).unwrap();
        std::fs::remove_file(path).unwrap();
        let buffered = transfer::receive(&processors, 1, None, None).await.unwrap();
        let buffered = sessions.store(buffered, None).await.unwrap();
        assert!(!sessions.wait(buffered, Some(0)).await.unwrap());

        let mut ids = Vec::new();
        for key in 2..=1026 {
            let t = transfer::receive(&processors, key, Some(file.try_clone().unwrap()), None)
                .await
                .unwrap();
            ids.push(sessions.store(t.clone(), None).await.unwrap());
            // Finish the underlying task before the Python caller waits.
            assert!(!t.wait(Some(0)).await.unwrap());
        }
        for &id in &ids {
            assert!(sessions.result(id, false).await.is_ok());
            assert!(!sessions.wait(id, None).await.unwrap());
        }
        assert!(sessions.get(ids[0], false).await.is_none());
        for &id in &ids[1..] {
            assert!(sessions.result(id, false).await.is_ok());
        }
        assert!(
            sessions
                .result(buffered, true)
                .await
                .unwrap()
                .buffer
                .is_some()
        );
    }

    #[tokio::test]
    async fn consuming_a_buffer_is_atomic_with_the_completion_check() {
        let cfg = LocalConfig {
            node_id: 1,
            n_nodes: 2,
            num_packet_processors: 1,
            ..Default::default()
        };
        let processors = ProcessorHandle::new(cfg);
        let receiver = transfer::receive(&processors, 7, None, None).await.unwrap();
        let sessions = SessionRegistry::new();
        let id = sessions.store(receiver.clone(), None).await.unwrap();

        let mut early = std::pin::pin!(sessions.result(id, true));
        std::future::poll_fn(|cx| {
            assert!(early.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        // The registry handled the first lookup, but its caller hasn't resumed.
        assert!(sessions.get(id, false).await.is_some());
        assert!(!receiver.wait(Some(1)).await.unwrap());
        assert!(early.await.is_err());
        let (a, b) = tokio::join!(sessions.result(id, true), sessions.result(id, true));
        assert_ne!(a.is_ok(), b.is_ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn timed_out_python_waiters_preserve_every_unmatched_event() {
        const EVENTS: usize = 2_048;
        let events = PythonInterfaceHandle::default();
        let stash = EventStash::new(events.clone());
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
            let stash = EventStash(stash.0.clone());
            waiters.spawn(async move {
                let ready = |e: &PythonEvent| matches!(e, PythonEvent::TopologyReady);
                for _ in 0..32 {
                    assert!(
                        stash
                            .next_matching(Some(Duration::ZERO), ready)
                            .await
                            .is_none()
                    );
                    let cancelled = stash.next_matching(None, ready);
                    assert!(
                        tokio::time::timeout(Duration::ZERO, cancelled)
                            .await
                            .is_err()
                    );
                }
            });
        }
        waiters.join_all().await;

        // Drain everything up to a marker sent after cancellation.
        events.publish_event(PythonEvent::TopologyReady).await;
        let mut seen = Vec::new();
        while let Some(PythonEvent::LocalMemberJoined { node_id, .. }) =
            stash.next_matching(None, |_| true).await
        {
            seen.push(node_id);
        }
        assert_eq!(seen.len(), EVENTS, "a cancelled waiter lost an event");
        assert!(seen.into_iter().eq(0..EVENTS));
    }

    fn joined(node_id: usize) -> PythonEvent {
        PythonEvent::LocalMemberJoined {
            group_id: 1,
            node_id,
        }
    }

    async fn is_empty(stash: &EventStash) -> bool {
        let any = stash.next_matching(Some(Duration::ZERO), |_| true);
        any.await.is_none()
    }

    #[tokio::test]
    async fn an_event_that_reached_an_interrupted_wait_is_the_first_for_the_next_one() {
        let events = PythonInterfaceHandle::default();
        let stash = EventStash::new(events.clone());
        let member = |event: &PythonEvent| matches!(event, PythonEvent::LocalMemberJoined { .. });
        for interrupted_before in [true, false] {
            let mut wait = Box::pin(stash.next_matching(None, member));
            std::future::poll_fn(|cx| {
                assert!(wait.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            if interrupted_before {
                drop(wait);
                events.publish_event(joined(1)).await;
                events.publish_event(joined(2)).await;
            } else {
                events.publish_event(joined(1)).await;
                events.publish_event(joined(2)).await;
                // The answer shows that the task has handed over the event of the first wait.
                let other = |event: &PythonEvent| matches!(event, PythonEvent::TopologyReady);
                let other = stash.next_matching(Some(Duration::ZERO), other);
                assert!(other.await.is_none());
                drop(wait);
            }
            for expected in [1, 2] {
                let event = stash.next_matching(Some(Duration::ZERO), member).await;
                assert!(
                    matches!(event, Some(PythonEvent::LocalMemberJoined { node_id, .. }) if node_id == expected),
                    "{event:?} instead of {expected}"
                );
            }
            assert!(is_empty(&stash).await);
        }
    }

    #[test]
    fn a_python_wait_without_time_ends_only_after_a_look_at_the_events() {
        let runtime = || {
            let mut builder = tokio::runtime::Builder::new_current_thread();
            builder.enable_all().build().unwrap()
        };
        let (node, caller) = (runtime(), runtime());
        let events = PythonInterfaceHandle::default();
        let stash = node.block_on(async { EventStash::new(events.clone()) });
        caller.block_on(events.publish_event(PythonEvent::TopologyReady));
        for found in [true, false] {
            let mut wait = Box::pin(stash.next_matching(Some(Duration::ZERO), |_| true));
            // The node has had no time to look.
            let limit = Duration::from_millis(20);
            let early = caller.block_on(async { tokio::time::timeout(limit, &mut wait).await });
            assert!(early.is_err());
            assert_eq!(node.block_on(wait).is_some(), found);
        }
    }

    #[test]
    fn a_stopped_node_ends_every_python_wait() {
        let node = Runtime::new().unwrap();
        let stash = node.block_on(async { EventStash::new(PythonInterfaceHandle::default()) });
        let caller = Runtime::new().unwrap();
        let wait = || stash.next_matching(None, |_| true);
        let waits = async {
            tokio::join!(biased; wait(), wait(), async {
                // Both have asked, and the task has seen it.
                assert!(stash.next_matching(Some(Duration::ZERO), |_| true).await.is_none());
                node.shutdown_background();
            })
        };
        let limit = Duration::from_secs(5);
        let (one, two, ()) = caller
            .block_on(async { tokio::time::timeout(limit, waits).await })
            .expect("a wait outlived its node");
        assert!(one.is_none() && two.is_none());
        assert!(caller.block_on(wait()).is_none());
        caller.block_on(stash.forget_refusals(GroupCall::Join(1)));
    }

    #[tokio::test]
    async fn concurrent_python_waits_receive_each_others_stashed_events() {
        let events = PythonInterfaceHandle::default();
        let stash = EventStash::new(events.clone());
        let waits = async {
            // Poll both waiters first, then deliver their events in reverse order.
            tokio::join!(
                biased;
                stash.next_matching(None, |event| matches!(event, PythonEvent::LocalMemberJoined { group_id: 1, .. })),
                stash.next_matching(None, |event| matches!(event, PythonEvent::TopologyReady)),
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
        assert!(is_empty(&stash).await);
    }

    #[tokio::test]
    async fn a_refusal_reaches_the_wait_for_its_own_call_unless_the_call_was_repeated() {
        let events = PythonInterfaceHandle::default();
        let stash = EventStash::new(events.clone());
        let limit = Duration::from_secs(5);
        let refuse = async |call| {
            let reason = "no".into();
            events
                .publish_event(PythonEvent::GroupRefused { call, reason })
                .await;
        };
        let create = || {
            let answer = stash.next_answer(
                None,
                |call| matches!(call, GroupCall::Create(_)),
                |event| matches!(event, PythonEvent::GroupCreated { .. }),
            );
            async {
                tokio::time::timeout(limit, answer)
                    .await
                    .expect("no answer")
            }
        };
        let wait = |call: GroupCall| {
            let joined = |e: &PythonEvent| matches!(e, PythonEvent::LocalMemberJoined { .. });
            let answer = stash.next_answer(None, move |refused| *refused == call, joined);
            async {
                tokio::time::timeout(limit, answer)
                    .await
                    .expect("no answer")
            }
        };
        let created = PythonEvent::GroupCreated {
            group_id: 7,
            src_node_id: 1,
            group_ip: Ipv4Addr::LOCALHOST,
        };

        // These arrive before any wait. The two creates have their answers in order.
        refuse(GroupCall::Create("a".into())).await;
        events.publish_event(created.clone()).await;
        refuse(GroupCall::Join(5)).await;
        refuse(GroupCall::SetRoutes(5)).await;
        let error = wait(GroupCall::SetRoutes(5)).await.unwrap_err();
        assert_eq!(error, "set_group_routes(5) was refused: no");
        let error = wait(GroupCall::Join(5)).await.unwrap_err();
        assert_eq!(error, "join_group(5) was refused: no");
        assert!(create().await.unwrap_err().contains("\"a\""));
        assert!(create().await.unwrap().is_some());

        // Two open waits get one answer each.
        let (one, two, ()) = tokio::join!(biased; create(), create(), async {
            events.publish_event(created).await;
            refuse(GroupCall::Create("b".into())).await;
        });
        assert_ne!(one.is_ok(), two.is_ok());

        // A new join after a refused one that no wait has seen.
        refuse(GroupCall::Join(5)).await;
        refuse(GroupCall::Join(6)).await;
        stash.forget_refusals(GroupCall::Join(5)).await;
        let (group_id, node_id) = (5, 1);
        events
            .publish_event(PythonEvent::LocalMemberJoined { group_id, node_id })
            .await;
        assert!(wait(GroupCall::Join(5)).await.unwrap().is_some());
        assert!(wait(GroupCall::Join(6)).await.is_err());
        assert!(is_empty(&stash).await);
    }

    #[test]
    fn python_payload_rejects_an_oversize_ipv4_packet_before_submission() {
        let build = |size, limit| {
            let ip = Ipv4Addr::LOCALHOST;
            unicast_packet(ip, 0, ip, 0, &vec![0; size], limit)
        };
        for (largest, limit) in [(65_495, u16::MAX), (1240, 1280)] {
            assert!(build(largest, limit).is_ok());
            assert!(build(largest + 1, limit).is_err());
        }
    }
}
