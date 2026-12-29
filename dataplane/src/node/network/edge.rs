//! One TCP connection of tree backpressure (TBP) to a neighbor.
//!
//! Each pair of neighbors has a data and a control connection. The writer task of a connection
//! drains two traffic classes:
//!
//! 1. `barrier_queue`: strict priority, checked at every frame boundary (`TreeDescriptor` frames
//!    on data connections, every frame on control connections, in FIFO order).
//! 2. `tbp_data_queue`: `BlockSymbol` frames, round-robin across sessions and FIFO within one.
//!
//! Every queued item is one contiguous `[u32 BE len][frame]` buffer, and the writer only switches
//! frames once the current one is fully written, so frames are never torn.
//!
//! [`EdgeTransportHandle::abort`] ends an edge: queued frames are dropped and a parked writer
//! exits immediately.

use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};

use ahash::AHashMap;
use arc_swap::ArcSwap;
use bytes::Bytes;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::task::AbortOnDropHandle;
use tracing::{info, warn};

use crate::node::NodeId;
use crate::node::network::scope::TransportScope;

/// Source of process-unique edge ids (never reused, unlike allocation addresses).
static NEXT_EDGE_ID: AtomicU64 = AtomicU64::new(1);

/// Returned when a frame is offered to an edge transport that has been closed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EdgeClosed;

impl fmt::Display for EdgeClosed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("edge transport is closed")
    }
}

impl std::error::Error for EdgeClosed {}

impl From<EdgeClosed> for io::Error {
    fn from(err: EdgeClosed) -> Self {
        io::Error::new(io::ErrorKind::BrokenPipe, err)
    }
}

/// Per-edge load accounting shared by the writer, TBP producers and reporters.
#[derive(Debug)]
pub struct EdgeLoadTracker {
    /// Raw socket fd for kernel backlog sampling, or -1 once the writer has stopped. Samplers
    /// hold the read guard across their syscalls, and the writer takes the write guard to
    /// invalidate the fd before releasing the socket, so a reused fd number is never sampled.
    fd: RwLock<i32>,
    /// Queued TBP `BlockSymbol` frames in the user-space `tbp_data_queue`.
    pub queued_tbp_symbols: AtomicU64,
    /// Last sampled kernel backlog in bytes (unsent bytes, plus optional excess in-flight).
    pub cached_kernel_backlog_bytes: AtomicU64,
    pub peak_user_symbols: AtomicU64,
    pub cap_engagements: AtomicU64,
    /// Test hook: simulated cross-traffic backlog (symbols) added to every sample.
    #[cfg(test)]
    test_cross_traffic_symbols: AtomicU64,
}

impl Default for EdgeLoadTracker {
    fn default() -> Self {
        Self {
            fd: RwLock::new(-1),
            queued_tbp_symbols: AtomicU64::new(0),
            cached_kernel_backlog_bytes: AtomicU64::new(0),
            peak_user_symbols: AtomicU64::new(0),
            cap_engagements: AtomicU64::new(0),
            #[cfg(test)]
            test_cross_traffic_symbols: AtomicU64::new(0),
        }
    }
}

impl EdgeLoadTracker {
    /// The sampled socket fd, or -1 when the writer has stopped.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn fd(&self) -> i32 {
        *self.fd.read().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn set_fd(&self, fd: i32) {
        *self.fd.write().unwrap_or_else(PoisonError::into_inner) = fd;
    }

    /// Returns the edge queue length in symbols: user-space TBP frames plus the kernel backlog
    /// converted to `frame_bytes`-sized symbols. Samples the kernel directly from the fd, so it
    /// is accurate even while the writer is parked.
    pub fn sample_and_get_symbols(&self, frame_bytes: usize, include_excess_inflight: bool) -> u32 {
        let (user, kern) = self.sample_parts(frame_bytes, include_excess_inflight);
        user.saturating_add(kern)
    }

    /// Like [`Self::sample_and_get_symbols`], split into the TBP frames in user space and the
    /// kernel backlog in symbols.
    pub fn sample_parts(&self, frame_bytes: usize, include_excess_inflight: bool) -> (u32, u32) {
        let user = self.queued_tbp_symbols.load(Ordering::Acquire);
        let kern_bytes = {
            let fd = self.fd.read().unwrap_or_else(PoisonError::into_inner);
            if *fd >= 0 {
                query_kernel_backlog(*fd, include_excess_inflight)
            } else {
                0
            }
        };
        self.cached_kernel_backlog_bytes
            .store(kern_bytes, Ordering::Relaxed);
        let kern_syms = kern_bytes.div_ceil(frame_bytes.max(1) as u64);
        #[cfg(test)]
        let kern_syms =
            kern_syms.saturating_add(self.test_cross_traffic_symbols.load(Ordering::Relaxed));
        let clamp = |x: u64| x.min(u64::from(u32::MAX)) as u32;
        (clamp(user), clamp(kern_syms))
    }

    /// Bytes received from the peer on this edge's socket and not yet read (`FIONREAD`): the
    /// queue of the reverse edge `(peer, local)` at its head, which the peer's `SIOCOUTQNSD`
    /// cannot see because this kernel has acknowledged them. Zero once the writer has stopped
    /// or where the query is unsupported.
    pub fn inbound_unread_bytes(&self) -> u64 {
        let fd = self.fd.read().unwrap_or_else(PoisonError::into_inner);
        if *fd >= 0 {
            query_inbound_unread(*fd)
        } else {
            0
        }
    }

    /// Test hook: every sample reports `symbols` more, as if another session kept that backlog
    /// queued on the edge.
    #[cfg(test)]
    pub(crate) fn set_test_cross_traffic(&self, symbols: u64) {
        self.test_cross_traffic_symbols
            .store(symbols, Ordering::Relaxed);
    }
}

/// Kernel bytes not yet sent (`SIOCOUTQNSD`), plus the in-flight excess beyond one BDP when
/// requested; in that case one `TCP_INFO` read (`tcpi_notsent_bytes`) supplies both.
#[cfg(target_os = "linux")]
fn query_kernel_backlog(fd: i32, include_excess_inflight: bool) -> u64 {
    if include_excess_inflight && let Some(backlog) = linux_backlog::tcp_info_backlog(fd) {
        return backlog
            .notsent_bytes
            .saturating_add(backlog.excess_inflight_bytes);
    }
    linux_backlog::unsent_bytes(fd)
}

#[cfg(not(target_os = "linux"))]
fn query_kernel_backlog(_fd: i32, _include_excess_inflight: bool) -> u64 {
    0
}

/// Unread receive-queue bytes of a socket (`SIOCINQ`, the same request as `FIONREAD`).
#[cfg(target_os = "linux")]
fn query_inbound_unread(fd: i32) -> u64 {
    let mut unread: libc::c_int = 0;
    // SAFETY: `fd` is a socket fd held open by the caller's read guard; FIONREAD writes one
    // `c_int` into `unread`.
    let rc = unsafe { libc::ioctl(fd, libc::FIONREAD, &mut unread as *mut libc::c_int) };
    if rc == 0 {
        u64::try_from(unread).unwrap_or(0)
    } else {
        0
    }
}

#[cfg(not(target_os = "linux"))]
fn query_inbound_unread(_fd: i32) -> u64 {
    0
}

#[cfg(target_os = "linux")]
mod linux_backlog {
    /// `SIOCOUTQNSD` (`linux/sockios.h`): bytes in the send queue not yet sent.
    const SIOCOUTQNSD: libc::Ioctl = 0x894B;

    // `struct tcp_info` offsets (stable kernel ABI).
    const TCPI_SND_MSS: usize = 16;
    const TCPI_UNACKED: usize = 24;
    const TCPI_NOTSENT_BYTES: usize = 144;
    const TCPI_MIN_RTT: usize = 148;
    const TCPI_DELIVERY_RATE: usize = 160;
    const TCPI_REQUIRED_LEN: usize = TCPI_DELIVERY_RATE + 8;

    pub(super) struct TcpInfoBacklog {
        pub(super) notsent_bytes: u64,
        pub(super) excess_inflight_bytes: u64,
    }

    pub(super) fn unsent_bytes(fd: libc::c_int) -> u64 {
        let mut unsent: libc::c_int = 0;
        // SAFETY: `fd` is a socket fd; SIOCOUTQNSD writes one `c_int` into `unsent`.
        let rc = unsafe { libc::ioctl(fd, SIOCOUTQNSD, &mut unsent as *mut libc::c_int) };
        if rc == 0 {
            u64::try_from(unsent).unwrap_or(0)
        } else {
            0
        }
    }

    /// Reads `tcpi_notsent_bytes` and `unacked * snd_mss - delivery_rate * min_rtt` (the bytes
    /// in flight beyond one BDP) with a single `TCP_INFO` call.
    pub(super) fn tcp_info_backlog(fd: libc::c_int) -> Option<TcpInfoBacklog> {
        let mut info = [0u8; 256];
        let mut len = info.len() as libc::socklen_t;
        // SAFETY: `info` is writable for `len` bytes and `len` points to a valid `socklen_t`.
        let rc = unsafe {
            libc::getsockopt(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_INFO,
                info.as_mut_ptr().cast::<libc::c_void>(),
                &mut len,
            )
        };
        if rc != 0 || (len as usize) < TCPI_REQUIRED_LEN {
            return None;
        }

        let u32_at = |offset: usize| {
            <[u8; 4]>::try_from(&info[offset..offset + 4]).map_or(0, u32::from_ne_bytes)
        };
        let u64_at = |offset: usize| {
            <[u8; 8]>::try_from(&info[offset..offset + 8]).map_or(0, u64::from_ne_bytes)
        };

        let inflight = u64::from(u32_at(TCPI_UNACKED)) * u64::from(u32_at(TCPI_SND_MSS));
        // delivery_rate is bytes/s and min_rtt is microseconds
        let bdp =
            u64_at(TCPI_DELIVERY_RATE).saturating_mul(u64::from(u32_at(TCPI_MIN_RTT))) / 1_000_000;
        Some(TcpInfoBacklog {
            notsent_bytes: u64::from(u32_at(TCPI_NOTSENT_BYTES)),
            excess_inflight_bytes: inflight.saturating_sub(bdp),
        })
    }
}

/// TBP data frames, FIFO per session and round-robin across sessions with queued frames
/// (an exact single FIFO when only one session is active).
#[derive(Debug, Default)]
pub struct SessionFairTbpQueue {
    sessions: AHashMap<u64, VecDeque<Bytes>>,
    active: VecDeque<u64>,
    len: usize,
}

impl SessionFairTbpQueue {
    pub fn push(&mut self, session_id: u64, frame: Bytes) {
        let queue = self.sessions.entry(session_id).or_default();
        if queue.is_empty() {
            self.active.push_back(session_id);
        }
        queue.push_back(frame);
        self.len += 1;
    }

    pub fn pop(&mut self) -> Option<(u64, Bytes)> {
        let session_id = self.active.pop_front()?;
        let queue = self.sessions.get_mut(&session_id)?;
        let frame = queue.pop_front()?;
        if !queue.is_empty() {
            self.active.push_back(session_id);
        } else if self.sessions.len() > 1 {
            // keep the drained deque (and its capacity) while it is the only session
            self.sessions.remove(&session_id);
        }
        self.len -= 1;
        Some((session_id, frame))
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn len(&self) -> usize {
        self.len
    }

    fn clear(&mut self) {
        self.sessions.clear();
        self.active.clear();
        self.len = 0;
    }
}

/// The traffic classes of one edge, guarded by a single mutex.
#[derive(Debug, Default)]
pub struct DataEdgeQueues {
    pub barrier_queue: VecDeque<Bytes>,
    pub tbp_data_queue: SessionFairTbpQueue,
    pub closed: bool,
}

impl DataEdgeQueues {
    fn clear(&mut self) {
        self.barrier_queue.clear();
        self.tbp_data_queue.clear();
    }
}

/// Writer instrumentation used by tests to prove the readiness discipline.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct EdgeWriterStats {
    pub frames_started: AtomicU64,
    pub try_writes: AtomicU64,
    pub would_blocks: AtomicU64,
    /// `WouldBlock` right after `writable()` returned, with no bytes written in between.
    pub spurious_wakeups: AtomicU64,
}

#[cfg(test)]
type IdleWaitHook = Box<dyn FnMut(&EdgeTransportHandle) + Send>;

struct EdgeShared {
    /// Process-unique id: a reconnect to the same neighbor gets a new id.
    id: u64,
    remote_node_id: NodeId,
    scope: TransportScope,
    queues: Mutex<DataEdgeQueues>,
    load: EdgeLoadTracker,
    has_work: Notify,
    below_cap: Notify,
    closed_notify: Notify,
    closed: AtomicBool,
    fifo_cap_symbols: u64,
    /// A second wake-up level below the cap, set by a TBP source on its first-hop edges
    /// (late binding); 0 when unused. Crossing below it wakes `below_cap` waiters too.
    low_water: AtomicU64,
    #[cfg(test)]
    stats: EdgeWriterStats,
    /// Runs in the writer after its empty-queue check and before it awaits new work.
    #[cfg(test)]
    before_idle_wait: Mutex<Option<IdleWaitHook>>,
    /// Test hook: minimum interval between two frames the writer starts (slow drain), in ns.
    #[cfg(test)]
    test_pacing_ns: AtomicU64,
    #[cfg(test)]
    writer_finished: AtomicBool,
}

/// Cheaply cloneable handle to one neighbor edge transport.
#[derive(Clone)]
pub struct EdgeTransportHandle {
    shared: Arc<EdgeShared>,
}

impl fmt::Debug for EdgeTransportHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EdgeTransportHandle")
            .field("remote_node_id", &self.shared.remote_node_id)
            .field("scope", &self.shared.scope)
            .field("closed", &self.is_closed())
            .finish()
    }
}

/// Whether a TBP queue of `before` frames that lost `taken` crossed a wake-up level (the FIFO
/// cap or the low-water level).
fn crossed_level(shared: &EdgeShared, before: u64, taken: u64) -> bool {
    let below = |level: u64| level > 0 && taken > 0 && before >= level && before - taken < level;
    below(shared.fifo_cap_symbols) || below(shared.low_water.load(Ordering::Acquire))
}

impl EdgeTransportHandle {
    pub fn new(remote_node_id: NodeId, scope: TransportScope, fifo_cap_symbols: u64) -> Self {
        Self {
            shared: Arc::new(EdgeShared {
                id: NEXT_EDGE_ID.fetch_add(1, Ordering::Relaxed),
                remote_node_id,
                scope,
                queues: Mutex::default(),
                load: EdgeLoadTracker::default(),
                has_work: Notify::new(),
                below_cap: Notify::new(),
                closed_notify: Notify::new(),
                closed: AtomicBool::new(false),
                fifo_cap_symbols: fifo_cap_symbols.max(1),
                low_water: AtomicU64::new(0),
                #[cfg(test)]
                stats: EdgeWriterStats::default(),
                #[cfg(test)]
                before_idle_wait: Mutex::new(None),
                #[cfg(test)]
                test_pacing_ns: AtomicU64::new(0),
                #[cfg(test)]
                writer_finished: AtomicBool::new(false),
            }),
        }
    }

    pub fn remote_node_id(&self) -> NodeId {
        self.shared.remote_node_id
    }

    /// Process-unique id of this edge transport; a replacement edge has a different id.
    pub fn id(&self) -> u64 {
        self.shared.id
    }

    pub fn scope(&self) -> TransportScope {
        self.shared.scope
    }

    pub fn fifo_cap_symbols(&self) -> u64 {
        self.shared.fifo_cap_symbols
    }

    /// Sets the late-binding wake-up level (0 turns it off). It is set before a waiter first
    /// waits on it and then stays put, so a drain that races the first store is caught by the
    /// waiter's own check or, at worst, by its caller's next tick.
    pub fn set_low_water(&self, symbols: u64) {
        if self.shared.low_water.load(Ordering::Acquire) != symbols {
            self.shared.low_water.store(symbols, Ordering::Release);
        }
    }

    pub fn load(&self) -> &EdgeLoadTracker {
        &self.shared.load
    }

    pub fn is_closed(&self) -> bool {
        self.shared.closed.load(Ordering::Acquire)
    }

    /// Whether both handles refer to the same edge transport.
    pub fn same_edge(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }

    #[cfg(test)]
    pub(crate) fn writer_stats(&self) -> &EdgeWriterStats {
        &self.shared.stats
    }

    #[cfg(test)]
    pub(crate) fn writer_finished(&self) -> bool {
        self.shared.writer_finished.load(Ordering::Acquire)
    }

    /// Test hook: the writer starts at most one frame per `interval` (slow drain); `None`
    /// restores full speed.
    #[cfg(test)]
    pub(crate) fn set_test_pacing(&self, interval: Option<std::time::Duration>) {
        let ns = interval.map_or(0, |interval| interval.as_nanos().max(1) as u64);
        self.shared.test_pacing_ns.store(ns, Ordering::Relaxed);
    }

    #[cfg(test)]
    fn test_pacing(&self) -> Option<std::time::Duration> {
        let ns = self.shared.test_pacing_ns.load(Ordering::Relaxed);
        (ns > 0).then(|| std::time::Duration::from_nanos(ns))
    }

    #[cfg(test)]
    fn set_before_idle_wait_hook(&self, hook: IdleWaitHook) {
        *self
            .shared
            .before_idle_wait
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(hook);
    }

    #[cfg(test)]
    fn run_before_idle_wait_hook(&self) {
        let mut hook = self
            .shared
            .before_idle_wait
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(hook) = hook.as_mut() {
            hook(self);
        }
    }

    fn lock(&self) -> MutexGuard<'_, DataEdgeQueues> {
        self.shared
            .queues
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    pub(crate) fn queue_lengths(&self) -> (usize, usize) {
        let queues = self.lock();
        (queues.barrier_queue.len(), queues.tbp_data_queue.len())
    }

    /// Removes every queued barrier/control frame (tests inspect what producers queued).
    #[cfg(test)]
    pub(crate) fn take_barrier_frames(&self) -> Vec<Bytes> {
        self.lock().barrier_queue.drain(..).collect()
    }

    /// Removes every queued TBP frame, accounting for them like the edge writer does.
    #[cfg(test)]
    pub(crate) fn take_tbp_frames(&self) -> Vec<Bytes> {
        let mut queues = self.lock();
        let frames: Vec<Bytes> =
            std::iter::from_fn(|| queues.tbp_data_queue.pop().map(|(_, frame)| frame)).collect();
        // under the lock like the writer, so the count never underflows
        let taken = frames.len() as u64;
        let before = self
            .shared
            .load
            .queued_tbp_symbols
            .fetch_sub(taken, Ordering::AcqRel);
        if crossed_level(&self.shared, before, taken) {
            self.shared.below_cap.notify_waiters();
        }
        frames
    }

    /// Queues a strict-priority frame (TBP `TreeDescriptor`), emitted at the next frame boundary.
    pub fn push_barrier(&self, frame: Bytes) -> Result<(), EdgeClosed> {
        {
            let mut queues = self.lock();
            if queues.closed {
                return Err(EdgeClosed);
            }
            queues.barrier_queue.push_back(frame);
        }
        self.shared.has_work.notify_one();
        Ok(())
    }

    /// Queues a frame on a control socket: every control frame is strict FIFO.
    pub fn push_control(&self, frame: Bytes) -> Result<(), EdgeClosed> {
        self.push_barrier(frame)
    }

    /// Queues a TBP `BlockSymbol` frame. Never blocks; callers pace themselves with
    /// [`Self::wait_below_cap`].
    pub fn push_tbp_symbol(&self, session_id: u64, frame: Bytes) -> Result<(), EdgeClosed> {
        let load = &self.shared.load;
        {
            let mut queues = self.lock();
            if queues.closed {
                return Err(EdgeClosed);
            }
            queues.tbp_data_queue.push(session_id, frame);
            // counted under the lock, one at a time, so the writer's decrement never underflows
            // and the cap is crossed exactly at `queued == cap`
            let queued = load.queued_tbp_symbols.fetch_add(1, Ordering::AcqRel) + 1;
            load.peak_user_symbols.fetch_max(queued, Ordering::Relaxed);
            if queued == self.shared.fifo_cap_symbols {
                load.cap_engagements.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.shared.has_work.notify_one();
        Ok(())
    }

    /// Waits until fewer than `fifo_cap_symbols` TBP frames are queued, or fails once the edge
    /// is closed. Uses the enable-before-check pattern so no `notify_waiters` wakeup is lost.
    pub async fn wait_below_cap(&self) -> Result<(), EdgeClosed> {
        self.wait_below(self.shared.fifo_cap_symbols).await
    }

    /// Waits until fewer than `level` TBP frames are queued (at most the cap), or fails once the
    /// edge is closed. `level` must be the cap or the low-water level, the two levels whose
    /// crossing the writer signals.
    pub async fn wait_below(&self, level: u64) -> Result<(), EdgeClosed> {
        let level = level.clamp(1, self.shared.fifo_cap_symbols);
        loop {
            let notified = self.shared.below_cap.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_closed() {
                return Err(EdgeClosed);
            }
            if self.shared.load.queued_tbp_symbols.load(Ordering::Acquire) < level {
                return Ok(());
            }
            notified.await;
        }
    }

    /// Replacement: drops every queued frame, rejects new ones, and stops the writer even if it
    /// is parked on a full socket. Nothing queued is delivered on this socket afterwards.
    pub fn abort(&self) {
        {
            let mut queues = self.lock();
            queues.closed = true;
            queues.clear();
            self.shared
                .load
                .queued_tbp_symbols
                .store(0, Ordering::Release);
            self.shared.closed.store(true, Ordering::Release);
        }
        self.wake_all();
    }

    /// Resolves once the edge is closed.
    pub async fn closed(&self) {
        loop {
            let notified = self.shared.closed_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_closed() {
                return;
            }
            notified.await;
        }
    }

    fn wake_all(&self) {
        self.shared.has_work.notify_one();
        self.shared.below_cap.notify_waiters();
        self.shared.closed_notify.notify_waiters();
    }
}

/// Creates and registers the edge of a connected socket, replacing the edge to the same neighbor,
/// and starts both of its tasks. `read` starts the reader. The edge ends as soon as either task
/// stops, which releases the socket.
pub fn spawn_edge_transport(
    write_half: OwnedWriteHalf,
    remote_node_id: NodeId,
    scope: TransportScope,
    fifo_cap_symbols: u64,
    edges: Arc<EdgeRegistry>,
    read: impl FnOnce(EdgeTransportHandle) -> JoinHandle<()>,
) -> EdgeTransportHandle {
    let edge = EdgeTransportHandle::new(remote_node_id, scope, fifo_cap_symbols);
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        edge.load().set_fd(write_half.as_ref().as_raw_fd());
    }
    edges.register(edge.clone());
    let reader = AbortOnDropHandle::new(read(edge.clone()));

    let writer_edge = edge.clone();
    tokio::spawn(async move {
        let result = run_data_edge_writer(write_half, writer_edge.clone()).await;
        writer_edge.abort();
        drop(reader);
        edges.remove_if_same(&writer_edge);
        match result {
            Ok(()) => info!(remote_node_id, ?scope, "Tree backpressure link closed"),
            Err(error) => {
                warn!(remote_node_id, ?scope, %error, "Tree backpressure link failed");
            }
        }
        #[cfg(test)]
        writer_edge
            .shared
            .writer_finished
            .store(true, Ordering::Release);
    });

    edge
}

/// Drains an edge onto its socket with a byte-offset cursor over pre-framed buffers.
///
/// Readiness discipline: `try_write` is attempted first and `writable().await` is only used
/// after a real `WouldBlock`; the `has_work` waiter is enabled before the queues are checked so
/// no push is missed; barrier frames are taken at every frame boundary and frames are never
/// split between classes.
pub async fn run_data_edge_writer(
    mut write_half: OwnedWriteHalf,
    edge: EdgeTransportHandle,
) -> io::Result<()> {
    let result = edge_writer_loop(&mut write_half, &edge).await;
    // invalidate the fd (waiting out any in-flight sampler) before the socket can be released
    edge.load().set_fd(-1);
    result
}

async fn edge_writer_loop(
    write_half: &mut OwnedWriteHalf,
    edge: &EdgeTransportHandle,
) -> io::Result<()> {
    let shared = &*edge.shared;
    let mut current: Option<(Bytes, usize)> = None; // (framed bytes, byte offset)
    #[cfg(test)]
    let mut woke_from_writable = false;
    #[cfg(test)]
    let mut pace_next = tokio::time::Instant::now();

    loop {
        if edge.is_closed() {
            return Ok(());
        }

        if current.is_none() {
            loop {
                let notified = shared.has_work.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                {
                    let mut queues = edge.lock();
                    if queues.closed {
                        return Ok(());
                    }
                    // strict priority to barrier frames at every frame boundary
                    if let Some(frame) = queues.barrier_queue.pop_front() {
                        current = Some((frame, 0));
                        break;
                    }
                    if let Some((_, frame)) = queues.tbp_data_queue.pop() {
                        // the count moves by one under the lock, so this is the exact
                        // crossing back below the cap
                        let before = shared
                            .load
                            .queued_tbp_symbols
                            .fetch_sub(1, Ordering::AcqRel);
                        if crossed_level(shared, before, 1) {
                            shared.below_cap.notify_waiters();
                        }
                        current = Some((frame, 0));
                        break;
                    }
                }
                #[cfg(test)]
                edge.run_before_idle_wait_hook();
                notified.await;
            }
            #[cfg(test)]
            shared.stats.frames_started.fetch_add(1, Ordering::Relaxed);
        }

        let Some((buf, offset)) = current.as_mut() else {
            continue;
        };
        if *offset >= buf.len() {
            // an empty frame has nothing to write (and would make try_write return Ok(0))
            current = None;
            continue;
        }

        #[cfg(test)]
        shared.stats.try_writes.fetch_add(1, Ordering::Relaxed);
        match write_half.try_write(&buf[*offset..]) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "edge transport write returned 0",
                ));
            }
            Ok(n) => {
                #[cfg(test)]
                {
                    woke_from_writable = false;
                }
                *offset += n;
                if *offset == buf.len() {
                    // frame complete: re-check the barrier queue before the next frame
                    current = None;
                    #[cfg(test)]
                    if let Some(interval) = edge.test_pacing() {
                        // token bucket of a few frames, so timer granularity does not lower
                        // the average rate
                        let now = tokio::time::Instant::now();
                        pace_next =
                            pace_next.max(now.checked_sub(interval * 4).unwrap_or(now)) + interval;
                        if pace_next > now {
                            tokio::time::sleep_until(pace_next).await;
                        }
                    }
                    // try_write does not consume Tokio's coop budget; without this a busy
                    // writer would starve producers woken onto the same worker
                    tokio::task::coop::consume_budget().await;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                #[cfg(test)]
                {
                    shared.stats.would_blocks.fetch_add(1, Ordering::Relaxed);
                    if woke_from_writable {
                        shared
                            .stats
                            .spurious_wakeups
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
                let closed = shared.closed_notify.notified();
                tokio::pin!(closed);
                closed.as_mut().enable();
                if edge.is_closed() {
                    return Ok(());
                }
                // a real EAGAIN cleared Tokio's readiness, so this await cannot spin
                tokio::select! {
                    ready = write_half.writable() => ready?,
                    () = closed.as_mut() => return Ok(()),
                }
                #[cfg(test)]
                {
                    woke_from_writable = true;
                }
            }
            Err(e) => return Err(e),
        }
    }
}

type EdgeMap = AHashMap<NodeId, EdgeTransportHandle>;

/// Node-wide directory of live edge transports with lock-free reads.
#[derive(Debug, Default)]
pub struct EdgeRegistry {
    data: ArcSwap<EdgeMap>,
    control: ArcSwap<EdgeMap>,
}

impl EdgeRegistry {
    fn map_for(&self, scope: TransportScope) -> Option<&ArcSwap<EdgeMap>> {
        match scope {
            TransportScope::TbpData => Some(&self.data),
            TransportScope::TbpControl => Some(&self.control),
            TransportScope::Default | TransportScope::Tree(_) => None,
        }
    }

    /// Registers an edge, aborting the edge it replaces (a reconnect to the same neighbor).
    pub fn register(&self, edge: EdgeTransportHandle) {
        let Some(map) = self.map_for(edge.scope()) else {
            return;
        };
        let remote_node_id = edge.remote_node_id();
        let previous = map.rcu(|current| {
            let mut next = EdgeMap::clone(current);
            next.insert(remote_node_id, edge.clone());
            next
        });
        if let Some(replaced) = previous.get(&remote_node_id)
            && !replaced.same_edge(&edge)
        {
            info!(
                remote_node_id,
                scope = ?edge.scope(),
                "Replacing edge transport after reconnect; aborting the old edge."
            );
            replaced.abort();
        }
    }

    /// Unregisters an edge unless it has already been replaced. Returns whether it was removed.
    pub fn remove_if_same(&self, edge: &EdgeTransportHandle) -> bool {
        let Some(map) = self.map_for(edge.scope()) else {
            return false;
        };
        let remote_node_id = edge.remote_node_id();
        let mut removed = false;
        map.rcu(|current| {
            removed = current
                .get(&remote_node_id)
                .is_some_and(|registered| registered.same_edge(edge));
            if removed {
                let mut next = EdgeMap::clone(current);
                next.remove(&remote_node_id);
                Arc::new(next)
            } else {
                Arc::clone(current)
            }
        });
        removed
    }

    pub fn data_edge(&self, remote_node_id: NodeId) -> Option<EdgeTransportHandle> {
        self.data.load().get(&remote_node_id).cloned()
    }

    pub fn control_edge(&self, remote_node_id: NodeId) -> Option<EdgeTransportHandle> {
        self.control.load().get(&remote_node_id).cloned()
    }

    pub fn data_edges_snapshot(&self) -> Arc<EdgeMap> {
        self.data.load_full()
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::time::Duration;

    use bytes::{BufMut, BytesMut};
    use socket2::{Domain, Socket, Type};
    use tokio::io::AsyncReadExt;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::{sleep, timeout};

    use super::*;

    const NO_CAP: u64 = u64::MAX;

    /// Loopback pair with small kernel buffers so an idle reader makes the writer block quickly.
    /// Returns `(writer side, reader side)`.
    async fn throttled_pair(buffer_bytes: usize) -> (TcpStream, TcpStream) {
        let any_port: SocketAddr = "127.0.0.1:0".parse().expect("loopback address");
        let listener = Socket::new(Domain::IPV4, Type::STREAM, None).expect("listener socket");
        listener
            .set_recv_buffer_size(buffer_bytes)
            .expect("listener SO_RCVBUF");
        listener.bind(&any_port.into()).expect("bind listener");
        listener.listen(8).expect("listen");
        listener
            .set_nonblocking(true)
            .expect("nonblocking listener");
        let listener = TcpListener::from_std(listener.into()).expect("tokio listener");
        let addr = listener.local_addr().expect("listener address");

        let client = Socket::new(Domain::IPV4, Type::STREAM, None).expect("client socket");
        client
            .set_send_buffer_size(buffer_bytes)
            .expect("client SO_SNDBUF");
        client.connect(&addr.into()).expect("connect loopback");
        client.set_nonblocking(true).expect("nonblocking client");
        let client = TcpStream::from_std(client.into()).expect("tokio client");
        let (accepted, _) = listener.accept().await.expect("accept");
        (client, accepted)
    }

    /// A test frame: `[u32 BE body len][u32 BE id][zero padding]`, `total_len` bytes in all.
    fn test_frame(id: u32, total_len: usize) -> Bytes {
        let total_len = total_len.max(8);
        let mut frame = BytesMut::with_capacity(total_len);
        frame.put_u32((total_len - 4) as u32);
        frame.put_u32(id);
        frame.resize(total_len, 0);
        frame.freeze()
    }

    async fn read_test_frame_id(reader: &mut TcpStream) -> u32 {
        let body_len = reader.read_u32().await.expect("frame length") as usize;
        let mut body = vec![0u8; body_len];
        reader.read_exact(&mut body).await.expect("frame body");
        u32::from_be_bytes(body[..4].try_into().expect("frame id"))
    }

    async fn wait_for(condition: impl Fn() -> bool, what: &str) {
        timeout(Duration::from_secs(1), async {
            while !condition() {
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
    }

    /// Writer counters `(frames_started, try_writes, would_blocks)`.
    fn writer_snapshot(edge: &EdgeTransportHandle) -> (u64, u64, u64) {
        let stats = edge.writer_stats();
        (
            stats.frames_started.load(Ordering::Acquire),
            stats.try_writes.load(Ordering::Acquire),
            stats.would_blocks.load(Ordering::Acquire),
        )
    }

    /// Waits until the writer has hit `WouldBlock` and its counters stay unchanged across
    /// several samples: the socket and the idle peer's receive buffer are full, so the writer
    /// is genuinely parked rather than still draining into the peer.
    async fn wait_until_parked(edge: &EdgeTransportHandle) -> (u64, u64, u64) {
        timeout(Duration::from_secs(2), async {
            let mut stable_samples = 0;
            let mut last = writer_snapshot(edge);
            loop {
                sleep(Duration::from_millis(10)).await;
                let now = writer_snapshot(edge);
                if now == last && now.2 >= 1 {
                    stable_samples += 1;
                    if stable_samples >= 4 {
                        return now;
                    }
                } else {
                    stable_samples = 0;
                }
                last = now;
            }
        })
        .await
        .expect("the writer should park on a full socket")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn writer_awaits_readiness_only_after_would_block_and_never_tears_frames() {
        const FRAMES: u32 = 48;
        const FRAME_LEN: usize = 32 * 1024;
        const BARRIER_ID: u32 = 1_000_000;

        let (writer_side, mut reader_side) = throttled_pair(16 * 1024).await;
        let edge = EdgeTransportHandle::new(2, TransportScope::TbpData, NO_CAP);
        for id in 0..FRAMES {
            edge.push_tbp_symbol(7, test_frame(id, FRAME_LEN))
                .expect("queue tbp frame");
        }

        let (_read_half, write_half) = writer_side.into_split();
        tokio::spawn(run_data_edge_writer(write_half, edge.clone()));

        // with an idle reader the writer parks on a real WouldBlock and stops calling try_write
        let (started_before, _, _) = wait_until_parked(&edge).await;
        assert!(
            started_before < u64::from(FRAMES),
            "the socket should not absorb every frame"
        );

        // a barrier pushed now must follow the frame in progress and precede every later frame
        edge.push_barrier(test_frame(BARRIER_ID, 512))
            .expect("queue barrier");
        let started_after = edge.writer_stats().frames_started.load(Ordering::Acquire);

        let mut ids = Vec::with_capacity(FRAMES as usize + 1);
        for index in 0..=FRAMES {
            if index % 8 == 0 {
                sleep(Duration::from_millis(1)).await;
            }
            ids.push(
                timeout(Duration::from_secs(1), read_test_frame_id(&mut reader_side))
                    .await
                    .expect("writer should keep making progress"),
            );
        }

        // every frame arrived intact and in order, with the barrier inserted at one boundary
        let barrier_position = ids
            .iter()
            .position(|&id| id == BARRIER_ID)
            .expect("barrier frame delivered");
        let data_ids: Vec<u32> = ids.iter().copied().filter(|&id| id != BARRIER_ID).collect();
        assert_eq!(data_ids, (0..FRAMES).collect::<Vec<_>>());
        // the position is the frame index observed at the reader; frames started before the
        // push precede it (the parked writer cannot have started more in between)
        assert!(
            (started_before..=started_after).contains(&(barrier_position as u64)),
            "barrier at {barrier_position}, frames started {started_before}..={started_after}"
        );

        let stats = edge.writer_stats();
        let would_blocks = stats.would_blocks.load(Ordering::Acquire);
        let spurious = stats.spurious_wakeups.load(Ordering::Acquire);
        assert!(would_blocks >= 1);
        assert!(
            spurious <= 2,
            "writable() resolved without real write space {spurious} times ({would_blocks} WouldBlocks)"
        );
        assert_eq!(edge.load().queued_tbp_symbols.load(Ordering::Acquire), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sample_reports_user_symbols_plus_kernel_backlog_while_parked() {
        const FRAME_LEN: usize = 16 * 1024;

        let (writer_side, _idle_reader) = throttled_pair(16 * 1024).await;
        let edge = EdgeTransportHandle::new(2, TransportScope::TbpData, NO_CAP);
        for id in 0..64 {
            edge.push_tbp_symbol(1, test_frame(id, FRAME_LEN))
                .expect("queue tbp frame");
        }
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            edge.load().set_fd(writer_side.as_raw_fd());
        }
        let (_read_half, write_half) = writer_side.into_split();
        tokio::spawn(run_data_edge_writer(write_half, edge.clone()));
        wait_until_parked(&edge).await;

        // the writer is parked, so the user-space count cannot move around the sample
        let user = edge.load().queued_tbp_symbols.load(Ordering::Acquire);
        let symbols = u64::from(edge.load().sample_and_get_symbols(FRAME_LEN, false));
        let kernel_bytes = edge
            .load()
            .cached_kernel_backlog_bytes
            .load(Ordering::Acquire);
        assert_eq!(
            edge.load().queued_tbp_symbols.load(Ordering::Acquire),
            user,
            "the parked writer must not dequeue during the sample"
        );
        assert!(user > 0 && user < 64, "user-space symbols: {user}");

        #[cfg(target_os = "linux")]
        {
            assert!(kernel_bytes > 0, "SIOCOUTQNSD should report unsent bytes");
            assert_eq!(symbols, user + kernel_bytes.div_ceil(FRAME_LEN as u64));
            assert!(u64::from(edge.load().sample_and_get_symbols(FRAME_LEN, true)) >= symbols);
        }
        #[cfg(not(target_os = "linux"))]
        {
            assert_eq!(kernel_bytes, 0);
            assert_eq!(symbols, user);
            assert_eq!(
                u64::from(edge.load().sample_and_get_symbols(FRAME_LEN, true)),
                user
            );
        }
    }

    /// `FIONREAD` on the edge's socket counts what the peer sent and nobody read yet (Linux);
    /// elsewhere, and without a socket, it is zero.
    #[tokio::test]
    async fn inbound_unread_bytes_count_what_the_peer_sent_and_nobody_read() {
        use std::os::fd::AsRawFd;
        use tokio::io::AsyncWriteExt;
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (peer, accepted) = tokio::join!(TcpStream::connect(addr), listener.accept());
        let mut peer = peer.expect("connect");
        let (mut local, _) = accepted.expect("accept");
        let tracker = EdgeLoadTracker::default();
        assert_eq!(tracker.inbound_unread_bytes(), 0, "no socket yet");
        tracker.set_fd(local.as_raw_fd());
        peer.write_all(&[7u8; 20_000]).await.expect("write");
        if cfg!(target_os = "linux") {
            wait_for(
                || tracker.inbound_unread_bytes() == 20_000,
                "20000 unread bytes",
            )
            .await;
            let mut buf = vec![0u8; 5_000];
            local.read_exact(&mut buf).await.expect("read");
            assert_eq!(tracker.inbound_unread_bytes(), 15_000);
        } else {
            assert_eq!(tracker.inbound_unread_bytes(), 0);
        }
        tracker.set_fd(-1);
        assert_eq!(tracker.inbound_unread_bytes(), 0, "writer stopped");
    }

    #[tokio::test]
    async fn taking_tbp_frames_accounts_like_the_writer() {
        const CAP: u64 = 3;

        let edge = EdgeTransportHandle::new(2, TransportScope::TbpData, CAP);
        assert!(edge.take_tbp_frames().is_empty());
        for id in 0..CAP as u32 {
            edge.push_tbp_symbol(1, test_frame(id, 64))
                .expect("queue tbp frame");
        }
        let waiter = tokio::spawn({
            let edge = edge.clone();
            async move { edge.wait_below_cap().await }
        });
        sleep(Duration::from_millis(20)).await;
        assert!(!waiter.is_finished(), "a producer at the cap must wait");
        assert_eq!(edge.take_tbp_frames().len(), CAP as usize);
        assert_eq!(edge.load().queued_tbp_symbols.load(Ordering::Acquire), 0);
        assert_eq!(
            timeout(Duration::from_secs(1), waiter)
                .await
                .expect("taking the frames wakes capped producers")
                .expect("waiter task"),
            Ok(())
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn capped_producers_are_released_by_the_writer_or_when_the_edge_ends() {
        const CAP: u64 = 4;

        let edge = EdgeTransportHandle::new(2, TransportScope::TbpData, CAP);
        for id in 0..CAP as u32 {
            edge.push_tbp_symbol(1, test_frame(id, 64))
                .expect("queue tbp frame");
        }
        assert_eq!(edge.load().cap_engagements.load(Ordering::Acquire), 1);
        assert_eq!(edge.load().peak_user_symbols.load(Ordering::Acquire), CAP);

        let tbp_waiter = tokio::spawn({
            let edge = edge.clone();
            async move { edge.wait_below_cap().await }
        });
        sleep(Duration::from_millis(50)).await;
        assert!(!tbp_waiter.is_finished(), "a producer at the cap must wait");

        // the writer drains below the cap and wakes the waiter
        let (writer_side, mut reader_side) = throttled_pair(256 * 1024).await;
        let (_read_half, write_half) = writer_side.into_split();
        tokio::spawn(run_data_edge_writer(write_half, edge.clone()));
        assert_eq!(
            timeout(Duration::from_secs(1), tbp_waiter)
                .await
                .expect("the writer should release the capped producer")
                .expect("waiter task"),
            Ok(())
        );
        assert!(edge.load().queued_tbp_symbols.load(Ordering::Acquire) < CAP);
        for id in 0..CAP as u32 {
            assert_eq!(read_test_frame_id(&mut reader_side).await, id);
        }

        // ending the edge releases blocked producers with an error and rejects new frames
        let closing = EdgeTransportHandle::new(3, TransportScope::TbpData, CAP);
        for id in 0..CAP as u32 {
            closing
                .push_tbp_symbol(1, test_frame(id, 64))
                .expect("queue tbp frame");
        }
        let blocked = tokio::spawn({
            let edge = closing.clone();
            async move { edge.wait_below_cap().await }
        });
        let closed = tokio::spawn({
            let edge = closing.clone();
            async move { edge.closed().await }
        });
        sleep(Duration::from_millis(20)).await;
        assert!(!blocked.is_finished());
        closing.abort();
        assert_eq!(
            timeout(Duration::from_secs(1), blocked)
                .await
                .expect("abort should release the producer")
                .expect("blocked task"),
            Err(EdgeClosed)
        );
        timeout(Duration::from_secs(1), closed)
            .await
            .expect("closed() should resolve")
            .expect("closed task");
        assert_eq!(
            closing.push_tbp_symbol(1, test_frame(9, 64)),
            Err(EdgeClosed)
        );
        assert_eq!(closing.push_barrier(test_frame(9, 64)), Err(EdgeClosed));
    }

    #[tokio::test]
    async fn a_low_water_level_wakes_its_waiter_below_the_cap() {
        const CAP: u64 = 8;
        const LOW: u64 = 3;

        let edge = EdgeTransportHandle::new(2, TransportScope::TbpData, CAP);
        edge.set_low_water(LOW);
        for id in 0..5 {
            edge.push_tbp_symbol(1, test_frame(id, 64))
                .expect("queue tbp frame");
        }
        let waiter = tokio::spawn({
            let edge = edge.clone();
            async move { edge.wait_below(LOW).await }
        });
        sleep(Duration::from_millis(20)).await;
        assert!(
            !waiter.is_finished(),
            "5 frames are not below the low-water level"
        );
        // the writer drains one frame at a time; the crossing from 3 to 2 wakes the waiter
        let (writer_side, mut reader_side) = throttled_pair(256 * 1024).await;
        let (_read_half, write_half) = writer_side.into_split();
        tokio::spawn(run_data_edge_writer(write_half, edge.clone()));
        assert_eq!(
            timeout(Duration::from_secs(1), waiter)
                .await
                .expect("the writer should signal the low-water crossing")
                .expect("waiter task"),
            Ok(())
        );
        assert!(edge.load().queued_tbp_symbols.load(Ordering::Acquire) < LOW);
        for id in 0..5 {
            assert_eq!(read_test_frame_id(&mut reader_side).await, id);
        }
        // a level above the cap is the cap
        assert_eq!(
            timeout(Duration::from_secs(1), edge.wait_below(u64::MAX)).await,
            Ok(Ok(()))
        );
        assert!(
            !crossed_level(&edge.shared, 4, 1),
            "4 -> 3 stays at the level"
        );
        assert!(crossed_level(&edge.shared, 3, 1));
        assert!(crossed_level(&edge.shared, 9, 2), "crossing the cap");
        assert!(!crossed_level(&edge.shared, 3, 0));
    }

    #[test]
    fn session_fair_tbp_queue_round_robins_across_sessions() {
        let mut queue = SessionFairTbpQueue::default();
        // a single session is an exact FIFO
        for id in 0..3 {
            queue.push(1, test_frame(id, 16));
        }
        let single: Vec<u32> = std::iter::from_fn(|| queue.pop())
            .map(|(_, frame)| u32::from_be_bytes(frame[4..8].try_into().expect("id")))
            .collect();
        assert_eq!(single, vec![0, 1, 2]);
        assert_eq!(queue.len(), 0);

        for id in 0..3 {
            queue.push(1, test_frame(id, 16));
        }
        queue.push(2, test_frame(10, 16));
        queue.push(3, test_frame(20, 16));
        queue.push(3, test_frame(21, 16));
        assert_eq!(queue.len(), 6);
        let order: Vec<(u64, u32)> = std::iter::from_fn(|| queue.pop())
            .map(|(session, frame)| {
                (
                    session,
                    u32::from_be_bytes(frame[4..8].try_into().expect("id")),
                )
            })
            .collect();
        assert_eq!(
            order,
            vec![(1, 0), (2, 10), (3, 20), (1, 1), (3, 21), (1, 2)]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn push_racing_the_writer_idle_check_is_not_lost() {
        let (writer_side, mut reader_side) = throttled_pair(256 * 1024).await;
        let edge = EdgeTransportHandle::new(2, TransportScope::TbpData, NO_CAP);

        // deterministic interleaving: the hook pushes exactly between the writer's empty-queue
        // check and its `notified.await`, once per idle round, for 200 rounds
        const ROUNDS: u32 = 200;
        let mut pushed = 0u32;
        edge.set_before_idle_wait_hook(Box::new(move |edge: &EdgeTransportHandle| {
            if pushed < ROUNDS {
                edge.push_tbp_symbol(1, test_frame(pushed, 64))
                    .expect("push from the idle window");
                pushed += 1;
            }
        }));
        let (_read_half, write_half) = writer_side.into_split();
        tokio::spawn(run_data_edge_writer(write_half, edge.clone()));
        for expected in 0..ROUNDS {
            let id = timeout(Duration::from_secs(1), read_test_frame_id(&mut reader_side))
                .await
                .expect("a push in the idle window must wake the writer");
            assert_eq!(id, expected);
        }

        // randomized interleavings: ping-pong from another worker thread
        for id in ROUNDS..ROUNDS + 2_000 {
            if id % 3 == 0 {
                tokio::task::yield_now().await;
            }
            edge.push_tbp_symbol(2, test_frame(id, 64))
                .expect("queue tbp frame");
            let received = timeout(Duration::from_secs(1), read_test_frame_id(&mut reader_side))
                .await
                .expect("every push must wake the idle writer");
            assert_eq!(received, id);
        }
    }

    /// An edge on a throttled connection whose peer reads nothing. The flag says whether its
    /// reader task still exists.
    async fn spawn_idle_edge(
        node: NodeId,
        edges: &Arc<EdgeRegistry>,
    ) -> (EdgeTransportHandle, Arc<()>, TcpStream) {
        let (local, peer) = throttled_pair(16 * 1024).await;
        let (read_half, write_half) = local.into_split();
        let reading = Arc::new(());
        let reader = Arc::clone(&reading);
        let edge = spawn_edge_transport(
            write_half,
            node,
            TransportScope::TbpData,
            NO_CAP,
            Arc::clone(edges),
            |_| {
                tokio::spawn(async move {
                    let _held = (reader, read_half);
                    std::future::pending().await
                })
            },
        );
        (edge, reading, peer)
    }

    fn is_registered(edges: &EdgeRegistry, edge: &EdgeTransportHandle) -> bool {
        edges
            .data_edge(edge.remote_node_id())
            .is_some_and(|registered| registered.same_edge(edge))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replaced_edge_drops_its_queue_and_stops_both_tasks() {
        let edges = Arc::new(EdgeRegistry::default());
        let (old_edge, reading, mut old_peer) = spawn_idle_edge(4, &edges).await;
        for id in 0..64 {
            old_edge
                .push_tbp_symbol(1, test_frame(id, 16 * 1024))
                .expect("queue tbp frame");
        }
        wait_until_parked(&old_edge).await;
        assert!(old_edge.load().queued_tbp_symbols.load(Ordering::Acquire) > 0);

        // a reconnect registers a new edge for the same neighbor
        let (new_edge, _reading, _new_peer) = spawn_idle_edge(4, &edges).await;
        wait_for(|| old_edge.writer_finished(), "the aborted writer to exit").await;
        assert!(old_edge.is_closed());
        assert_eq!(old_edge.queue_lengths(), (0, 0));
        assert_eq!(
            old_edge.load().queued_tbp_symbols.load(Ordering::Acquire),
            0
        );
        assert_eq!(old_edge.load().fd(), -1);
        assert_eq!(
            old_edge.push_tbp_symbol(1, test_frame(99, 64)),
            Err(EdgeClosed)
        );
        // the socket is released: what it had already accepted arrives, then the stream ends
        wait_for(|| Arc::strong_count(&reading) == 1, "the reader to stop").await;
        timeout(
            Duration::from_secs(1),
            old_peer.read_to_end(&mut Vec::new()),
        )
        .await
        .expect("the old connection should end")
        .expect("read the rest");
        assert!(is_registered(&edges, &new_edge) && !new_edge.is_closed());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_write_error_ends_the_edge_and_its_reader() {
        let edges = Arc::new(EdgeRegistry::default());
        let (edge, reading, peer) = spawn_idle_edge(5, &edges).await;
        assert!(is_registered(&edges, &edge));

        // the peer goes away; writes eventually fail with a reset or a broken pipe
        drop(peer);
        timeout(Duration::from_secs(2), async {
            let mut id = 0;
            while !edge.writer_finished() {
                let _ = edge.push_tbp_symbol(1, test_frame(id, 16 * 1024));
                id += 1;
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the writer should stop after the peer closed");
        assert!(edge.is_closed());
        assert!(edges.data_edge(5).is_none());
        wait_for(|| Arc::strong_count(&reading) == 1, "the reader to stop").await;
    }
}
