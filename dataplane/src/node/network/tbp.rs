//! Node-wide TBP wiring between the shared edge transports and the lossless session layer.
//!
//! One [`TbpNodeContext`] per node, held by the node-wide `TransportRegistry`, owns:
//! - the [`LosslessFastPathRegistry`] shared by the data-socket readers and the session tasks;
//! - [`TbpDataEdges`]: [`ChildEdges`] (relay forwarding), [`TbpEdgeLoad`] (reports), and
//!   [`TbpSourceEdges`] (the local TBP source) over the data [`EdgeRegistry`];
//! - [`TbpControlPlane`]: a [`TbpControlSender`] that routes unicast control frames hop by hop
//!   over `Control` edges using a unicast next-hop snapshot (L3: multi-hop);
//! - the link to the lossless runtime for locally addressed control frames.
//!
//! Readers: [`TbpDataReader`] (shared `Default` data socket) runs the `BlockSymbol` fast path,
//! intercepts TBP-Generated `TreeDescriptor`s synchronously (install, then relay onto the
//! children's barrier queues before the next frame is read), and keeps legacy traffic from
//! head-of-line blocking either. [`TbpControlReader`] (`Control` socket) delivers or
//! forwards control frames without involving the processor.
//!
//! Control next hop towards `dst`: a direct control neighbor first, then the controller's unicast
//! routes, then the reverse hop learned from control frames originated by `dst` (the neighbor
//! its last frame arrived from), so replies reach a non-adjacent source without reverse routes.
//! Every forward decrements the inner IPv4 TTL and drops the frame at zero, so inconsistent
//! routes cannot loop a frame forever.
//!
//! Control packet addressing: a TBP control frame travels inside the synthetic IPv4/TCP lossless
//! packet sessions already use, with `src = node_ip(local)` and `dst = node_ip(dst)` in the
//! user-space subnet (`user_space_base_addr + node_id` under `local_netmask`), so
//! `LocalConfig::ip_to_node_id` recovers the origin and destination node at every hop.

use std::fmt;
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use ahash::AHashMap;
use arc_swap::{ArcSwap, ArcSwapOption};
use bytes::{BufMut, Bytes, BytesMut};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use nextmini_messages::lossless_session::{
    self, LosslessSessionControl, LosslessSessionCtrlKind, LosslessSessionKind,
};
use nextmini_messages::{INVALID, RoutingTableEntry};

use crate::node::config::LocalConfig;
use crate::node::network::edge::{EdgeRegistry, EdgeTransportHandle, frame_packet};
use crate::node::packet::Packet;
use crate::node::processor::{ProcessorHandle, SendOutcome};
use crate::node::session::api::{InboundFrame, LosslessRuntimeHandle, SessionId};
use crate::node::session::control::{FrameRoute, build_control_packet};
use crate::node::session::fast_path::{
    BelowCapFuture, ChildEdges, ControlSendError, EdgeUnavailable, InboundSocket,
    LosslessFastPathRegistry, SessionFastPath, SymbolOutcome, TbpControlSender, TbpEdgeLoad,
    TbpFaultReason, TbpNodeServices, TbpSourceEdges, TreePlanError,
};
use crate::node::{FlowIdExt, NodeId};

/// TCP port of the synthetic wrapper around TBP control frames (cosmetic: control frames are
/// routed by node address and never reach a user-space flow).
pub const TBP_CONTROL_PORT: u16 = 4791;

const FRAME_LEN_BYTES: usize = std::mem::size_of::<u32>();

/// Minimum interval between two rate-limited warnings of one reader.
const LOG_INTERVAL: Duration = Duration::from_secs(1);

/// Source of process-unique data-socket reader ids (`TreePlan::inbound_socket`).
static NEXT_DATA_SOCKET_ID: AtomicU64 = AtomicU64::new(1);

/// Upper bound of learned reverse hops; the least recently refreshed entry is evicted.
const MAX_LEARNED_REVERSE_HOPS: usize = 4096;

/// Offset of the TTL byte in the inner IPv4 header.
const IPV4_TTL_OFFSET: usize = 8;

/// Offset of the header checksum in the inner IPv4 header.
const IPV4_CHECKSUM_OFFSET: usize = 10;

/// Node addresses of TBP control packets: `user_space_base_addr + node_id` under the netmask.
#[derive(Clone, Copy, Debug)]
struct ControlAddressing {
    base: u32,
    netmask: u32,
}

impl ControlAddressing {
    fn from_config(config: &LocalConfig) -> Self {
        Self {
            base: u32::from(config.user_space_base_addr),
            netmask: u32::from(config.local_netmask),
        }
    }

    /// Address of `node`, or `None` when it does not fit the subnet.
    fn node_ip(self, node: NodeId) -> Option<Ipv4Addr> {
        let ip = self.base.checked_add(u32::try_from(node).ok()?)?;
        (ip & self.netmask == self.base & self.netmask).then(|| Ipv4Addr::from(ip))
    }
}

/// `dst -> next hop` derived from the controller's unicast routing entries for `local`.
///
/// Every entry installed on a node lists that node's successor on a route `src -> dst`, so any
/// unicast entry with a usable next hop leads towards its destination. Entries originating at the
/// local node win over transit entries; ties go to the lowest route id. Multicast entries and
/// local-delivery entries are ignored.
pub(crate) fn unicast_next_hops(
    local: NodeId,
    routes: &[RoutingTableEntry],
) -> AHashMap<NodeId, NodeId> {
    let mut best: AHashMap<NodeId, (bool, usize, NodeId)> = AHashMap::new();
    for route in routes {
        if route.forward_mode.is_multicast() || route.dst_node_id == local {
            continue;
        }
        let Some(&hop) = route
            .next_hops
            .iter()
            .find(|hop| **hop != local && **hop != INVALID)
        else {
            continue;
        };
        // `false` (originating locally) sorts before `true` (transit)
        let candidate = (route.src_node_id != local, route.route_id, hop);
        best.entry(route.dst_node_id)
            .and_modify(|current| {
                if candidate < *current {
                    *current = candidate;
                }
            })
            .or_insert(candidate);
    }
    best.into_iter()
        .map(|(dst, (_, _, hop))| (dst, hop))
        .collect()
}

/// Unicast TBP control plane: wraps control frames in the synthetic lossless packet format and
/// pushes them onto the `Control` edge of the next hop towards their destination.
pub struct TbpControlPlane {
    local_node_id: NodeId,
    addressing: ControlAddressing,
    edges: Arc<EdgeRegistry>,
    next_hops: ArcSwap<AHashMap<NodeId, NodeId>>,
    /// `origin -> (neighbor its last control frame arrived from, last refresh)`.
    reverse_hops: Mutex<AHashMap<NodeId, (NodeId, Instant)>>,
    frames_sent: AtomicU64,
    send_failures: AtomicU64,
}

impl fmt::Debug for TbpControlPlane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TbpControlPlane")
            .field("local_node_id", &self.local_node_id)
            .field("routed_destinations", &self.next_hops.load().len())
            .field("frames_sent", &self.frames_sent.load(Ordering::Relaxed))
            .field("send_failures", &self.send_failures.load(Ordering::Relaxed))
            .finish()
    }
}

impl TbpControlPlane {
    fn new(local_node_id: NodeId, addressing: ControlAddressing, edges: Arc<EdgeRegistry>) -> Self {
        Self {
            local_node_id,
            addressing,
            edges,
            next_hops: ArcSwap::from_pointee(AHashMap::new()),
            reverse_hops: Mutex::new(AHashMap::new()),
            frames_sent: AtomicU64::new(0),
            send_failures: AtomicU64::new(0),
        }
    }

    /// Replaces the unicast next-hop snapshot from the controller's routing entries.
    pub fn install_unicast_routes(&self, routes: &[RoutingTableEntry]) {
        let next_hops = unicast_next_hops(self.local_node_id, routes);
        info!(
            local_node_id = self.local_node_id,
            routed_destinations = next_hops.len(),
            "TBP control plane installed unicast next hops"
        );
        self.next_hops.store(Arc::new(next_hops));
    }

    /// Next hop of the installed unicast routes towards `dst_node`, if any.
    pub fn routed_next_hop(&self, dst_node: NodeId) -> Option<NodeId> {
        self.next_hops.load().get(&dst_node).copied()
    }

    /// Records that a control frame originated by `origin` arrived from neighbor `via`.
    pub fn learn_reverse_hop(&self, origin: NodeId, via: NodeId) {
        if origin == self.local_node_id {
            return;
        }
        let now = Instant::now();
        let mut hops = self
            .reverse_hops
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if hops.len() >= MAX_LEARNED_REVERSE_HOPS
            && !hops.contains_key(&origin)
            && let Some(stalest) = hops
                .iter()
                .min_by_key(|(_, (_, refreshed))| *refreshed)
                .map(|(node, _)| *node)
        {
            hops.remove(&stalest);
        }
        hops.insert(origin, (via, now));
    }

    /// Neighbor the last control frame originated by `origin` arrived from.
    pub fn learned_reverse_hop(&self, origin: NodeId) -> Option<NodeId> {
        self.reverse_hops
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&origin)
            .map(|(via, _)| *via)
    }

    /// Resolves the live control edge towards `dst_node`: a direct control neighbor, then the
    /// routed next hop, then the learned reverse hop.
    #[cfg(test)]
    pub fn next_hop(&self, dst_node: NodeId) -> Result<NodeId, ControlSendError> {
        self.resolve_edge(dst_node).map(|(hop, _)| hop)
    }

    fn resolve_edge(
        &self,
        dst_node: NodeId,
    ) -> Result<(NodeId, EdgeTransportHandle), ControlSendError> {
        if dst_node == self.local_node_id {
            return Err(ControlSendError::NoRoute { dst_node });
        }
        let candidates = [
            Some(dst_node),
            self.routed_next_hop(dst_node),
            self.learned_reverse_hop(dst_node),
        ];
        let mut saw_closed = false;
        for hop in candidates.into_iter().flatten() {
            match self.edges.control_edge(hop) {
                Some(edge) if !edge.is_closed() => return Ok((hop, edge)),
                Some(_) => saw_closed = true,
                None => {}
            }
        }
        Err(if saw_closed {
            ControlSendError::EdgeClosed { dst_node }
        } else {
            ControlSendError::NoRoute { dst_node }
        })
    }

    /// Pushes one pre-framed control packet onto the control edge of the next hop towards
    /// `dst_node`. Returns the next hop used.
    pub fn send_framed(&self, dst_node: NodeId, framed: Bytes) -> Result<NodeId, ControlSendError> {
        let (hop, edge) = self.resolve_edge(dst_node)?;
        edge.push_control(framed)
            .map_err(|_| ControlSendError::EdgeClosed { dst_node })?;
        Ok(hop)
    }

    /// Synthetic packet carrying one control frame from the local node to `dst_node`.
    fn control_packet(
        &self,
        session_id: SessionId,
        dst_node: NodeId,
        control: &LosslessSessionControl,
    ) -> Option<Packet> {
        let src_ip = self.addressing.node_ip(self.local_node_id)?;
        let dst_ip = self.addressing.node_ip(dst_node)?;
        Some(build_control_packet(
            FrameRoute {
                session_id,
                tree_id: None,
                src_ip,
                src_port: TBP_CONTROL_PORT,
                dst_ip,
                dst_port: TBP_CONTROL_PORT,
            },
            control,
        ))
    }
}

impl TbpControlSender for TbpControlPlane {
    fn send_control(
        &self,
        session_id: SessionId,
        dst_node: NodeId,
        control: &LosslessSessionControl,
    ) -> Result<(), ControlSendError> {
        debug_assert!(
            !matches!(control, LosslessSessionControl::TreeDescriptor { .. }),
            "TreeDescriptor frames travel on data sockets"
        );
        // encoding asserts validity; an oversized frame must fail here instead of panicking
        let result = if control.validate().is_err() {
            Err(ControlSendError::InvalidFrame { dst_node })
        } else {
            match self.control_packet(session_id, dst_node, control) {
                Some(packet) => self
                    .send_framed(dst_node, frame_packet(&packet))
                    .map(|_| ()),
                None => Err(ControlSendError::NoRoute { dst_node }),
            }
        };
        let counter = if result.is_ok() {
            &self.frames_sent
        } else {
            &self.send_failures
        };
        counter.fetch_add(1, Ordering::Relaxed);
        result
    }

    fn has_route(&self, dst_node: NodeId) -> bool {
        self.resolve_edge(dst_node).is_ok()
    }
}

/// Re-frames a transit control packet with its inner IPv4 TTL decremented (and a present header
/// checksum recomputed), or returns `None` when the TTL is exhausted.
fn forward_frame(packet: &Packet) -> Option<Bytes> {
    let bytes = packet.bytes();
    if bytes.len() < 20 || bytes[0] >> 4 != 4 {
        return None;
    }
    let header_len = usize::from(bytes[0] & 0x0F) * 4;
    let ttl = bytes[IPV4_TTL_OFFSET];
    if ttl <= 1 || header_len < 20 || header_len > bytes.len() {
        return None;
    }
    let mut framed = BytesMut::with_capacity(FRAME_LEN_BYTES + bytes.len());
    framed.put_u32(bytes.len() as u32);
    framed.extend_from_slice(bytes);
    let header = &mut framed[FRAME_LEN_BYTES..FRAME_LEN_BYTES + header_len];
    header[IPV4_TTL_OFFSET] = ttl - 1;
    // the overlay leaves the checksum zero; keep a real one valid
    if header[IPV4_CHECKSUM_OFFSET..IPV4_CHECKSUM_OFFSET + 2] != [0, 0] {
        header[IPV4_CHECKSUM_OFFSET..IPV4_CHECKSUM_OFFSET + 2].fill(0);
        let checksum = ipv4_header_checksum(header);
        header[IPV4_CHECKSUM_OFFSET..IPV4_CHECKSUM_OFFSET + 2]
            .copy_from_slice(&checksum.to_be_bytes());
    }
    Some(framed.freeze())
}

/// RFC 791 header checksum (the checksum field must be zero).
fn ipv4_header_checksum(header: &[u8]) -> u16 {
    let mut sum: u32 = header
        .chunks(2)
        .map(|word| u32::from(u16::from_be_bytes([word[0], *word.get(1).unwrap_or(&0)])))
        .sum();
    while sum > 0xFFFF {
        sum = (sum & 0xFFFF) + (sum >> 16);
    }
    !(sum as u16)
}

/// Child-edge and queue view over the node's shared data edges.
#[derive(Debug)]
pub struct TbpDataEdges {
    edges: Arc<EdgeRegistry>,
    include_tcp_excess_inflight: bool,
}

impl TbpDataEdges {
    fn live_edge(&self, remote_node_id: NodeId) -> Option<EdgeTransportHandle> {
        self.edges
            .data_edge(remote_node_id)
            .filter(|edge| !edge.is_closed())
    }

    /// Non-blocking push; `Ok(true)` when the edge is at or over its FIFO cap afterwards.
    fn push_symbol(
        &self,
        dst: NodeId,
        session_id: SessionId,
        frame: Bytes,
    ) -> Result<bool, EdgeUnavailable> {
        let edge = self.edges.data_edge(dst).ok_or(EdgeUnavailable)?;
        edge.push_tbp_symbol(session_id, frame)
            .map_err(|_| EdgeUnavailable)?;
        Ok(edge.load().queued_tbp_symbols.load(Ordering::Acquire) >= edge.fifo_cap_symbols())
    }

    fn live_edge_id(&self, dst: NodeId) -> Option<u64> {
        self.live_edge(dst).map(|edge| edge.id())
    }

    fn push_barrier_frame(&self, dst: NodeId, frame: Bytes) -> Result<(), EdgeUnavailable> {
        let edge = self.edges.data_edge(dst).ok_or(EdgeUnavailable)?;
        edge.push_barrier(frame).map_err(|_| EdgeUnavailable)
    }

    fn sample_queue(&self, dst: NodeId, frame_bytes: usize) -> Option<u32> {
        self.live_edge(dst).map(|edge| {
            edge.load()
                .sample_and_get_symbols(frame_bytes, self.include_tcp_excess_inflight)
        })
    }
}

impl ChildEdges for TbpDataEdges {
    fn child_edge_epoch(&self, child: NodeId) -> Option<u64> {
        self.live_edge_id(child)
    }

    fn push_barrier(&self, child: NodeId, frame: Bytes) -> Result<(), EdgeUnavailable> {
        self.push_barrier_frame(child, frame)
    }

    fn push_tbp_symbol(
        &self,
        child: NodeId,
        session_id: SessionId,
        frame: Bytes,
    ) -> Result<bool, EdgeUnavailable> {
        self.push_symbol(child, session_id, frame)
    }
}

impl TbpSourceEdges for TbpDataEdges {
    fn push_tbp_symbol(
        &self,
        dst: NodeId,
        session_id: SessionId,
        frame: Bytes,
    ) -> Result<bool, EdgeUnavailable> {
        self.push_symbol(dst, session_id, frame)
    }

    fn push_barrier(&self, dst: NodeId, frame: Bytes) -> Result<(), EdgeUnavailable> {
        self.push_barrier_frame(dst, frame)
    }

    fn queue_symbols(&self, dst: NodeId, frame_bytes: usize) -> Option<u32> {
        self.sample_queue(dst, frame_bytes)
    }

    fn edge_epoch(&self, dst: NodeId) -> Option<u64> {
        self.live_edge_id(dst)
    }

    /// Already resolved when the edge is below its cap (or closed) at call time. Otherwise the
    /// returned future runs [`EdgeTransportHandle::wait_below_cap`], which enables its waiter
    /// before every check, so a drain between this call and the first poll is still seen.
    fn queue_parts(&self, dst: NodeId, frame_bytes: usize) -> Option<(u32, u32)> {
        self.live_edge(dst).map(|edge| {
            edge.load()
                .sample_parts(frame_bytes, self.include_tcp_excess_inflight)
        })
    }

    /// Sets the edge's low-water level first, so the writer signals the crossing.
    fn below_level_notified(&self, dst: NodeId, level: u64) -> Option<BelowCapFuture> {
        let edge = self.edges.data_edge(dst)?;
        let level = level.clamp(1, edge.fifo_cap_symbols());
        edge.set_low_water(level);
        if edge.is_closed() || edge.load().queued_tbp_symbols.load(Ordering::Acquire) < level {
            return Some(Box::pin(std::future::ready(())));
        }
        Some(Box::pin(async move {
            let _ = edge.wait_below(level).await;
        }))
    }

    fn below_cap_notified(&self, dst: NodeId) -> Option<BelowCapFuture> {
        let edge = self.edges.data_edge(dst)?;
        let below_cap = edge.is_closed()
            || edge.load().queued_tbp_symbols.load(Ordering::Acquire) < edge.fifo_cap_symbols();
        if below_cap {
            return Some(Box::pin(std::future::ready(())));
        }
        Some(Box::pin(async move {
            // resolves with an error once the edge closes; either way the wait is over
            let _ = edge.wait_below_cap().await;
        }))
    }
}

impl TbpEdgeLoad for TbpDataEdges {
    fn live_data_edges(&self) -> Vec<NodeId> {
        let mut live: Vec<NodeId> = self
            .edges
            .data_edges_snapshot()
            .iter()
            .filter(|(_, edge)| !edge.is_closed())
            .map(|(remote_node_id, _)| *remote_node_id)
            .collect();
        live.sort_unstable();
        live
    }

    fn queue_symbols(&self, dst: NodeId, frame_bytes: usize) -> Option<u32> {
        self.sample_queue(dst, frame_bytes)
    }

    fn edge_epoch(&self, dst: NodeId) -> Option<u64> {
        self.live_edge_id(dst)
    }

    fn inbound_symbols(&self, src: NodeId, frame_bytes: usize) -> Option<u32> {
        // one data connection per neighbor pair: the socket of the edge towards `src` is the
        // one `src` writes to
        let edge = self.live_edge(src)?;
        let bytes = edge.load().inbound_unread_bytes();
        Some(
            bytes
                .div_ceil(frame_bytes.max(1) as u64)
                .min(u64::from(u32::MAX)) as u32,
        )
    }
}

/// Counters of the TBP readers of one node.
#[derive(Debug, Default)]
pub struct TbpReaderStats {
    /// `BlockSymbol` frames accepted by a session fast path.
    pub symbols_accepted: AtomicU64,
    /// `BlockSymbol` frames rejected (malformed or failed fast-path validation).
    pub symbols_rejected: AtomicU64,
    /// `TreeDescriptor` frames installed by a session fast path (TBP-Generated).
    pub descriptors_installed: AtomicU64,
    /// Copies of installed `TreeDescriptor` frames pushed onto child barrier queues.
    pub descriptors_relayed: AtomicU64,
    /// `TreeDescriptor` frames rejected (malformed or failed validation); the session faulted.
    pub descriptors_rejected: AtomicU64,
    /// `TreeDescriptor` frames of unknown or ended sessions, dropped silently.
    pub descriptors_dropped: AtomicU64,
    /// Legacy packets routed through a reader's offload task (lane full, or queued behind a
    /// pending offload backlog to keep order).
    pub legacy_offloaded: AtomicU64,
    /// Control frames handed (in order) to the local runtime's delivery task.
    pub control_delivered: AtomicU64,
    /// Control frames forwarded towards another node.
    pub control_forwarded: AtomicU64,
    /// Control frames dropped (no route, unknown destination, no runtime).
    pub control_dropped: AtomicU64,
    /// Test check of the descriptor barrier: TBP-Generated symbols that arrived on a socket
    /// before any `TreeDescriptor` of their `(tree, generation)` on that socket.
    #[cfg(test)]
    pub symbols_before_descriptor: AtomicU64,
}

/// Node-wide TBP services shared by readers, the lossless runtime, and session tasks.
pub struct TbpNodeContext {
    config: LocalConfig,
    registry: Arc<LosslessFastPathRegistry>,
    data_edges: Arc<TbpDataEdges>,
    control: Arc<TbpControlPlane>,
    edges: Arc<EdgeRegistry>,
    runtime: ArcSwapOption<LosslessRuntimeHandle>,
    stats: TbpReaderStats,
}

impl fmt::Debug for TbpNodeContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TbpNodeContext")
            .field("local_node_id", &self.config.node_id)
            .field("registry", &self.registry)
            .field("control", &self.control)
            .field("runtime_connected", &self.runtime.load().is_some())
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

impl TbpNodeContext {
    pub fn new(config: &LocalConfig, edges: Arc<EdgeRegistry>) -> Self {
        Self {
            registry: Arc::new(LosslessFastPathRegistry::new()),
            data_edges: Arc::new(TbpDataEdges {
                edges: Arc::clone(&edges),
                include_tcp_excess_inflight: config.tcp_edge_tuning.include_tcp_excess_inflight,
            }),
            control: Arc::new(TbpControlPlane::new(
                config.node_id,
                ControlAddressing::from_config(config),
                Arc::clone(&edges),
            )),
            edges,
            runtime: ArcSwapOption::empty(),
            stats: TbpReaderStats::default(),
            config: config.clone(),
        }
    }

    pub fn local_node_id(&self) -> NodeId {
        self.config.node_id
    }

    #[cfg(test)]
    pub fn registry(&self) -> &Arc<LosslessFastPathRegistry> {
        &self.registry
    }

    pub fn control_plane(&self) -> &Arc<TbpControlPlane> {
        &self.control
    }

    #[cfg(test)]
    pub fn data_edges(&self) -> &Arc<TbpDataEdges> {
        &self.data_edges
    }

    #[cfg(test)]
    pub fn stats(&self) -> &TbpReaderStats {
        &self.stats
    }

    /// Services handed to the lossless runtime.
    pub fn services(&self) -> TbpNodeServices {
        TbpNodeServices {
            local_node_id: self.config.node_id,
            registry: Arc::clone(&self.registry),
            control: self.control.clone(),
            edges: self.data_edges.clone(),
            source_edges: self.data_edges.clone(),
        }
    }

    /// Links the lossless runtime that receives locally addressed control frames.
    pub fn connect_runtime(&self, runtime: LosslessRuntimeHandle) {
        self.runtime.store(Some(Arc::new(runtime)));
    }

    fn runtime(&self) -> Option<Arc<LosslessRuntimeHandle>> {
        self.runtime.load_full()
    }

    fn ip_to_node_id(&self, ip: Ipv4Addr) -> Option<NodeId> {
        let node = self.config.ip_to_node_id(ip);
        (node != INVALID).then_some(node)
    }
}

/// Rate limiter for per-reader warnings: at most one line per [`LOG_INTERVAL`].
#[derive(Debug, Default)]
struct LogLimiter {
    last: Option<Instant>,
    suppressed: u64,
}

impl LogLimiter {
    /// Returns the number of suppressed events when a log line is due.
    fn ready(&mut self) -> Option<u64> {
        let now = Instant::now();
        if self
            .last
            .is_some_and(|last| now.duration_since(last) < LOG_INTERVAL)
        {
            self.suppressed += 1;
            return None;
        }
        self.last = Some(now);
        Some(std::mem::take(&mut self.suppressed))
    }
}

/// FIFO offload for legacy packets that found the processor lane full while TBP sessions are
/// active. While its backlog is non-zero every legacy packet goes through it, so per-flow
/// order is preserved; the backlog drops only after a packet was enqueued at the processor.
struct LegacyOffload {
    processors: ProcessorHandle,
    remote_node_id: NodeId,
    backlog: Arc<AtomicUsize>,
    tx: Option<mpsc::UnboundedSender<Packet>>,
}

impl LegacyOffload {
    fn new(processors: ProcessorHandle, remote_node_id: NodeId) -> Self {
        Self {
            processors,
            remote_node_id,
            backlog: Arc::new(AtomicUsize::new(0)),
            tx: None,
        }
    }

    fn backlog(&self) -> usize {
        self.backlog.load(Ordering::Acquire)
    }

    fn push(&mut self, packet: Packet) {
        let remote_node_id = self.remote_node_id;
        let tx = self.tx.get_or_insert_with(|| {
            debug!(
                remote_node_id,
                "TBP data reader started its legacy offload task"
            );
            let (tx, mut rx) = mpsc::unbounded_channel::<Packet>();
            let processors = self.processors.clone();
            let backlog = Arc::clone(&self.backlog);
            tokio::spawn(async move {
                while let Some(packet) = rx.recv().await {
                    processors.process_packet(packet).await;
                    backlog.fetch_sub(1, Ordering::AcqRel);
                }
            });
            tx
        });
        let backlog = self.backlog.fetch_add(1, Ordering::AcqRel) + 1;
        if tx.send(packet).is_err() {
            self.backlog.fetch_sub(1, Ordering::AcqRel);
            warn!(
                remote_node_id,
                "TBP legacy offload task is gone; dropping legacy packet"
            );
            return;
        }
        if backlog >= 1024 && backlog.is_power_of_two() {
            warn!(
                remote_node_id,
                backlog, "TBP data reader legacy offload backlog is growing"
            );
        }
    }
}

/// What a data-socket frame is, as seen by the TBP data reader.
enum DataFrame {
    Symbol(Arc<SessionFastPath>),
    TreeDescriptor(Arc<SessionFastPath>),
    /// A `TreeDescriptor` of an unknown or ended session: dropped, never sent to the processor.
    StrayDescriptor(SessionId),
    Tombstoned,
    Legacy,
}

/// TBP dispatch of one shared `Default` data socket reader.
pub(crate) struct TbpDataReader {
    ctx: Arc<TbpNodeContext>,
    processors: ProcessorHandle,
    remote_node_id: NodeId,
    /// Process-unique id of this socket: a reconnect to the same neighbor gets a new one.
    socket_id: u64,
    offload: LegacyOffload,
    reject_log: LogLimiter,
    descriptor_log: LogLimiter,
    /// `(session, tree, generation)` of every descriptor installed from this socket.
    #[cfg(test)]
    announced: ahash::AHashSet<(SessionId, u16, u16)>,
}

impl TbpDataReader {
    pub(crate) fn new(
        ctx: Arc<TbpNodeContext>,
        processors: ProcessorHandle,
        remote_node_id: NodeId,
    ) -> Self {
        Self {
            offload: LegacyOffload::new(processors.clone(), remote_node_id),
            ctx,
            processors,
            remote_node_id,
            socket_id: NEXT_DATA_SOCKET_ID.fetch_add(1, Ordering::Relaxed),
            reject_log: LogLimiter::default(),
            descriptor_log: LogLimiter::default(),
            #[cfg(test)]
            announced: ahash::AHashSet::new(),
        }
    }

    /// Handles one frame. Only a capped child edge or the legacy path with no TBP session
    /// and no offload backlog make this await.
    pub(crate) async fn on_packet(&mut self, packet: Packet) {
        match self.classify(&packet) {
            DataFrame::Symbol(fast_path) => self.on_block_symbol(&fast_path, packet).await,
            DataFrame::TreeDescriptor(fast_path) => self.on_tree_descriptor(&fast_path, &packet),
            DataFrame::StrayDescriptor(session_id) => {
                self.ctx
                    .stats
                    .descriptors_dropped
                    .fetch_add(1, Ordering::Relaxed);
                debug!(
                    session_id,
                    remote_node_id = self.remote_node_id,
                    "TBP data reader dropped a TreeDescriptor of an unknown or ended session"
                );
            }
            DataFrame::Tombstoned => {}
            DataFrame::Legacy => self.on_legacy(packet).await,
        }
    }

    fn classify(&self, packet: &Packet) -> DataFrame {
        let Some(session_id) = packet.lossless_session_id() else {
            return DataFrame::Legacy;
        };
        let Some(header) = packet.tcp_payload().and_then(lossless_session::peek_header) else {
            return DataFrame::Legacy;
        };
        let is_symbol = header.kind == LosslessSessionKind::BlockSymbol as u8;
        let is_descriptor = header.kind == LosslessSessionKind::Control as u8
            && header.ctrl_kind == LosslessSessionCtrlKind::TreeDescriptor as u8;
        if !is_symbol && !is_descriptor {
            return DataFrame::Legacy;
        }
        match self.ctx.registry.get(session_id) {
            Some(fast_path) if is_symbol => DataFrame::Symbol(fast_path),
            Some(fast_path) => DataFrame::TreeDescriptor(fast_path),
            // TBP-only frame: never handed to the processor, whatever the session state
            None if is_descriptor => {
                self.ctx.registry.drop_if_tombstoned(session_id);
                DataFrame::StrayDescriptor(session_id)
            }
            None if self.ctx.registry.drop_if_tombstoned(session_id) => DataFrame::Tombstoned,
            // legacy FEC sessions use BlockSymbol frames through the processor
            None => DataFrame::Legacy,
        }
    }

    /// The synchronous `TreeDescriptor` intercept: validate and install
    /// the plan (per-slot `rcu`), then push the same framed bytes onto the barrier queue of every
    /// local child before the next frame of this socket is read, so the descriptor precedes
    /// every symbol of its `(tree, generation)` on each child edge. A descriptor that fails
    /// validation faults the session (Abort to the source); nothing is installed or relayed.
    fn on_tree_descriptor(&mut self, fast_path: &SessionFastPath, packet: &Packet) {
        let decoded = packet
            .tcp_payload()
            .and_then(lossless_session::decode_control)
            .filter(|(header, _)| header.session_id == fast_path.session_id);
        let Some((
            _,
            LosslessSessionControl::TreeDescriptor {
                tree_id,
                generation,
                edges,
            },
        )) = decoded
        else {
            fast_path.fault(TbpFaultReason::InvalidTreeDescriptor);
            self.note_descriptor_rejected(fast_path.session_id, None, "malformed frame");
            return;
        };
        let data_edges = self.ctx.data_edges.as_ref();
        let from = InboundSocket {
            node: self.remote_node_id,
            socket_id: self.socket_id,
        };
        match fast_path.install_descriptor(tree_id, generation, edges, Some(from), data_edges) {
            Ok(plan) => {
                self.ctx
                    .stats
                    .descriptors_installed
                    .fetch_add(1, Ordering::Relaxed);
                #[cfg(test)]
                self.announced
                    .insert((fast_path.session_id, tree_id, generation));
                let framed = frame_packet(packet);
                for &child in &plan.children {
                    if ChildEdges::push_barrier(data_edges, child, framed.clone()).is_ok() {
                        self.ctx
                            .stats
                            .descriptors_relayed
                            .fetch_add(1, Ordering::Relaxed);
                    } else {
                        // the child edge closed since validation: its symbols cannot follow
                        fast_path.forward_failures.fetch_add(1, Ordering::Relaxed);
                        fast_path.fault(TbpFaultReason::MissingChildEdge);
                    }
                }
                debug!(
                    session_id = fast_path.session_id,
                    remote_node_id = self.remote_node_id,
                    tree_id,
                    generation,
                    children = ?plan.children,
                    "TBP data reader installed a TreeDescriptor"
                );
            }
            Err(TreePlanError::Closed) => {
                self.ctx.registry.drop_if_tombstoned(fast_path.session_id);
            }
            Err(err) => {
                self.note_descriptor_rejected(
                    fast_path.session_id,
                    Some((tree_id, generation)),
                    &err.to_string(),
                );
            }
        }
    }

    fn note_descriptor_rejected(
        &mut self,
        session_id: SessionId,
        tree: Option<(u16, u16)>,
        reason: &str,
    ) {
        self.ctx
            .stats
            .descriptors_rejected
            .fetch_add(1, Ordering::Relaxed);
        if let Some(suppressed) = self.descriptor_log.ready() {
            warn!(
                session_id,
                remote_node_id = self.remote_node_id,
                ?tree,
                reason,
                suppressed,
                "TBP data reader rejected a TreeDescriptor; session faulted"
            );
        }
    }

    async fn on_block_symbol(&mut self, fast_path: &SessionFastPath, packet: Packet) {
        let Some(tcp_range) = packet.tcp_payload_range() else {
            self.reject(fast_path, TbpFaultReason::MalformedFrame);
            return;
        };
        // the exact received frame (no copy), forwarded verbatim to every child as O(1) clones
        let framed = frame_packet(&packet);
        drop(packet);
        let frame_end = FRAME_LEN_BYTES + tcp_range.end;
        let decoded = lossless_session::decode_block_symbol(
            &framed[FRAME_LEN_BYTES + tcp_range.start..frame_end],
        )
        .filter(|(header, _, _)| header.session_id == fast_path.session_id)
        .map(|(_, symbol, payload)| (symbol, payload.len()));
        let Some((symbol, payload_len)) = decoded else {
            self.reject(fast_path, TbpFaultReason::MalformedFrame);
            return;
        };

        let payload_range = frame_end - payload_len..frame_end;
        #[cfg(test)]
        if fast_path.tree_mode == nextmini_messages::lossless_session::TbpTreeMode::Generated
            && !self
                .announced
                .contains(&(fast_path.session_id, symbol.tree_id, symbol.generation))
        {
            self.ctx
                .stats
                .symbols_before_descriptor
                .fetch_add(1, Ordering::Relaxed);
        }
        match fast_path.handle_block_symbol(
            &framed,
            payload_range,
            &symbol,
            self.ctx.data_edges.as_ref(),
            Some(self.socket_id),
        ) {
            SymbolOutcome::Forwarded { capped_children } => {
                self.ctx
                    .stats
                    .symbols_accepted
                    .fetch_add(1, Ordering::Relaxed);
                // A full child edge pauses this reader before the next frame is read
                for child in capped_children {
                    let Some(edge) = self.ctx.edges.data_edge(child) else {
                        continue;
                    };
                    if edge.wait_below_cap().await.is_err() {
                        debug!(
                            session_id = fast_path.session_id,
                            child, "TBP child data edge closed while waiting below its cap"
                        );
                    }
                }
            }
            SymbolOutcome::Rejected(reason) => self.note_rejected(fast_path.session_id, reason),
            SymbolOutcome::Closed => {
                self.ctx.registry.drop_if_tombstoned(fast_path.session_id);
            }
        }
    }

    fn reject(&mut self, fast_path: &SessionFastPath, reason: TbpFaultReason) {
        fast_path.reject_frame(reason);
        self.note_rejected(fast_path.session_id, reason);
    }

    fn note_rejected(&mut self, session_id: SessionId, reason: TbpFaultReason) {
        self.ctx
            .stats
            .symbols_rejected
            .fetch_add(1, Ordering::Relaxed);
        if let Some(suppressed) = self.reject_log.ready() {
            warn!(
                session_id,
                remote_node_id = self.remote_node_id,
                ?reason,
                suppressed,
                "TBP data reader rejected a BlockSymbol frame; session faulted"
            );
        }
    }

    /// Legacy traffic never blocks this reader while a TBP session exists.
    async fn on_legacy(&mut self, packet: Packet) {
        if self.offload.backlog() > 0 {
            self.offload_legacy(packet);
            return;
        }
        if self.ctx.registry.is_empty() {
            // no TBP session: unchanged legacy backpressure
            self.processors.process_packet(packet).await;
            return;
        }
        match self.processors.try_process_packet_or_return(packet) {
            Ok(SendOutcome::Closed) => {
                warn!(
                    remote_node_id = self.remote_node_id,
                    "Processor ingress closed; dropping legacy packet"
                );
            }
            Ok(_) => {}
            Err(packet) => self.offload_legacy(packet),
        }
    }

    fn offload_legacy(&mut self, packet: Packet) {
        self.ctx
            .stats
            .legacy_offloaded
            .fetch_add(1, Ordering::Relaxed);
        self.offload.push(packet);
    }
}

/// Ordered hand-off of locally addressed control frames to the runtime, so a backed-up runtime
/// never stalls transit forwarding on the control socket (N8). One FIFO task per reader keeps
/// the per-socket frame order.
struct LocalDelivery {
    ctx: Arc<TbpNodeContext>,
    remote_node_id: NodeId,
    tx: Option<mpsc::UnboundedSender<(SessionId, InboundFrame)>>,
}

impl LocalDelivery {
    fn push(&mut self, session_id: SessionId, frame: InboundFrame) -> bool {
        let tx = self.tx.get_or_insert_with(|| {
            let (tx, mut rx) = mpsc::unbounded_channel::<(SessionId, InboundFrame)>();
            let ctx = Arc::clone(&self.ctx);
            let remote_node_id = self.remote_node_id;
            tokio::spawn(async move {
                while let Some((session_id, frame)) = rx.recv().await {
                    match ctx.runtime() {
                        Some(runtime) => runtime.deliver(session_id, frame).await,
                        None => warn!(
                            session_id,
                            remote_node_id, "TBP control frame dropped: no lossless runtime"
                        ),
                    }
                }
            });
            tx
        });
        tx.send((session_id, frame)).is_ok()
    }
}

/// TBP dispatch of one `Control` socket reader.
pub(crate) struct TbpControlReader {
    ctx: Arc<TbpNodeContext>,
    processors: ProcessorHandle,
    remote_node_id: NodeId,
    delivery: LocalDelivery,
    drop_log: LogLimiter,
}

impl TbpControlReader {
    pub(crate) fn new(
        ctx: Arc<TbpNodeContext>,
        processors: ProcessorHandle,
        remote_node_id: NodeId,
    ) -> Self {
        Self {
            delivery: LocalDelivery {
                ctx: Arc::clone(&ctx),
                remote_node_id,
                tx: None,
            },
            ctx,
            processors,
            remote_node_id,
            drop_log: LogLimiter::default(),
        }
    }

    /// Delivers a locally addressed control frame to the runtime, or forwards the frame (TTL
    /// decremented) on the control edge of the next hop towards its destination. Every frame
    /// also refreshes the reverse hop towards its origin. Never awaits the runtime.
    pub(crate) async fn on_packet(&mut self, packet: Packet) {
        let Some(session_id) = packet.lossless_session_id() else {
            debug!(
                remote_node_id = self.remote_node_id,
                "Non-lossless packet on a TBP control socket; handing it to the processor"
            );
            self.processors.process_packet(packet).await;
            return;
        };
        let origin = self.ctx.ip_to_node_id(packet.flow_id.src_ip());
        if let Some(origin) = origin {
            self.ctx
                .control
                .learn_reverse_hop(origin, self.remote_node_id);
        }
        let Some(dst_node) = self.ctx.ip_to_node_id(packet.flow_id.dst_ip()) else {
            self.drop_frame(session_id, None, "destination address is not a node");
            return;
        };

        if dst_node != self.ctx.local_node_id() {
            let Some(framed) = forward_frame(&packet) else {
                self.drop_frame(session_id, Some(dst_node), "TTL exhausted (routing loop?)");
                return;
            };
            match self.ctx.control.send_framed(dst_node, framed) {
                Ok(_) => {
                    self.ctx
                        .stats
                        .control_forwarded
                        .fetch_add(1, Ordering::Relaxed);
                }
                Err(err) => {
                    let reason = match err {
                        ControlSendError::NoRoute { .. } => "no control route",
                        ControlSendError::EdgeClosed { .. } => "control edge closed",
                        ControlSendError::InvalidFrame { .. } => "invalid control frame",
                    };
                    self.drop_frame(session_id, Some(dst_node), reason);
                }
            }
            return;
        }

        if self.ctx.runtime().is_none() {
            self.drop_frame(session_id, Some(dst_node), "no lossless runtime connected");
            return;
        }
        let Ok(bytes) = packet.into_tcp_payload_bytes() else {
            self.drop_frame(session_id, Some(dst_node), "control packet has no payload");
            return;
        };
        let frame = InboundFrame {
            bytes,
            peer_id: origin,
        };
        if self.delivery.push(session_id, frame) {
            self.ctx
                .stats
                .control_delivered
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.drop_frame(session_id, Some(dst_node), "local delivery task stopped");
        }
    }

    fn drop_frame(&mut self, session_id: SessionId, dst_node: Option<NodeId>, reason: &str) {
        self.ctx
            .stats
            .control_dropped
            .fetch_add(1, Ordering::Relaxed);
        if let Some(suppressed) = self.drop_log.ready() {
            warn!(
                session_id,
                dst_node,
                remote_node_id = self.remote_node_id,
                reason,
                suppressed,
                "TBP control reader dropped a control frame"
            );
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod e2e;
