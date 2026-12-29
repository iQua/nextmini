//! Tree backpressure (TBP) between the links of a node and its lossless sessions.
//!
//! One [`TbpNodeContext`] per node owns:
//! - the [`LosslessFastPathRegistry`] shared by the data readers and the session tasks;
//! - [`TbpDataEdges`]: [`ChildEdges`] (relay forwarding), [`TbpEdgeLoad`] (reports), and
//!   [`TbpSourceEdges`] (the local TBP source) over the data [`EdgeRegistry`];
//! - [`TbpControlPlane`]: a [`TbpControlSender`] that routes control frames hop by hop over
//!   control connections, using a snapshot of the unicast next hops;
//! - the inbox for control frames addressed to this node, which is the lossless runtime.
//!
//! `links` opens and accepts the connections. [`TbpDataReader`] runs the `BlockSymbol` fast path
//! and installs each `TreeDescriptor` before it reads the next frame (install, then relay onto the
//! children's barrier queues). [`TbpControlReader`] delivers or forwards control frames.
//!
//! Frames: a data connection carries `[u32 BE len][session frame]`, and relays forward the
//! received bytes. A control connection carries `[u32 BE len][Header][session frame]`, a control
//! record (path zero) whose header names the origin, the destination, the session and the hops
//! left, so inconsistent routes cannot loop a frame forever.
//!
//! Control next hop towards `dst`: a direct neighbor first, then the controller's unicast
//! routes, then the neighbor that the last control frame of `dst` arrived from, so replies reach
//! a source that is not a neighbor without reverse routes.

mod links;
mod sockets;

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use ahash::AHashMap;
use arc_swap::{ArcSwap, ArcSwapOption};
use bytes::{BufMut, Bytes, BytesMut};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use nextmini_messages::lossless_session::{
    self, LosslessSessionControl, LosslessSessionCtrlKind, LosslessSessionKind,
};
use nextmini_messages::{INVALID, MAX_WIRE_ID, RoutingTableEntry};

use crate::node::NodeId;
use crate::node::config::LocalConfig;
use crate::node::header::{CONTROL, Header, MAX_HOPS};
use crate::node::network::edge::{EdgeRegistry, EdgeTransportHandle};
use crate::node::network::framing::Drops;
use crate::node::session::api::{InboundFrame, SessionId};
use crate::node::session::fast_path::{
    BelowCapFuture, ChildEdges, ControlSendError, EdgeUnavailable, InboundSocket,
    LosslessFastPathRegistry, SessionFastPath, SymbolOutcome, TBP_LEN_BYTES, TbpControlInbox,
    TbpControlSender, TbpEdgeLoad, TbpFaultReason, TbpNodeServices, TbpSourceEdges, TreePlanError,
};

pub(crate) use links::TbpDialer;
pub(crate) use sockets::verify_required_congestion_control;

/// Source of process-unique data-socket reader ids (`TreePlan::inbound_socket`).
static NEXT_DATA_SOCKET_ID: AtomicU64 = AtomicU64::new(1);

/// Upper bound of learned reverse hops; the least recently refreshed entry is evicted.
const MAX_LEARNED_REVERSE_HOPS: usize = 4096;

/// Session frame of a control record.
const CONTROL_FRAME_START: usize = TBP_LEN_BYTES + Header::LEN;

/// `[u32 BE len][Header][frame]`.
fn control_record(header: Header, frame: &[u8]) -> Bytes {
    let mut record = BytesMut::with_capacity(CONTROL_FRAME_START + frame.len());
    record.put_u32((Header::LEN + frame.len()) as u32);
    record.put_slice(&header.to_bytes());
    record.put_slice(frame);
    record.freeze()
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

/// Unicast TBP control plane: pushes control records onto the control edge of the next hop towards
/// their destination.
pub struct TbpControlPlane {
    local_node_id: NodeId,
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
    fn new(local_node_id: NodeId, edges: Arc<EdgeRegistry>) -> Self {
        Self {
            local_node_id,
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

    /// Pushes one control record onto the control edge of the next hop towards
    /// `dst_node`. Returns the next hop used.
    pub fn send_framed(&self, dst_node: NodeId, framed: Bytes) -> Result<NodeId, ControlSendError> {
        let (hop, edge) = self.resolve_edge(dst_node)?;
        edge.push_control(framed)
            .map_err(|_| ControlSendError::EdgeClosed { dst_node })?;
        Ok(hop)
    }

    /// Header of a control record from this node, or `None` for an ID that does not fit.
    fn control_header(&self, session_id: SessionId, dst_node: NodeId) -> Option<Header> {
        let wire_id = |node: NodeId| (node <= MAX_WIRE_ID).then_some(node as u32);
        Some(Header {
            kind: CONTROL,
            path: 0,
            hops: MAX_HOPS,
            source: wire_id(self.local_node_id)?,
            destination: wire_id(dst_node)?,
            label: session_id,
        })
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
            "TreeDescriptor frames travel on data connections"
        );
        // encoding asserts validity; an oversized frame must fail here instead of panicking
        let result = if control.validate().is_err() {
            Err(ControlSendError::InvalidFrame { dst_node })
        } else {
            match self.control_header(session_id, dst_node) {
                Some(header) => {
                    let frame = lossless_session::encode_control(session_id, control);
                    self.send_framed(dst_node, control_record(header, &frame))
                        .map(|_| ())
                }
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
    inbox: ArcSwapOption<Box<dyn TbpControlInbox>>,
    stats: TbpReaderStats,
}

impl fmt::Debug for TbpNodeContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TbpNodeContext")
            .field("local_node_id", &self.config.node_id)
            .field("registry", &self.registry)
            .field("control", &self.control)
            .field("inbox_connected", &self.inbox.load().is_some())
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

impl TbpNodeContext {
    pub fn new(config: &LocalConfig) -> Self {
        let edges = Arc::new(EdgeRegistry::default());
        Self {
            registry: Arc::new(LosslessFastPathRegistry::new()),
            data_edges: Arc::new(TbpDataEdges {
                edges: Arc::clone(&edges),
                include_tcp_excess_inflight: config.tcp_edge_tuning.include_tcp_excess_inflight,
            }),
            control: Arc::new(TbpControlPlane::new(config.node_id, Arc::clone(&edges))),
            edges,
            inbox: ArcSwapOption::empty(),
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

    #[cfg(test)]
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

    /// Replaces the next hops of control frames by the controller's routing entries.
    pub fn install_unicast_routes(&self, routes: &[RoutingTableEntry]) {
        self.control.install_unicast_routes(routes);
    }

    /// Connects the lossless runtime, which receives locally addressed control frames.
    pub fn connect_runtime(&self, runtime: impl TbpControlInbox + 'static) {
        self.inbox.store(Some(Arc::new(Box::new(runtime))));
    }
}

/// TBP dispatch of one data connection.
pub(crate) struct TbpDataReader {
    ctx: Arc<TbpNodeContext>,
    remote_node_id: NodeId,
    /// Process-unique id of this connection: a reconnect to the same neighbor gets a new one.
    socket_id: u64,
    drops: Drops,
    /// `(session, tree, generation)` of every descriptor installed from this socket.
    #[cfg(test)]
    announced: ahash::AHashSet<(SessionId, u16, u16)>,
}

impl TbpDataReader {
    pub(crate) fn new(ctx: Arc<TbpNodeContext>, remote_node_id: NodeId) -> Self {
        Self {
            ctx,
            remote_node_id,
            socket_id: NEXT_DATA_SOCKET_ID.fetch_add(1, Ordering::Relaxed),
            drops: Drops::default(),
            #[cfg(test)]
            announced: ahash::AHashSet::new(),
        }
    }

    /// Handles one `[u32 BE len][session frame]`. Only a capped child edge makes this await.
    pub(crate) async fn on_frame(&mut self, framed: Bytes) {
        let Some(header) = lossless_session::peek_header(&framed[TBP_LEN_BYTES..]) else {
            self.note_dropped(0, "not a session frame");
            return;
        };
        let session_id = header.session_id;
        let is_symbol = header.kind == LosslessSessionKind::BlockSymbol as u8;
        let is_descriptor = header.kind == LosslessSessionKind::Control as u8
            && header.ctrl_kind == LosslessSessionCtrlKind::TreeDescriptor as u8;
        if !is_symbol && !is_descriptor {
            self.note_dropped(session_id, "neither a symbol nor a tree descriptor");
            return;
        }
        let Some(fast_path) = self.ctx.registry.get(session_id) else {
            self.ctx.registry.drop_if_tombstoned(session_id);
            if is_descriptor {
                self.ctx
                    .stats
                    .descriptors_dropped
                    .fetch_add(1, Ordering::Relaxed);
            }
            debug!(
                session_id,
                remote_node_id = self.remote_node_id,
                is_descriptor,
                "TBP data reader dropped a frame of an unknown or ended session"
            );
            return;
        };
        if is_symbol {
            self.on_block_symbol(&fast_path, framed).await;
        } else {
            self.on_tree_descriptor(&fast_path, framed);
        }
    }

    fn note_dropped(&mut self, session_id: SessionId, reason: &str) {
        if let Some(drops) = self.drops.record_count(1) {
            warn!(
                drops,
                session_id,
                remote_node_id = self.remote_node_id,
                reason,
                "TBP data reader dropped a frame"
            );
        }
    }

    /// The synchronous `TreeDescriptor` intercept: validate and install
    /// the plan (per-slot `rcu`), then push the same framed bytes onto the barrier queue of every
    /// local child before the next frame of this socket is read, so the descriptor precedes
    /// every symbol of its `(tree, generation)` on each child edge. A descriptor that fails
    /// validation faults the session (Abort to the source); nothing is installed or relayed.
    fn on_tree_descriptor(&mut self, fast_path: &SessionFastPath, framed: Bytes) {
        let decoded = lossless_session::decode_control(&framed[TBP_LEN_BYTES..]);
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
        if let Some(drops) = self.drops.record_count(1) {
            warn!(
                drops,
                session_id,
                remote_node_id = self.remote_node_id,
                ?tree,
                reason,
                "TBP data reader rejected a TreeDescriptor; session faulted"
            );
        }
    }

    async fn on_block_symbol(&mut self, fast_path: &SessionFastPath, framed: Bytes) {
        // the received frame is forwarded verbatim to every child as O(1) clones
        let decoded = lossless_session::decode_block_symbol(&framed[TBP_LEN_BYTES..])
            .map(|(_, symbol, payload)| (symbol, payload.len()));
        let Some((symbol, payload_len)) = decoded else {
            self.reject(fast_path, TbpFaultReason::MalformedFrame);
            return;
        };

        let payload_range = framed.len() - payload_len..framed.len();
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
        if let Some(drops) = self.drops.record_count(1) {
            warn!(
                drops,
                session_id,
                remote_node_id = self.remote_node_id,
                ?reason,
                "TBP data reader rejected a BlockSymbol frame; session faulted"
            );
        }
    }
}

/// Ordered hand-off of locally addressed control frames to the runtime, so a backed-up runtime
/// never stalls transit forwarding on the control connection. One FIFO task per reader keeps the
/// frame order.
struct LocalDelivery {
    ctx: Arc<TbpNodeContext>,
    tx: Option<mpsc::UnboundedSender<(SessionId, InboundFrame)>>,
}

impl LocalDelivery {
    fn push(&mut self, session_id: SessionId, frame: InboundFrame) -> bool {
        let tx = self.tx.get_or_insert_with(|| {
            let (tx, mut rx) = mpsc::unbounded_channel::<(SessionId, InboundFrame)>();
            let ctx = Arc::clone(&self.ctx);
            tokio::spawn(async move {
                while let Some((session_id, frame)) = rx.recv().await {
                    if let Some(inbox) = ctx.inbox.load_full() {
                        inbox.deliver_control(session_id, frame).await;
                    }
                }
            });
            tx
        });
        tx.send((session_id, frame)).is_ok()
    }
}

/// TBP dispatch of one control connection.
pub(crate) struct TbpControlReader {
    ctx: Arc<TbpNodeContext>,
    remote_node_id: NodeId,
    delivery: LocalDelivery,
    drops: Drops,
}

impl TbpControlReader {
    pub(crate) fn new(ctx: Arc<TbpNodeContext>, remote_node_id: NodeId) -> Self {
        Self {
            delivery: LocalDelivery {
                ctx: Arc::clone(&ctx),
                tx: None,
            },
            ctx,
            remote_node_id,
            drops: Drops::default(),
        }
    }

    /// Delivers a control record addressed to this node to the runtime, or forwards it on the
    /// control edge of the next hop towards its destination. Every record also refreshes the
    /// reverse hop towards its origin. Never waits for the runtime.
    pub(crate) fn on_record(&mut self, record: Bytes) {
        let Some(mut header) = Header::parse(&record[TBP_LEN_BYTES..])
            .filter(|header| header.kind == CONTROL && header.path == 0)
        else {
            self.drop_frame(0, None, "not a control record");
            return;
        };
        let session_id = header.label;
        let origin = header.source as NodeId;
        let dst_node = header.destination as NodeId;
        self.ctx
            .control
            .learn_reverse_hop(origin, self.remote_node_id);

        if dst_node != self.ctx.local_node_id() {
            if !header.advance() {
                self.drop_frame(session_id, Some(dst_node), "hop limit reached");
                return;
            }
            // nothing else refers to the record yet, so this rewrites its header in place
            let mut record = BytesMut::from(record);
            record[TBP_LEN_BYTES..CONTROL_FRAME_START].copy_from_slice(&header.to_bytes());
            match self.ctx.control.send_framed(dst_node, record.freeze()) {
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

        if self.ctx.inbox.load().is_none() {
            self.drop_frame(session_id, Some(dst_node), "no lossless runtime connected");
            return;
        }
        let frame = InboundFrame {
            bytes: record.slice(CONTROL_FRAME_START..),
            peer_id: Some(origin),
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
        if let Some(drops) = self.drops.record_count(1) {
            warn!(
                drops,
                session_id,
                dst_node,
                remote_node_id = self.remote_node_id,
                reason,
                "TBP control reader dropped a control frame"
            );
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod e2e;
