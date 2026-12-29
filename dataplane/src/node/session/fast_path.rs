//! Lock-free TBP per-session fast path.
//!
//! The data-socket reader looks up a [`SessionFastPath`] in the node-wide
//! [`LosslessFastPathRegistry`] for every TBP `BlockSymbol` frame and calls
//! [`SessionFastPath::handle_block_symbol`] synchronously. That call never awaits:
//! it validates the frame, hands needed symbols to the session's decode worker,
//! updates the per-tree receive counters, and pushes the same framed bytes onto
//! every child data edge of the symbol's tree.
//!
//! Strict order inside `handle_block_symbol` (decode is queued before the count is published):
//! 1. Step A: validate; enqueue `DecodeWorkItem::Symbol` into `decode_tx`.
//! 2. Step B: bump `rx_tree_counts[k]`, wake the `SourceDone` barrier (every symbol)
//!    and the reporter (every `report_m` symbols).
//! 3. Step C: forward to children.
//!
//! Any thread that observes `rx_tree_counts[k] >= s_k` therefore knows every
//! needed symbol up to `s_k` is already queued ahead of anything it enqueues next.

use std::collections::VecDeque;
use std::fmt::{Debug, Display, Formatter};
use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};

use ahash::{AHashMap, AHashSet};
use arc_swap::{ArcSwap, ArcSwapOption};
use bytes::{BufMut, Bytes, BytesMut};
use smallvec::SmallVec;
use tokio::sync::{Notify, mpsc};

use nextmini_messages::lossless_session::{
    LosslessSessionBlockSymbol, LosslessSessionControl, LosslessSessionManifest,
    LosslessSessionMode, TbpTreeMode, arborescence_root,
};

use crate::node::NodeId;
use crate::node::session::api::{InboundFrame, SessionId};
use crate::node::session::plan::BlockPlan;

/// Default number of recently ended session ids remembered by the registry.
pub const DEFAULT_TOMBSTONE_CAPACITY: usize = 1024;

/// Upper bound on tree slots (`max_tree_id + 1`) of one TBP session, so a `TbpReport` listing
/// every slot (10 bytes each) always fits one control frame with room for out-edges.
pub const MAX_TBP_TREE_SLOTS: usize = 4096;

/// Length prefix of a frame on a TBP data connection: `[u32 BE len][session frame]`.
pub const TBP_LEN_BYTES: usize = std::mem::size_of::<u32>();

/// Frames one encoded session frame for a TBP data connection.
pub fn length_prefixed(frame: &[u8]) -> Bytes {
    let mut framed = BytesMut::with_capacity(TBP_LEN_BYTES + frame.len());
    framed.put_u32(frame.len() as u32);
    framed.put_slice(frame);
    framed.freeze()
}

/// One symbol handed from the fast path to the session decode worker.
///
/// `payload` is a zero-copy slice of the received frame; it keeps the whole `frame_len`-byte
/// frame alive (counted in `pinned_rx_bytes`) until the decode worker copies it into its block
/// arena.
#[derive(Debug)]
pub struct RawBlockSymbol {
    pub block_id: u64,
    pub symbol_id: u32,
    pub payload: Bytes,
    pub frame_len: usize,
}

/// Work consumed in FIFO order by one session decode worker.
#[derive(Debug)]
pub enum DecodeWorkItem {
    /// One received symbol for a block that was not yet complete at enqueue time.
    Symbol(RawBlockSymbol),
    /// Pushed only after every `rx_tree_counts[k] >= s_k` of `SourceDone(round_id)` was
    /// observed, so the worker evaluates the round strictly after applying those symbols.
    EvaluateSourceDone { round_id: u32 },
}

/// Forwarding plan of one tree slot as seen by the local node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TreePlan {
    /// Tree generation carried by every `BlockSymbol` of this plan (0 in Family mode).
    pub generation: u16,
    /// Children of the local node in this tree.
    pub children: SmallVec<NodeId, 8>,
    /// Full directed `(parent, child)` edge list of the tree.
    pub edges: Vec<(u32, u32)>,
    /// Generated plans: the data socket (reader) that delivered the `TreeDescriptor`. The
    /// barrier orders a descriptor before its symbols on that socket only, so a symbol of this
    /// plan arriving on any other socket (e.g. after a reconnect) is rejected. `None`: unchecked.
    pub inbound_socket: Option<u64>,
    /// Generated plans: identity of every child's data edge when the plan was installed; a
    /// replaced or closed child edge lost its queued frames, so the session is faulted.
    pub child_epochs: SmallVec<(NodeId, u64), 8>,
}

impl TreePlan {
    /// Build a plan whose children are the targets of edges leaving `local_node_id`.
    pub fn from_edges(local_node_id: NodeId, generation: u16, edges: Vec<(u32, u32)>) -> Self {
        let mut children: SmallVec<NodeId, 8> = SmallVec::new();
        for &(parent, child) in &edges {
            let child = child as NodeId;
            if parent as NodeId == local_node_id && !children.contains(&child) {
                children.push(child);
            }
        }
        Self {
            generation,
            children,
            edges,
            inbound_socket: None,
            child_epochs: SmallVec::new(),
        }
    }
}

/// The data socket a frame arrived on: the neighbor and the process-unique id of its reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InboundSocket {
    pub node: NodeId,
    pub socket_id: u64,
}

/// Reason a TBP session faulted. The code doubles as the `Abort` reason sent to the source.
#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TbpFaultReason {
    BlockIdOutOfRange = 1,
    PayloadLengthMismatch = 2,
    TreeNotAdvertised = 3,
    MissingTreePlan = 4,
    GenerationMismatch = 5,
    MissingChildEdge = 6,
    InvalidTreeDescriptor = 7,
    /// The frame for a TBP session is not a decodable v9 `BlockSymbol` of that session.
    MalformedFrame = 8,
    /// A Generated-mode symbol arrived on another data socket than its tree's descriptor.
    InboundSocketMismatch = 9,
    /// The receiver could not allocate a block arena: the block can never complete.
    AllocationFailed = 10,
    /// The local application cancelled the session (`abort`); never a fast-path fault, only
    /// an `Abort` reason.
    Cancelled = 11,
    /// A decoded block could not be written to the receiver's sink (buffer growth or file
    /// write failed): the object can never be complete at this receiver.
    SinkWriteFailed = 12,
}

impl TbpFaultReason {
    /// Wire code used as `Abort.reason`.
    pub const fn code(self) -> u32 {
        self as u32
    }

    /// Decode a fault code.
    pub fn from_code(code: u32) -> Option<Self> {
        Some(match code {
            1 => Self::BlockIdOutOfRange,
            2 => Self::PayloadLengthMismatch,
            3 => Self::TreeNotAdvertised,
            4 => Self::MissingTreePlan,
            5 => Self::GenerationMismatch,
            6 => Self::MissingChildEdge,
            7 => Self::InvalidTreeDescriptor,
            8 => Self::MalformedFrame,
            9 => Self::InboundSocketMismatch,
            10 => Self::AllocationFailed,
            11 => Self::Cancelled,
            12 => Self::SinkWriteFailed,
            _ => return None,
        })
    }
}

/// Result of feeding one `BlockSymbol` through the fast path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SymbolOutcome {
    /// Accepted and forwarded. Children whose edge reached its TBP FIFO cap are listed so the
    /// async caller can `wait_below_cap` before reading the next frame.
    Forwarded {
        capped_children: SmallVec<NodeId, 4>,
    },
    /// Failed validation; the session is faulted and `rx_rejected_frames` was incremented.
    Rejected(TbpFaultReason),
    /// The session was torn down concurrently; the frame was dropped.
    Closed,
}

/// The child data edge does not exist or is closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EdgeUnavailable;

/// Child data edges reachable from the data-socket reader.
pub trait ChildEdges: Send + Sync {
    /// Identity of the live shared data edge to `child` (changes when the edge is replaced), or
    /// `None` when no live edge exists (`TreeDescriptor` validation).
    fn child_edge_epoch(&self, child: NodeId) -> Option<u64>;

    /// Push one complete pre-framed frame (a relayed `TreeDescriptor`) onto the strict-FIFO
    /// barrier queue of the child's data edge, so it precedes every symbol pushed afterwards.
    fn push_barrier(&self, child: NodeId, frame: Bytes) -> Result<(), EdgeUnavailable>;

    /// Push one complete pre-framed TBP symbol onto the child's TBP data queue without
    /// blocking. Returns `Ok(true)` when the edge is at or over its FIFO cap after the push.
    fn push_tbp_symbol(
        &self,
        child: NodeId,
        session_id: SessionId,
        frame: Bytes,
    ) -> Result<bool, EdgeUnavailable>;
}

/// Failure to hand a TBP control frame to the control plane.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ControlSendError {
    /// No control edge or next hop towards `dst_node`.
    NoRoute { dst_node: NodeId },
    /// The control edge towards `dst_node` is closed.
    EdgeClosed { dst_node: NodeId },
    /// The control frame does not validate (e.g. it exceeds the control frame size limit).
    InvalidFrame { dst_node: NodeId },
}

impl Display for ControlSendError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoRoute { dst_node } => write!(f, "no control route to node {dst_node}"),
            Self::EdgeClosed { dst_node } => write!(f, "control edge to node {dst_node} closed"),
            Self::InvalidFrame { dst_node } => {
                write!(f, "control frame for node {dst_node} does not validate")
            }
        }
    }
}

impl std::error::Error for ControlSendError {}

/// Non-blocking sender of unicast TBP control frames over `Control` edges.
pub trait TbpControlSender: Send + Sync {
    fn send_control(
        &self,
        session_id: SessionId,
        dst_node: NodeId,
        control: &LosslessSessionControl,
    ) -> Result<(), ControlSendError>;

    /// Whether a live control edge (direct, routed, or learned) leads towards `dst_node`.
    /// Healthy sessions are only orphaned after losing every route to their source.
    fn has_route(&self, dst_node: NodeId) -> bool;
}

/// Takes the control frames that are addressed to this node.
pub trait TbpControlInbox: Send + Sync {
    fn deliver_control(
        &self,
        session_id: SessionId,
        frame: InboundFrame,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}

/// Read-only view of the local node's data edges used by `TbpReport`.
pub trait TbpEdgeLoad: Send + Sync {
    /// Remote node ids with a live shared data edge.
    fn live_data_edges(&self) -> Vec<NodeId>;

    /// Queue depth of the data edge towards `dst` in symbols of `frame_bytes` framed bytes,
    /// or `None` when the edge is not live.
    fn queue_symbols(&self, dst: NodeId, frame_bytes: usize) -> Option<u32>;

    /// Identity of the live data edge towards `dst` (changes when the edge is replaced), or
    /// `None` when no live edge exists.
    fn edge_epoch(&self, dst: NodeId) -> Option<u64>;

    /// Bytes received from `src` on the shared data connection and not yet read, in symbols of
    /// `frame_bytes` (rounded up), or `None` when no live edge to `src` exists or the platform
    /// cannot tell.
    fn inbound_symbols(&self, src: NodeId, frame_bytes: usize) -> Option<u32> {
        let _ = (src, frame_bytes);
        None
    }
}

/// Future returned by [`TbpSourceEdges::below_cap_notified`].
pub type BelowCapFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The source's view of its own shared data edges (TBP sender).
///
/// Implemented on the node-wide edge registry. Every method is non-blocking.
pub trait TbpSourceEdges: Send + Sync {
    /// Push one complete pre-framed `[u32 BE len][session frame]` TBP symbol onto the TBP data queue
    /// of the edge towards `dst` without blocking. Returns `Ok(true)` when the edge is at or over
    /// its FIFO cap after the push.
    fn push_tbp_symbol(
        &self,
        dst: NodeId,
        session_id: SessionId,
        frame: Bytes,
    ) -> Result<bool, EdgeUnavailable>;

    /// Push one pre-framed frame onto the strict-FIFO barrier queue of the edge towards `dst`
    /// (`TreeDescriptor`, TBP-Generated); the edge writer emits it before any symbol pushed later.
    fn push_barrier(&self, dst: NodeId, frame: Bytes) -> Result<(), EdgeUnavailable>;

    /// Queue depth of the edge towards `dst` (user-space TBP queue plus kernel backlog) in
    /// symbols of `frame_bytes` framed bytes, or `None` when the edge is not live.
    fn queue_symbols(&self, dst: NodeId, frame_bytes: usize) -> Option<u32>;

    /// Identity of the live data edge towards `dst`; it changes when the edge is replaced by a
    /// reconnect and becomes `None` once the edge closes.
    fn edge_epoch(&self, dst: NodeId) -> Option<u64>;

    /// A future that resolves once the edge towards `dst` is below its FIFO cap or closed, or
    /// `None` when no such edge exists. Implementations must register the waiter before checking
    /// the queue and return an already-resolved future when the edge is below its
    /// cap at call time, so a drain between `push_tbp_symbol` and this call is never lost.
    fn below_cap_notified(&self, dst: NodeId) -> Option<BelowCapFuture>;

    /// The queue of the edge towards `dst` in two parts, in symbols of `frame_bytes` framed
    /// bytes: TBP frames still in user space, and unsent kernel bytes. `None` when the edge is
    /// not live. The default counts the whole queue as user space.
    fn queue_parts(&self, dst: NodeId, frame_bytes: usize) -> Option<(u32, u32)> {
        self.queue_symbols(dst, frame_bytes).map(|q| (q, 0))
    }

    /// Late binding: a future that resolves once fewer than `level` TBP frames (below the FIFO
    /// cap) wait in user space on the edge towards `dst`, or the edge closes; `None` when no
    /// such edge exists. Same contract as [`Self::below_cap_notified`]. An edge has one such
    /// level, shared by every session that waits on it.
    fn below_level_notified(&self, dst: NodeId, level: u64) -> Option<BelowCapFuture>;
}

/// Node-wide TBP services handed to the lossless runtime (one instance per node).
#[derive(Clone)]
pub struct TbpNodeServices {
    /// Local node id (role detection and directed out-edge filtering).
    pub local_node_id: NodeId,
    /// Node-wide fast-path registry shared with the data-socket readers.
    pub registry: Arc<LosslessFastPathRegistry>,
    /// Unicast control-frame sender.
    pub control: Arc<dyn TbpControlSender>,
    /// Data-edge liveness and queue view.
    pub edges: Arc<dyn TbpEdgeLoad>,
    /// The local node's own data edges as used by a TBP source.
    pub source_edges: Arc<dyn TbpSourceEdges>,
}

impl Debug for TbpNodeServices {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TbpNodeServices")
            .field("local_node_id", &self.local_node_id)
            .field("registry", &self.registry)
            .finish_non_exhaustive()
    }
}

/// Manifest shapes that cannot back a TBP fast path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FastPathBuildError {
    NotFec,
    MissingTbpExt,
    InvalidGeometry,
    NoTreeIds,
    TooManyTreeSlots,
    AllocationFailed,
}

impl Display for FastPathBuildError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let text = match self {
            Self::NotFec => "TBP requires a FEC manifest",
            Self::MissingTbpExt => "manifest has no TBP extension",
            Self::InvalidGeometry => "manifest block/symbol geometry is invalid",
            Self::NoTreeIds => "manifest advertises no FEC tree ids",
            Self::TooManyTreeSlots => "manifest tree ids exceed the TBP tree slot limit",
            Self::AllocationFailed => "failed to allocate fast-path state",
        };
        f.write_str(text)
    }
}

impl std::error::Error for FastPathBuildError {}

/// Errors returned when installing a generated tree plan (`TreeDescriptor`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TreePlanError {
    TreeNotAdvertised {
        tree_id: u16,
    },
    FamilyModeIsStatic,
    ZeroGeneration,
    MissingChildEdge {
        child: NodeId,
    },
    /// The edges are not an out-arborescence (empty, self-loop, two parents, cycle, or several
    /// roots).
    NotAnArborescence,
    /// The tree is not rooted at the session source.
    RootMismatch {
        root: u32,
        source: NodeId,
    },
    /// An edge is not one of the manifest's directed overlay edges.
    EdgeNotInOverlay {
        src: u32,
        dst: u32,
    },
    /// A manifest receiver is not on the tree (its `S_k` barrier could never be met).
    ReceiverNotSpanned {
        receiver: u32,
    },
    /// The local node has no parent in the tree, or its parent is not the neighbor the
    /// descriptor arrived from.
    WrongParent {
        expected: Option<NodeId>,
        actual: Option<u32>,
    },
    /// The slot already holds a different plan of the same generation.
    GenerationConflict {
        generation: u16,
    },
    /// The session was torn down.
    Closed,
}

impl Display for TreePlanError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TreeNotAdvertised { tree_id } => {
                write!(f, "tree {tree_id} is not advertised by the manifest")
            }
            Self::FamilyModeIsStatic => f.write_str("Family-mode tree plans are static"),
            Self::ZeroGeneration => f.write_str("generated trees never use generation 0"),
            Self::MissingChildEdge { child } => write!(f, "no live data edge to child {child}"),
            Self::NotAnArborescence => f.write_str("edges are not an out-arborescence"),
            Self::RootMismatch { root, source } => {
                write!(f, "tree root {root} is not the source {source}")
            }
            Self::EdgeNotInOverlay { src, dst } => {
                write!(f, "edge ({src}, {dst}) is not a directed overlay edge")
            }
            Self::ReceiverNotSpanned { receiver } => {
                write!(f, "receiver {receiver} is not on the tree")
            }
            Self::WrongParent { expected, actual } => write!(
                f,
                "local parent {actual:?} does not match the sending neighbor {expected:?}"
            ),
            Self::GenerationConflict { generation } => {
                write!(
                    f,
                    "a different plan of generation {generation} is installed"
                )
            }
            Self::Closed => f.write_str("session closed"),
        }
    }
}

/// Lock-free per-session TBP state shared by data readers, the session task, the decode
/// worker, the barrier task, and the reporter.
pub struct SessionFastPath {
    pub session_id: SessionId,
    pub local_node_id: NodeId,
    pub is_receiver: bool,
    pub tree_mode: TbpTreeMode,
    pub total_blocks: u64,
    pub symbol_size: usize,
    report_m: u64,
    valid_tree_bitmap: Box<[u64]>,
    /// `r_u[k]`: symbols received per tree slot (monotone, never reset).
    pub rx_tree_counts: Box<[AtomicU64]>,
    pub rx_total_symbols: AtomicU64,
    complete_blocks_bitset: Box<[AtomicU64]>,
    pub all_blocks_decoded: AtomicBool,
    pub report_wakeup: Notify,
    pub barrier_pending: AtomicBool,
    pub barrier_wakeup: Notify,
    /// Payload bytes queued in `decode_tx` but not yet consumed.
    pub queued_decode_bytes: AtomicU64,
    /// Bytes of received network frames kept alive by the decode path: a queued symbol pins its
    /// whole frame until the decode worker copies the payload into its block arena and drops
    /// the frame, so this returns to 0 once `decode_tx` drains, however long blocks stay
    /// incomplete.
    pub pinned_rx_bytes: AtomicU64,
    pub rx_rejected_frames: AtomicU64,
    pub forward_failures: AtomicU64,
    faulted: AtomicBool,
    fault_reason: AtomicU32,
    pub fault_notify: Notify,
    closed: AtomicBool,
    decode_tx: Option<mpsc::UnboundedSender<DecodeWorkItem>>,
    trees: Box<[ArcSwapOption<TreePlan>]>,
    /// Session source (the root every generated tree must have), when known.
    source_node_id: Option<NodeId>,
    /// Manifest receivers, sorted (every generated tree must span them).
    receiver_ids: Box<[u32]>,
    /// Manifest directed overlay edges (every generated tree edge must be one of them).
    directed_edges: AHashSet<(u32, u32)>,
}

impl Debug for SessionFastPath {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionFastPath")
            .field("session_id", &self.session_id)
            .field("local_node_id", &self.local_node_id)
            .field("is_receiver", &self.is_receiver)
            .field("tree_mode", &self.tree_mode)
            .field("total_blocks", &self.total_blocks)
            .field("symbol_size", &self.symbol_size)
            .field("rx_total_symbols", &self.rx_total_symbols)
            .field("faulted", &self.faulted)
            .finish_non_exhaustive()
    }
}

fn try_zeroed_atomics(len: usize) -> Option<Box<[AtomicU64]>> {
    let mut out = Vec::new();
    out.try_reserve_exact(len).ok()?;
    out.extend((0..len).map(|_| AtomicU64::new(0)));
    Some(out.into_boxed_slice())
}

impl SessionFastPath {
    /// Build the fast path from a validated FEC manifest carrying the TBP extension.
    ///
    /// Tree tables are sized from `max(manifest.fec.tree_ids) + 1`. In Family mode every
    /// manifest family tree is installed at generation 0 with the local node's children.
    pub fn from_manifest(
        session_id: SessionId,
        local_node_id: NodeId,
        is_receiver: bool,
        manifest: &LosslessSessionManifest,
        report_m: u64,
        decode_tx: Option<mpsc::UnboundedSender<DecodeWorkItem>>,
    ) -> Result<Self, FastPathBuildError> {
        let LosslessSessionMode::Fec(fec) = &manifest.mode else {
            return Err(FastPathBuildError::NotFec);
        };
        let Some(ext) = manifest.tbp.as_ref() else {
            return Err(FastPathBuildError::MissingTbpExt);
        };
        let block_size = usize::try_from(manifest.block_size)
            .map_err(|_| FastPathBuildError::InvalidGeometry)?;
        let geometry = BlockPlan::new(manifest.total_bytes, block_size)
            .and_then(|plan| plan.symbol_geometry(fec.symbols_per_block))
            .map_err(|_| FastPathBuildError::InvalidGeometry)?;
        let max_tree_id = fec
            .tree_ids
            .iter()
            .copied()
            .max()
            .ok_or(FastPathBuildError::NoTreeIds)? as usize;
        let slots = max_tree_id + 1;
        if slots > MAX_TBP_TREE_SLOTS {
            return Err(FastPathBuildError::TooManyTreeSlots);
        }

        let mut valid_tree_bitmap = vec![0u64; slots.div_ceil(64)].into_boxed_slice();
        for &tree_id in &fec.tree_ids {
            let tree_id = tree_id as usize;
            valid_tree_bitmap[tree_id / 64] |= 1u64 << (tree_id % 64);
        }
        let block_words = usize::try_from(manifest.total_blocks.div_ceil(64))
            .map_err(|_| FastPathBuildError::AllocationFailed)?;
        let complete_blocks_bitset =
            try_zeroed_atomics(block_words).ok_or(FastPathBuildError::AllocationFailed)?;
        let rx_tree_counts =
            try_zeroed_atomics(slots).ok_or(FastPathBuildError::AllocationFailed)?;
        let trees: Box<[ArcSwapOption<TreePlan>]> =
            (0..slots).map(|_| ArcSwapOption::empty()).collect();

        if ext.tree_mode == TbpTreeMode::Family {
            for tree in &ext.family_trees {
                if let Some(slot) = trees.get(tree.tree_id as usize) {
                    slot.store(Some(Arc::new(TreePlan::from_edges(
                        local_node_id,
                        0,
                        tree.edges.clone(),
                    ))));
                }
            }
        }

        Ok(Self {
            session_id,
            local_node_id,
            is_receiver,
            tree_mode: ext.tree_mode,
            total_blocks: manifest.total_blocks,
            symbol_size: geometry.symbol_size(),
            report_m: report_m.max(1),
            valid_tree_bitmap,
            rx_tree_counts,
            rx_total_symbols: AtomicU64::new(0),
            complete_blocks_bitset,
            all_blocks_decoded: AtomicBool::new(manifest.total_blocks == 0),
            report_wakeup: Notify::new(),
            barrier_pending: AtomicBool::new(false),
            barrier_wakeup: Notify::new(),
            queued_decode_bytes: AtomicU64::new(0),
            pinned_rx_bytes: AtomicU64::new(0),
            rx_rejected_frames: AtomicU64::new(0),
            forward_failures: AtomicU64::new(0),
            faulted: AtomicBool::new(false),
            fault_reason: AtomicU32::new(0),
            fault_notify: Notify::new(),
            closed: AtomicBool::new(false),
            decode_tx: if is_receiver { decode_tx } else { None },
            trees,
            source_node_id: None,
            receiver_ids: {
                let mut receivers = ext.receiver_ids.clone();
                receivers.sort_unstable();
                receivers.dedup();
                receivers.into_boxed_slice()
            },
            directed_edges: ext.directed_edges.iter().copied().collect(),
        })
    }

    /// Records the session source: every `TreeDescriptor` must then be rooted at it.
    pub fn with_source_node(mut self, source_node_id: NodeId) -> Self {
        self.source_node_id = Some(source_node_id);
        self
    }

    /// Number of tree slots (`max_tree_id + 1`).
    pub fn tree_slot_count(&self) -> usize {
        self.trees.len()
    }

    /// Whether `tree_id` was advertised in the manifest.
    pub fn is_tree_valid(&self, tree_id: u16) -> bool {
        let tree_id = tree_id as usize;
        self.valid_tree_bitmap
            .get(tree_id / 64)
            .is_some_and(|word| word & (1u64 << (tree_id % 64)) != 0)
    }

    /// Current forwarding plan of `tree_id`.
    pub fn tree_plan(&self, tree_id: u16) -> Option<Arc<TreePlan>> {
        self.trees.get(tree_id as usize)?.load_full()
    }

    /// Received symbol count of tree `k`.
    #[cfg(test)]
    pub fn rx_tree_count(&self, tree_id: u16) -> u64 {
        self.rx_tree_counts
            .get(tree_id as usize)
            .map_or(0, |count| count.load(Ordering::Acquire))
    }

    /// Whether `block_id` was fully decoded locally.
    pub fn is_block_complete(&self, block_id: u64) -> bool {
        let Ok(word) = usize::try_from(block_id / 64) else {
            return false;
        };
        self.complete_blocks_bitset
            .get(word)
            .is_some_and(|bits| bits.load(Ordering::Acquire) & (1u64 << (block_id % 64)) != 0)
    }

    /// Mark `block_id` complete; returns true when it was not complete before.
    pub(crate) fn mark_block_complete(&self, block_id: u64) -> bool {
        let Ok(word) = usize::try_from(block_id / 64) else {
            return false;
        };
        let Some(bits) = self.complete_blocks_bitset.get(word) else {
            return false;
        };
        let mask = 1u64 << (block_id % 64);
        bits.fetch_or(mask, Ordering::AcqRel) & mask == 0
    }

    /// Whether the session faulted.
    pub fn is_faulted(&self) -> bool {
        self.faulted.load(Ordering::Acquire)
    }

    /// First recorded fault reason.
    pub fn fault_reason(&self) -> Option<TbpFaultReason> {
        TbpFaultReason::from_code(self.fault_reason.load(Ordering::Acquire))
    }

    /// Fault the session (first reason wins) and wake the session task.
    pub fn fault(&self, reason: TbpFaultReason) {
        let _ = self.fault_reason.compare_exchange(
            0,
            reason.code(),
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        if !self.faulted.swap(true, Ordering::AcqRel) {
            self.fault_notify.notify_one();
        }
    }

    /// Whether the session was torn down.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    /// Hand one work item to the decode worker. Returns the item back when no worker exists.
    pub(crate) fn send_decode(&self, item: DecodeWorkItem) -> Result<(), DecodeWorkItem> {
        match &self.decode_tx {
            Some(tx) => tx.send(item).map_err(|err| err.0),
            None => Err(item),
        }
    }

    /// Count a rejected frame and fault the session (no silent leak).
    pub fn reject_frame(&self, reason: TbpFaultReason) -> SymbolOutcome {
        self.rx_rejected_frames.fetch_add(1, Ordering::Relaxed);
        self.fault(reason);
        SymbolOutcome::Rejected(reason)
    }

    /// Step A validation; returns the slot plan the symbol must be forwarded on.
    fn validate_symbol(
        &self,
        sym: &LosslessSessionBlockSymbol,
        payload_len: usize,
        inbound_socket: Option<u64>,
    ) -> Result<Arc<TreePlan>, TbpFaultReason> {
        if sym.block_id >= self.total_blocks {
            return Err(TbpFaultReason::BlockIdOutOfRange);
        }
        if payload_len != self.symbol_size {
            return Err(TbpFaultReason::PayloadLengthMismatch);
        }
        if !self.is_tree_valid(sym.tree_id) {
            return Err(TbpFaultReason::TreeNotAdvertised);
        }
        let plan = self
            .tree_plan(sym.tree_id)
            .ok_or(TbpFaultReason::MissingTreePlan)?;
        // Family plans are installed at generation 0, so this also enforces generation == 0.
        if plan.generation != sym.generation {
            return Err(TbpFaultReason::GenerationMismatch);
        }
        // the descriptor barrier holds per socket: symbols must follow their descriptor's path
        if plan
            .inbound_socket
            .is_some_and(|expected| inbound_socket != Some(expected))
        {
            return Err(TbpFaultReason::InboundSocketMismatch);
        }
        Ok(plan)
    }

    /// Process one TBP `BlockSymbol` frame synchronously (never awaits).
    ///
    /// `framed` is the complete pre-framed `[u32 BE len][session frame]` buffer that is forwarded
    /// verbatim to every child; `payload_range` locates the symbol payload inside it;
    /// `inbound_socket` identifies the data socket (reader) the frame arrived on.
    pub fn handle_block_symbol(
        &self,
        framed: &Bytes,
        payload_range: Range<usize>,
        sym: &LosslessSessionBlockSymbol,
        edges: &dyn ChildEdges,
        inbound_socket: Option<u64>,
    ) -> SymbolOutcome {
        if self.is_closed() {
            return SymbolOutcome::Closed;
        }
        if payload_range.start > payload_range.end || payload_range.end > framed.len() {
            return self.reject_frame(TbpFaultReason::PayloadLengthMismatch);
        }

        // Step A: validate, then enqueue for decode BEFORE the count is published.
        let payload_len = payload_range.len();
        let plan = match self.validate_symbol(sym, payload_len, inbound_socket) {
            Ok(plan) => plan,
            Err(reason) => return self.reject_frame(reason),
        };
        if self.is_receiver
            && !self.is_block_complete(sym.block_id)
            && let Some(decode_tx) = &self.decode_tx
        {
            self.queued_decode_bytes
                .fetch_add(payload_len as u64, Ordering::Relaxed);
            self.pinned_rx_bytes
                .fetch_add(framed.len() as u64, Ordering::Relaxed);
            let item = DecodeWorkItem::Symbol(RawBlockSymbol {
                block_id: sym.block_id,
                symbol_id: sym.symbol_id,
                payload: framed.slice(payload_range),
                frame_len: framed.len(),
            });
            if decode_tx.send(item).is_err() {
                self.queued_decode_bytes
                    .fetch_sub(payload_len as u64, Ordering::Relaxed);
                self.pinned_rx_bytes
                    .fetch_sub(framed.len() as u64, Ordering::Relaxed);
            }
        }

        // Step B: publish the count and wake waiters. SeqCst (stronger than the Release the
        // decode-before-count order needs) pairs with the barrier's SeqCst `barrier_pending`
        // store / count load so one side always observes the other (no store-buffering lost
        // wakeup).
        let tree_index = sym.tree_id as usize;
        let count = self.rx_tree_counts[tree_index].fetch_add(1, Ordering::SeqCst) + 1;
        self.rx_total_symbols.fetch_add(1, Ordering::Relaxed);
        if self.barrier_pending.load(Ordering::SeqCst) {
            self.barrier_wakeup.notify_one();
        }
        if count.is_multiple_of(self.report_m) {
            self.report_wakeup.notify_one();
        }

        // Step C: forward the same framed bytes to every child of the slot plan. Generated mode
        // never falls back to any routing table.
        let mut capped_children: SmallVec<NodeId, 4> = SmallVec::new();
        for &child in &plan.children {
            match edges.push_tbp_symbol(child, self.session_id, framed.clone()) {
                Ok(true) => capped_children.push(child),
                Ok(false) => {}
                Err(EdgeUnavailable) => {
                    self.forward_failures.fetch_add(1, Ordering::Relaxed);
                    self.fault(TbpFaultReason::MissingChildEdge);
                }
            }
        }
        SymbolOutcome::Forwarded { capped_children }
    }

    /// Install (or replace) a Generated-mode tree plan with a per-slot `rcu`, so concurrent
    /// installs from several parent readers never lose an update. Returns the installed plan.
    ///
    /// Re-installing the identical plan keeps the existing one; a different plan of the same
    /// generation is refused and leaves the slot untouched. A plan of any other generation
    /// replaces the slot: the source recycles a slot only once every receiver holds every
    /// symbol of the previous generation (`F-hat_k = 0`), so no older descriptor or
    /// symbol can still be in flight. Generations are deliberately not ordered: a node off the
    /// newer trees may skip any number of them.
    pub fn install_tree_plan(
        &self,
        tree_id: u16,
        plan: TreePlan,
    ) -> Result<Arc<TreePlan>, TreePlanError> {
        if self.tree_mode != TbpTreeMode::Generated {
            return Err(TreePlanError::FamilyModeIsStatic);
        }
        if plan.generation == 0 {
            return Err(TreePlanError::ZeroGeneration);
        }
        if !self.is_tree_valid(tree_id) {
            return Err(TreePlanError::TreeNotAdvertised { tree_id });
        }
        let slot = &self.trees[tree_id as usize];
        let plan = Arc::new(plan);
        let mut outcome = Err(TreePlanError::Closed);
        slot.rcu(|current| match current {
            Some(existing) if **existing == *plan => {
                outcome = Ok(Arc::clone(existing));
                Some(Arc::clone(existing))
            }
            Some(existing) if existing.generation == plan.generation => {
                outcome = Err(TreePlanError::GenerationConflict {
                    generation: plan.generation,
                });
                Some(Arc::clone(existing))
            }
            _ => {
                outcome = Ok(Arc::clone(&plan));
                Some(Arc::clone(&plan))
            }
        });
        outcome
    }

    /// Shape checks of a `TreeDescriptor` for the local node: an out-arborescence rooted at the
    /// source over manifest overlay edges that spans every manifest receiver, in which the
    /// local node's parent is `from` (the neighbor whose data socket carried the descriptor).
    fn validate_descriptor(
        &self,
        edges: &[(u32, u32)],
        from: Option<NodeId>,
    ) -> Result<(), TreePlanError> {
        let root = arborescence_root(edges).ok_or(TreePlanError::NotAnArborescence)?;
        if let Some(source) = self.source_node_id
            && root as NodeId != source
        {
            return Err(TreePlanError::RootMismatch { root, source });
        }
        if !self.directed_edges.is_empty()
            && let Some(&(src, dst)) = edges.iter().find(|e| !self.directed_edges.contains(e))
        {
            return Err(TreePlanError::EdgeNotInOverlay { src, dst });
        }
        if let Some(&receiver) = self
            .receiver_ids
            .iter()
            .find(|receiver| !edges.iter().any(|(_, child)| child == *receiver))
        {
            return Err(TreePlanError::ReceiverNotSpanned { receiver });
        }
        let parent = edges
            .iter()
            .find(|(_, child)| *child as NodeId == self.local_node_id)
            .map(|(parent, _)| *parent);
        let parent_matches = match (parent, from) {
            (None, _) => false,
            (Some(parent), Some(from)) => parent as NodeId == from,
            (Some(_), None) => true,
        };
        if !parent_matches {
            return Err(TreePlanError::WrongParent {
                expected: from,
                actual: parent,
            });
        }
        Ok(())
    }

    /// Validate and install a `TreeDescriptor` that arrived on data socket `from`: the
    /// shape checks of [`Self::validate_descriptor`], then every child of the local node
    /// (`{w : (local, w) in edges}`) must have a live data edge, whose identity is recorded in
    /// the plan together with the inbound socket, then the per-slot `rcu` install. Any failure
    /// faults the session (`InvalidTreeDescriptor`) and installs nothing. Returns the installed
    /// plan; the caller relays the descriptor to exactly its children.
    pub fn install_descriptor(
        &self,
        tree_id: u16,
        generation: u16,
        edges: Vec<(u32, u32)>,
        from: Option<InboundSocket>,
        child_edges: &dyn ChildEdges,
    ) -> Result<Arc<TreePlan>, TreePlanError> {
        if self.is_closed() {
            return Err(TreePlanError::Closed);
        }
        let result = self
            .validate_descriptor(&edges, from.map(|socket| socket.node))
            .and_then(|()| {
                let mut plan = TreePlan::from_edges(self.local_node_id, generation, edges);
                plan.inbound_socket = from.map(|socket| socket.socket_id);
                for &child in &plan.children {
                    let epoch = child_edges
                        .child_edge_epoch(child)
                        .ok_or(TreePlanError::MissingChildEdge { child })?;
                    plan.child_epochs.push((child, epoch));
                }
                self.install_tree_plan(tree_id, plan)
            });
        if result.is_err() {
            self.fault(TbpFaultReason::InvalidTreeDescriptor);
        }
        result
    }

    /// Generated mode: the first child of an installed plan whose data edge was replaced or
    /// closed since the plan was installed (its queued descriptor and symbols are lost).
    pub fn stale_child_edge(&self, edges: &dyn TbpEdgeLoad) -> Option<NodeId> {
        self.trees.iter().find_map(|slot| {
            let plan = slot.load();
            plan.as_ref()?
                .child_epochs
                .iter()
                .find(|(child, epoch)| edges.edge_epoch(*child) != Some(*epoch))
                .map(|(child, _)| *child)
        })
    }
}

#[derive(Clone, Default)]
struct Tombstones {
    order: VecDeque<SessionId>,
    set: AHashSet<SessionId>,
}

/// Node-wide registry of live TBP fast paths with lock-free reads.
pub struct LosslessFastPathRegistry {
    sessions: ArcSwap<AHashMap<SessionId, Arc<SessionFastPath>>>,
    tombstones: ArcSwap<Tombstones>,
    tombstone_capacity: usize,
    tombstone_drops: AtomicU64,
}

impl Default for LosslessFastPathRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl Debug for LosslessFastPathRegistry {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LosslessFastPathRegistry")
            .field("sessions", &self.sessions.load().len())
            .field("tombstones", &self.tombstones.load().order.len())
            .field(
                "tombstone_drops",
                &self.tombstone_drops.load(Ordering::Relaxed),
            )
            .finish()
    }
}

impl LosslessFastPathRegistry {
    /// Empty registry remembering [`DEFAULT_TOMBSTONE_CAPACITY`] ended sessions.
    pub fn new() -> Self {
        Self::with_tombstone_capacity(DEFAULT_TOMBSTONE_CAPACITY)
    }

    /// Empty registry remembering up to `capacity` ended sessions.
    pub fn with_tombstone_capacity(capacity: usize) -> Self {
        Self {
            sessions: ArcSwap::from_pointee(AHashMap::new()),
            tombstones: ArcSwap::from_pointee(Tombstones::default()),
            tombstone_capacity: capacity.max(1),
            tombstone_drops: AtomicU64::new(0),
        }
    }

    /// Lock-free lookup.
    pub fn get(&self, session_id: SessionId) -> Option<Arc<SessionFastPath>> {
        self.sessions.load().get(&session_id).cloned()
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.sessions.load().is_empty()
    }

    /// Register `session_id` unless already present. `build` runs at most once; the returned
    /// flag is true only when this call inserted the fast path.
    pub fn register_once(
        &self,
        session_id: SessionId,
        build: impl FnOnce() -> SessionFastPath,
    ) -> (Arc<SessionFastPath>, bool) {
        if let Some(existing) = self.get(session_id) {
            return (existing, false);
        }
        let candidate = Arc::new(build());
        let mut outcome = None;
        self.sessions.rcu(|map| {
            if let Some(existing) = map.get(&session_id) {
                outcome = Some((Arc::clone(existing), false));
                return Arc::clone(map);
            }
            let mut next = AHashMap::clone(map);
            next.insert(session_id, Arc::clone(&candidate));
            outcome = Some((Arc::clone(&candidate), true));
            Arc::new(next)
        });
        let outcome = outcome.expect("rcu closure runs at least once");
        if outcome.1 {
            self.tombstones.rcu(|tombstones| {
                if !tombstones.set.contains(&session_id) {
                    return Arc::clone(tombstones);
                }
                let mut next = Tombstones::clone(tombstones);
                next.set.remove(&session_id);
                next.order.retain(|sid| *sid != session_id);
                Arc::new(next)
            });
        }
        outcome
    }

    /// Remember `session_id` as a tombstone, then remove it and mark its fast path closed.
    ///
    /// The tombstone goes in first so a frame racing the removal is dropped as late instead of
    /// being logged as a frame of an unknown session.
    pub fn unregister(&self, session_id: SessionId) -> Option<Arc<SessionFastPath>> {
        self.add_tombstone(session_id);
        let mut removed = None;
        self.sessions.rcu(|map| {
            removed = map.get(&session_id).cloned();
            if removed.is_none() {
                return Arc::clone(map);
            }
            let mut next = AHashMap::clone(map);
            next.remove(&session_id);
            Arc::new(next)
        });
        if let Some(fast_path) = &removed {
            fast_path.close();
        }
        removed
    }

    /// Remember `session_id` as ended without registering it (e.g. an `Abort` that arrived
    /// before any local session task existed): its late frames are dropped and relays never
    /// spawn for it.
    pub fn tombstone(&self, session_id: SessionId) {
        self.add_tombstone(session_id);
    }

    fn add_tombstone(&self, session_id: SessionId) {
        let capacity = self.tombstone_capacity;
        self.tombstones.rcu(|tombstones| {
            if tombstones.set.contains(&session_id) {
                return Arc::clone(tombstones);
            }
            let mut next = Tombstones::clone(tombstones);
            next.order.push_back(session_id);
            next.set.insert(session_id);
            while next.order.len() > capacity {
                if let Some(evicted) = next.order.pop_front() {
                    next.set.remove(&evicted);
                }
            }
            Arc::new(next)
        });
    }

    /// Whether `session_id` ended recently.
    pub fn is_tombstoned(&self, session_id: SessionId) -> bool {
        self.tombstones.load().set.contains(&session_id)
    }

    /// Count and report a late frame for a recently ended session.
    pub fn drop_if_tombstoned(&self, session_id: SessionId) -> bool {
        if !self.is_tombstoned(session_id) {
            return false;
        }
        self.tombstone_drops.fetch_add(1, Ordering::Relaxed);
        true
    }

    /// Late frames dropped because their session was tombstoned.
    #[cfg(test)]
    pub fn tombstone_drops(&self) -> u64 {
        self.tombstone_drops.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests;
