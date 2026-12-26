//! The TBP source session task, Family and Generated.
//!
//! 1. Startup quorum: the manifest is unicast to every overlay node, every 250 ms, until
//!    every overlay node sent a first `TbpReport` (a receiver's, with `receiver: true`,
//!    acknowledges the manifest) and every edge the session can use is live; when
//!    `ready_grace` expires first the session is aborted (no partial quorum).
//! 2. Event loop: control frames, `below_cap` wakeups of capped source edges and a 5 ms safety
//!    tick wake the loop; every iteration first drains every pending control frame (so the
//!    controller never ticks on stale reports), checks that no first-hop edge was replaced or
//!    closed since the quorum (Abort otherwise), refreshes the source's edge
//!    queues, runs the controller once and carries out its actions. Nothing spins: with every
//!    window closed the loop sleeps until a report, a `below_cap` or the safety tick.
//! 3. Finalization: once every receiver's report says `object_complete`, the
//!    session ends with `SessionEnd`. Otherwise, after the sweep and with no forced repair
//!    symbols pending, `SourceDone { round, per_tree_sent }` opens a round when everything
//!    assigned was delivered or the stall watchdog fires. Deficits in `Need` become forced
//!    repair symbols and a new round; all `Complete` ends the session with `SessionEnd`.
//!
//! TBP-Generated descriptor barrier: the controller emits `Descriptor` for a
//! `(tree, generation)` immediately before that tree's first `Assign` of the generation, in the
//! same action list. [`TbpSender::announce_tree`] checks every tree edge against the live overlay,
//! then pushes one framed `TreeDescriptor` onto the barrier queue of every first-hop edge before
//! the `Assign` is turned into a symbol; a failed push aborts the session before any symbol of
//! that generation leaves, and [`TbpSender::emit_symbol`] refuses a symbol whose
//! `(tree, generation)` was not announced. The edge writer drains its barrier queue first at
//! every frame boundary, so each descriptor precedes the generation's symbols on the wire.

use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use ahash::{AHashMap, AHashSet};
use bytes::{BufMut, Bytes, BytesMut};
use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant};
use tracing::{debug, info, warn};

use nextmini_messages::lossless_session::{
    self, BLOCK_SYMBOL_FIXED_BODY_LEN, LosslessSessionControl, LosslessSessionHeader,
    LosslessSessionManifest, LosslessSessionMode, NeedReport, block_symbol_packet_len,
    encode_block_symbol_with_generation,
};

use crate::node::NodeId;
use crate::node::packet::LOSSLESS_TRANSPORT_OVERHEAD;
use crate::node::session::api::{InboundFrame, SessionId, SessionOutcome};
use crate::node::session::control::{self, FrameRoute, build_control_packet};
use crate::node::session::fast_path::{EdgeUnavailable, TbpNodeServices};
use crate::node::session::fec::{BlockParams, Encoder, block_seed};
use crate::node::session::plan::{BlockPlan, SymbolGeometry};
use crate::node::session::runtime::TransportRoute;

use super::super::{BlockSource, SenderShared};
use super::controller::{Action, TbpController, TbpReportIn};
use super::{TbpSenderSetup, TbpSenderStats, TbpSessionPlan};

/// Manifest retransmission period during the startup quorum.
pub(super) const MANIFEST_RETRY_INTERVAL: Duration = Duration::from_millis(250);
/// Longest sleep of the event loop (refreshes the source's edge queues).
pub(super) const SAFETY_TICK: Duration = Duration::from_millis(5);
/// Lower bound of the stall watchdog `max(4 * max_rtt, 2 s)`.
pub(super) const WATCHDOG_FLOOR: Duration = Duration::from_secs(2);
/// Lower bound of the `SourceDone` resend period `max(4 * max_rtt, 250 ms)`.
pub(super) const SOURCE_DONE_RESEND_FLOOR: Duration = Duration::from_millis(250);
/// `SessionEnd` copies. Control travels over reliable TCP and a send either succeeds or fails
/// for every copy at once, so one copy loses nothing; a decoded receiver that still misses it
/// completes on its own after its idle GC timeout.
pub(super) const SESSION_END_COPIES: u32 = 1;
/// Period of the debug controller snapshot.
const SNAPSHOT_INTERVAL: Duration = Duration::from_secs(1);
/// Blocks whose RaptorQ encoder is kept for repair symbols.
const ENCODER_CACHE_BLOCKS: usize = 256;
/// Cap on any timer derived from RTT estimates.
const MAX_TIMER: Duration = Duration::from_secs(3600);

/// Why a TBP sender aborted. The code is sent as `Abort.reason` (receiver fault codes are
/// below 0x100).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TbpSenderFault {
    StartupQuorumTimeout {
        missing: Vec<NodeId>,
    },
    ControlChannelClosed,
    PeerAbort {
        node: NodeId,
        reason: u32,
    },
    PeerSilent {
        node: NodeId,
    },
    EdgeUnavailable {
        dst: NodeId,
    },
    TransferStalled,
    RoundTimeout {
        round: u32,
        missing: Vec<NodeId>,
    },
    Controller(String),
    Payload {
        block: u64,
        esi: u32,
    },
    /// A first-hop data edge used by a tree was replaced (reconnect) or closed after the quorum;
    /// symbols queued on it are lost.
    EdgeReset {
        dst: NodeId,
    },
    /// TBP-Generated: a tree about to be announced uses a directed overlay edge without a live
    /// data edge.
    TreeEdgeUnavailable {
        src: NodeId,
        dst: NodeId,
    },
    /// The local application aborted the session.
    Cancelled,
    /// A peer's `TbpReport` disagrees with its role in the manifest (a designated receiver
    /// reporting as a relay, or a relay reporting as a receiver).
    RoleMismatch {
        node: NodeId,
        reported_receiver: bool,
    },
}

impl TbpSenderFault {
    pub(crate) fn code(&self) -> u32 {
        0x100
            + match self {
                Self::StartupQuorumTimeout { .. } => 1,
                Self::ControlChannelClosed => 2,
                Self::PeerAbort { .. } => 3,
                Self::PeerSilent { .. } => 4,
                Self::EdgeUnavailable { .. } => 5,
                Self::TransferStalled => 6,
                Self::RoundTimeout { .. } => 7,
                Self::Controller(_) => 8,
                Self::Payload { .. } => 9,
                Self::EdgeReset { .. } => 10,
                Self::TreeEdgeUnavailable { .. } => 11,
                Self::Cancelled => 12,
                Self::RoleMismatch { .. } => 13,
            }
    }
}

impl Display for TbpSenderFault {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StartupQuorumTimeout { missing } => {
                write!(f, "startup quorum timed out; missing nodes {missing:?}")
            }
            Self::ControlChannelClosed => write!(f, "control inbox closed"),
            Self::Cancelled => write!(f, "cancelled by the local application"),
            Self::PeerAbort { node, reason } => {
                write!(f, "node {node} aborted the session (reason {reason})")
            }
            Self::PeerSilent { node } => write!(f, "node {node} stopped reporting"),
            Self::EdgeUnavailable { dst } => write!(f, "data edge to node {dst} is unavailable"),
            Self::TransferStalled => write!(f, "no delivery progress on any tree"),
            Self::RoundTimeout { round, missing } => {
                write!(f, "round {round} got no Need from nodes {missing:?}")
            }
            Self::Controller(reason) => write!(f, "controller error: {reason}"),
            Self::Payload { block, esi } => {
                write!(f, "could not build symbol {esi} of block {block}")
            }
            Self::EdgeReset { dst } => {
                write!(
                    f,
                    "first-hop data edge to node {dst} was replaced or closed"
                )
            }
            Self::TreeEdgeUnavailable { src, dst } => {
                write!(f, "overlay edge ({src}, {dst}) has no live data edge")
            }
            Self::RoleMismatch {
                node,
                reported_receiver,
            } => write!(
                f,
                "node {node} reported receiver={reported_receiver}, contradicting the manifest"
            ),
        }
    }
}

#[derive(Clone, Debug)]
struct PeerState {
    node: NodeId,
    /// Designated receiver in the manifest.
    receiver: bool,
    /// A legacy `Ready` arrived (from older receivers; kept for wire tolerance).
    ready: bool,
    reported: bool,
    /// A `TbpReport { receiver: true }` arrived: the receiver installed its fast path, which is
    /// what `Ready` used to acknowledge (the first report is sent right after registration).
    reported_as_receiver: bool,
    last_report_at: Option<Instant>,
}

impl PeerState {
    fn acknowledged(&self) -> bool {
        self.reported && (!self.receiver || self.reported_as_receiver || self.ready)
    }
}

/// Why a `SourceDone` round was opened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Trigger {
    AllDelivered,
    StallWatchdog,
}

impl Trigger {
    fn as_str(self) -> &'static str {
        match self {
            Self::AllDelivered => "all_delivered",
            Self::StallWatchdog => "stall_watchdog",
        }
    }
}

/// An open `SourceDone` round.
struct Round {
    opened_at: Instant,
    resend_at: Instant,
    per_tree_sent: Vec<(u16, u64)>,
    /// Latest answer per receiver: true when `Complete`.
    answers: BTreeMap<NodeId, bool>,
    /// Largest deficit already turned into forced extras this round, per block.
    requested: AHashMap<u64, u16>,
}

enum Phase {
    /// Sending; the current round's `SourceDone` is not sent yet.
    Running,
    /// `SourceDone` sent; waiting for every receiver's `Need`.
    AwaitingNeeds(Round),
}

enum Wake {
    Frame(Option<InboundFrame>),
    BelowCap(Option<(NodeId, bool)>),
    Tick,
}

/// Resolves to the edge's head and whether it was a late-binding (low-water) wait.
type BelowCapWait = Pin<Box<dyn Future<Output = (NodeId, bool)> + Send>>;

/// RaptorQ encoders of recently repaired blocks, least recently used evicted first.
struct EncoderCache {
    capacity: usize,
    clock: u64,
    entries: AHashMap<u64, (u64, Encoder)>,
}

impl EncoderCache {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            clock: 0,
            entries: AHashMap::new(),
        }
    }

    fn get_or_build(
        &mut self,
        block: u64,
        build: impl FnOnce() -> Option<Encoder>,
    ) -> Option<&Encoder> {
        self.clock += 1;
        let clock = self.clock;
        if !self.entries.contains_key(&block) {
            let encoder = build()?;
            if self.entries.len() >= self.capacity
                && let Some(oldest) = self
                    .entries
                    .iter()
                    .min_by_key(|(_, (used, _))| *used)
                    .map(|(block, _)| *block)
            {
                self.entries.remove(&oldest);
            }
            self.entries.insert(block, (clock, encoder));
        }
        let entry = self.entries.get_mut(&block)?;
        entry.0 = clock;
        Some(&entry.1)
    }
}

fn duration_from_secs(secs: f64) -> Duration {
    Duration::try_from_secs_f64(secs)
        .unwrap_or(Duration::ZERO)
        .min(MAX_TIMER)
}

/// TBP sender state (Family and Generated).
/// Wall time of the controller ticks that called the tree generator: each such tick runs up to
/// `m_gen` oracle calls (exact Dreyfus-Wagner up to 12 receivers, the polished heuristic above).
#[derive(Debug, Default)]
struct GenTickTiming {
    count: u64,
    total: Duration,
    max: Duration,
}

impl GenTickTiming {
    fn record(&mut self, elapsed: Duration) {
        self.count += 1;
        self.total += elapsed;
        self.max = self.max.max(elapsed);
    }

    fn mean_us(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.total.as_secs_f64() * 1e6 / self.count as f64
        }
    }
}

pub(crate) struct TbpSender {
    session_id: SessionId,
    plan: TbpSessionPlan,
    services: TbpNodeServices,
    stats: Arc<TbpSenderStats>,
    ctl: TbpController,
    epoch: Instant,
    peer_report_timeout: Duration,
    /// A peer silent this long (no `TbpReport`) aborts the session.
    peer_stall_timeout: Duration,
    /// Identity of every first-hop data edge recorded at the quorum.
    first_hop_epochs: Vec<(NodeId, u64)>,
    geometry: SymbolGeometry,
    k: u32,
    total_blocks: u64,
    frame_bytes: usize,
    edge_index: AHashMap<(NodeId, NodeId), usize>,
    tree_slot: AHashMap<u16, usize>,
    /// Wire tree id of every slot the controller may use (Generated: `0..n_max`).
    tree_ids: Vec<u16>,
    /// `(edge index, head node)` of every directed edge leaving the source.
    source_out_edges: Vec<(usize, NodeId)>,
    /// Heads of the first-hop edges of every tree slot (Generated: set when announced).
    first_hop_nodes: Vec<Vec<NodeId>>,
    /// Generation whose descriptor reached every first-hop edge of the slot (Family: 0).
    announced: Vec<Option<u16>>,
    /// Out-edge indices of every node, by controller node index.
    out_edges_of: Vec<Vec<usize>>,
    /// Liveness of every non-source directed edge as listed by its tail's newest report (the
    /// reporter lists every permitted out-edge with a live data edge, zeros included).
    edge_live: Vec<bool>,
    /// Newest report seq applied to `edge_live`, by node index.
    edge_live_seq: Vec<u64>,
    /// Per tree slot: `[u32 BE len][IPv4/TCP + lossless option][lossless header]` of a symbol
    /// frame; the symbol body follows.
    templates: Vec<Bytes>,
    /// Indexed by controller node index; `None` for the source.
    peers: Vec<Option<PeerState>>,
    capped: AHashSet<NodeId>,
    /// Wall time of the controller ticks that ran the tree generator (Generated).
    gen_ticks: GenTickTiming,
    /// Wall time of the controller ticks once every original is assigned (the end game),
    /// and of the tick that assigned the last original.
    eg_ticks: GenTickTiming,
    sweep_tick: Duration,
    below_cap: FuturesUnordered<BelowCapWait>,
    /// Source edges with a pending late-binding wait (`below_level_notified`).
    low_wait: AHashSet<NodeId>,
    source_cache: Option<(u64, Vec<Bytes>)>,
    encoders: EncoderCache,
    fault: Option<TbpSenderFault>,
    last_dhat: Vec<u64>,
    progress_at: Instant,
    sweep_logged: bool,
    phase: Phase,
    round: u32,
    transfer_started: Option<Instant>,
}

impl TbpSender {
    pub(crate) fn new(
        manifest: &LosslessSessionManifest,
        plan: BlockPlan,
        setup: TbpSenderSetup,
        session_id: SessionId,
        peer_report_timeout: Duration,
    ) -> Result<Self, &'static str> {
        let LosslessSessionMode::Fec(fec) = &manifest.mode else {
            return Err("TBP sender requires a FEC manifest");
        };
        let geometry = plan
            .symbol_geometry(fec.symbols_per_block)
            .map_err(|_| "invalid symbol geometry for the TBP sender")?;
        // the controller was built for this manifest's geometry at preflight
        let TbpSenderSetup {
            services,
            plan: session_plan,
            controller: ctl,
            peer_stall_timeout,
            stats,
        } = setup;
        let symbol_size = geometry.symbol_size();
        let frame_bytes = 4 + block_symbol_packet_len(symbol_size, LOSSLESS_TRANSPORT_OVERHEAD)
            .unwrap_or(symbol_size);
        let edge_index = session_plan
            .edges
            .iter()
            .enumerate()
            .map(|(e, &edge)| (edge, e))
            .collect();
        // every slot the controller may use: the family trees, or the n_max generated slots
        let tree_ids = session_plan.tree_ids();
        debug_assert!(if session_plan.is_generated() {
            tree_ids.len() >= ctl.slot_capacity()
        } else {
            tree_ids.len() == ctl.tree_count()
        });
        let tree_slot = tree_ids
            .iter()
            .enumerate()
            .map(|(k, &tree_id)| (tree_id, k))
            .collect();
        let source = session_plan.source;
        let source_out_edges = session_plan
            .edges
            .iter()
            .enumerate()
            .filter(|(_, (u, _))| *u == source)
            .map(|(e, &(_, v))| (e, v))
            .collect();
        let mut first_hop_nodes: Vec<Vec<NodeId>> = vec![Vec::new(); tree_ids.len()];
        let mut announced: Vec<Option<u16>> = vec![None; tree_ids.len()];
        for k in 0..ctl.tree_count() {
            first_hop_nodes[k] = ctl
                .first_hop(k)
                .iter()
                .map(|&e| session_plan.edges[e].1)
                .collect();
            // family plans travel in the manifest: every node holds them before data flows
            announced[k] = Some(ctl.generation(k));
        }
        let mut out_edges_of: Vec<Vec<usize>> = vec![Vec::new(); session_plan.overlay.len()];
        for (e, &(u, _)) in session_plan.edges.iter().enumerate() {
            if let Some(index) = session_plan.node_index(u) {
                out_edges_of[index].push(e);
            }
        }
        let peers = session_plan
            .overlay
            .iter()
            .map(|&node| {
                (node != source).then(|| PeerState {
                    node,
                    receiver: session_plan.receivers.binary_search(&node).is_ok(),
                    ready: false,
                    reported: false,
                    reported_as_receiver: false,
                    last_report_at: None,
                })
            })
            .collect();
        let now = Instant::now();
        Ok(Self {
            session_id,
            edge_live: vec![false; session_plan.edges.len()],
            edge_live_seq: vec![0; session_plan.overlay.len()],
            out_edges_of,
            announced,
            last_dhat: vec![0; tree_ids.len()],
            plan: session_plan,
            services,
            stats,
            ctl,
            epoch: now,
            peer_report_timeout,
            peer_stall_timeout,
            first_hop_epochs: Vec::new(),
            geometry,
            k: fec.symbols_per_block,
            total_blocks: plan.total_blocks(),
            frame_bytes,
            edge_index,
            tree_slot,
            tree_ids,
            source_out_edges,
            first_hop_nodes,
            templates: Vec::new(),
            peers,
            capped: AHashSet::new(),
            gen_ticks: GenTickTiming::default(),
            eg_ticks: GenTickTiming::default(),
            sweep_tick: Duration::ZERO,
            below_cap: FuturesUnordered::new(),
            low_wait: AHashSet::new(),
            source_cache: None,
            encoders: EncoderCache::new(ENCODER_CACHE_BLOCKS),
            fault: None,
            progress_at: now,
            sweep_logged: false,
            phase: Phase::Running,
            round: 0,
            transfer_started: None,
        })
    }

    /// Run the session: startup quorum, transfer, finalization.
    pub(crate) async fn run(
        &mut self,
        shared: &SenderShared,
        ctrl_rx: &mut mpsc::Receiver<InboundFrame>,
    ) -> SessionOutcome {
        if shared.pacer.is_some() {
            warn!(
                session_id = self.session_id,
                "Lossless TBP sender ignores data_bucket pacing; tree windows set the rate"
            );
        }
        self.templates = self.build_templates(shared.route);
        info!(
            session_id = self.session_id,
            source = self.plan.source,
            tree_mode = ?self.plan.tree_mode,
            overlay = ?self.plan.overlay,
            receivers = ?self.plan.receivers,
            tree_ids = ?self.tree_ids,
            directed_edges = self.plan.edges.len(),
            total_blocks = self.total_blocks,
            symbols_per_block = self.k,
            symbol_size = self.geometry.symbol_size(),
            v = self.ctl.params().v,
            "Lossless TBP sender started"
        );
        let outcome = match self.run_inner(shared, ctrl_rx).await {
            Ok(()) => SessionOutcome::Completed,
            // an abort through the runtime also drops the control inbox
            Err(TbpSenderFault::ControlChannelClosed) if shared.cancel.is_cancelled() => {
                self.abort(&TbpSenderFault::Cancelled)
            }
            Err(fault) => self.abort(&fault),
        };
        self.log_summary(&outcome);
        // Late reports from peers that have not processed SessionEnd/Abort yet are dropped
        // silently by the runtime.
        self.services.registry.unregister(self.session_id);
        outcome
    }

    async fn run_inner(
        &mut self,
        shared: &SenderShared,
        ctrl_rx: &mut mpsc::Receiver<InboundFrame>,
    ) -> Result<(), TbpSenderFault> {
        self.startup_quorum(shared, ctrl_rx).await?;
        // generated trees may start on any source out-edge (all live: part of the quorum)
        let first_hops: Vec<NodeId> = if self.plan.is_generated() {
            self.source_out_edges.iter().map(|&(_, dst)| dst).collect()
        } else {
            self.first_hop_nodes.iter().flatten().copied().collect()
        };
        let mut first_hop_epochs: Vec<(NodeId, u64)> = Vec::new();
        for dst in first_hops {
            if first_hop_epochs.iter().any(|(node, _)| *node == dst) {
                continue;
            }
            match self.services.source_edges.edge_epoch(dst) {
                Some(epoch) => first_hop_epochs.push((dst, epoch)),
                None => return Err(TbpSenderFault::EdgeUnavailable { dst }),
            }
        }
        self.first_hop_epochs = first_hop_epochs;
        self.transfer(shared, ctrl_rx).await?;
        self.send_session_end();
        Ok(())
    }

    fn now_ns(&self, now: Instant) -> u64 {
        u64::try_from(now.saturating_duration_since(self.epoch).as_nanos()).unwrap_or(u64::MAX)
    }

    fn watchdog(&self) -> Duration {
        duration_from_secs(4.0 * self.ctl.max_rtt_s()).max(WATCHDOG_FLOOR)
    }

    fn resend_interval(&self) -> Duration {
        duration_from_secs(4.0 * self.ctl.max_rtt_s()).max(SOURCE_DONE_RESEND_FLOOR)
    }

    fn elapsed_ms(&self, now: Instant) -> u64 {
        self.transfer_started.map_or(0, |start| {
            now.saturating_duration_since(start).as_millis() as u64
        })
    }

    // ----- control plane -----

    fn send(&self, dst: NodeId, control: &LosslessSessionControl) -> bool {
        match self
            .services
            .control
            .send_control(self.session_id, dst, control)
        {
            Ok(()) => true,
            Err(err) => {
                let previous = self
                    .stats
                    .control_send_errors
                    .fetch_add(1, Ordering::Relaxed);
                if previous == 0 {
                    warn!(session_id = self.session_id, dst, error = %err, "Lossless TBP sender failed to send a control frame");
                } else {
                    debug!(session_id = self.session_id, dst, error = %err, "Lossless TBP sender failed to send a control frame");
                }
                false
            }
        }
    }

    /// Nodes holding up the startup quorum: peers that have not acknowledged the manifest and
    /// every node (the source included) with a needed overlay edge that is not live yet. Data
    /// sockets may come up after a node's first report (Control is dialed before Default, and
    /// the TBP gate does not wait for group routes), so the quorum checks both directions of
    /// every needed edge in-band: the tail's own report lists its live out-edges.
    fn quorum_missing(&self) -> Vec<NodeId> {
        let mut missing: Vec<NodeId> = self
            .peers
            .iter()
            .flatten()
            .filter(|peer| !peer.acknowledged())
            .map(|peer| peer.node)
            .collect();
        for (src, _) in self.overlay_edges_down() {
            if !missing.contains(&src) {
                missing.push(src);
            }
        }
        missing
    }

    /// Startup quorum: every overlay node sent a first report (a receiver's, with `receiver: true`,
    /// acknowledges the manifest), and every overlay edge the session can use (Generated: any
    /// edge of a source-rooted tree; Family: every family tree edge) is live.
    async fn startup_quorum(
        &mut self,
        shared: &SenderShared,
        ctrl_rx: &mut mpsc::Receiver<InboundFrame>,
    ) -> Result<(), TbpSenderFault> {
        let started = Instant::now();
        let deadline = started + shared.ready_grace;
        let manifest = LosslessSessionControl::Manifest {
            manifest: shared.manifest.clone(),
        };
        let mut next_manifest_at = started;
        loop {
            if let Some(fault) = self.fault.take() {
                return Err(fault);
            }
            let missing = self.quorum_missing();
            if missing.is_empty() {
                info!(
                    session_id = self.session_id,
                    peers = self.peers.iter().flatten().count(),
                    quorum_ms = started.elapsed().as_millis() as u64,
                    manifests_sent = self.stats.manifests_sent.load(Ordering::Relaxed),
                    "Lossless TBP sender reached the startup quorum"
                );
                return Ok(());
            }
            let now = Instant::now();
            if now >= next_manifest_at {
                for &node in missing.iter().filter(|&&node| node != self.plan.source) {
                    if self.send(node, &manifest) {
                        self.stats.manifests_sent.fetch_add(1, Ordering::Relaxed);
                    }
                }
                debug!(
                    session_id = self.session_id,
                    ?missing,
                    "Lossless TBP sender sent the manifest"
                );
                next_manifest_at = now + MANIFEST_RETRY_INTERVAL;
            }
            if now >= deadline {
                return Err(TbpSenderFault::StartupQuorumTimeout { missing });
            }
            tokio::select! {
                biased;
                () = shared.cancel.cancelled() => return Err(TbpSenderFault::Cancelled),
                frame = ctrl_rx.recv() => {
                    let Some(frame) = frame else {
                        return Err(TbpSenderFault::ControlChannelClosed);
                    };
                    self.handle_control(frame, Instant::now());
                    while let Ok(frame) = ctrl_rx.try_recv() {
                        self.handle_control(frame, Instant::now());
                    }
                }
                _ = tokio::time::sleep_until(next_manifest_at.min(deadline)) => {}
            }
        }
    }

    fn handle_control(&mut self, frame: InboundFrame, now: Instant) {
        let Some((_, control)) = lossless_session::decode_control(&frame.bytes) else {
            return;
        };
        let Some(peer) = frame.peer_id else {
            debug!(
                session_id = self.session_id,
                "Lossless TBP sender dropped a control frame without peer identity"
            );
            return;
        };
        let Some(index) = self
            .plan
            .node_index(peer)
            .filter(|index| self.peers[*index].is_some())
        else {
            debug!(
                session_id = self.session_id,
                peer, "Lossless TBP sender dropped a control frame from outside the overlay"
            );
            return;
        };
        match control {
            LosslessSessionControl::TbpReport {
                report_seq,
                node_mono_ns,
                receiver,
                object_complete,
                edges,
                trees,
                in_edges,
            } => {
                self.stats.reports_received.fetch_add(1, Ordering::Relaxed);
                if let Some(state) = self.peers[index].as_mut() {
                    if receiver != state.receiver {
                        warn!(
                            session_id = self.session_id,
                            peer,
                            reported_receiver = receiver,
                            "Lossless TBP sender got a report contradicting the peer's role"
                        );
                        if self.fault.is_none() {
                            self.fault = Some(TbpSenderFault::RoleMismatch {
                                node: peer,
                                reported_receiver: receiver,
                            });
                        }
                        return;
                    }
                    state.reported = true;
                    state.reported_as_receiver = receiver;
                    state.last_report_at = Some(now);
                }
                if report_seq > self.edge_live_seq[index] {
                    self.edge_live_seq[index] = report_seq;
                    for &e in &self.out_edges_of[index] {
                        self.edge_live[e] = false;
                    }
                    for &(dst, _) in &edges {
                        if let Some(&e) = self.edge_index.get(&(peer, dst as NodeId)) {
                            self.edge_live[e] = true;
                        }
                    }
                }
                let report = TbpReportIn {
                    node: index,
                    seq: report_seq,
                    node_mono_ns,
                    receiver,
                    complete: object_complete,
                    edges: edges
                        .iter()
                        .filter_map(|&(dst, queue)| {
                            self.edge_index
                                .get(&(peer, dst as NodeId))
                                .map(|&e| (e, queue))
                        })
                        .collect(),
                    trees: trees
                        .iter()
                        .filter_map(|&(tree_id, count)| {
                            self.tree_slot.get(&tree_id).map(|&k| (k, count))
                        })
                        .collect(),
                    in_edges: in_edges
                        .iter()
                        .filter_map(|&(src, unread)| {
                            self.edge_index
                                .get(&(src as NodeId, peer))
                                .map(|&e| (e, unread))
                        })
                        .collect(),
                };
                let now_ns = self.now_ns(now);
                if !self.ctl.on_report(now_ns, &report) {
                    self.stats.reports_ignored.fetch_add(1, Ordering::Relaxed);
                }
            }
            LosslessSessionControl::Ready => {
                if let Some(state) = self.peers[index].as_mut().filter(|state| state.receiver)
                    && !state.ready
                {
                    state.ready = true;
                    debug!(
                        session_id = self.session_id,
                        peer, "Lossless TBP sender accepted Ready"
                    );
                }
            }
            LosslessSessionControl::Need { round_id, report } => {
                self.on_need(peer, round_id, report);
            }
            LosslessSessionControl::Abort { reason } => {
                if self.fault.is_none() {
                    self.fault = Some(TbpSenderFault::PeerAbort { node: peer, reason });
                }
            }
            LosslessSessionControl::Manifest { .. }
            | LosslessSessionControl::SourceDone { .. }
            | LosslessSessionControl::TreeDescriptor { .. }
            | LosslessSessionControl::SessionEnd { .. } => {
                debug!(
                    session_id = self.session_id,
                    peer, "Lossless TBP sender ignored a control frame not meant for the source"
                );
            }
        }
    }

    fn on_need(&mut self, peer: NodeId, round_id: u32, report: NeedReport) {
        if self.plan.receivers.binary_search(&peer).is_err() {
            debug!(
                session_id = self.session_id,
                peer, "Lossless TBP sender ignored Need from a non-receiver"
            );
            return;
        }
        let Phase::AwaitingNeeds(round) = &mut self.phase else {
            debug!(
                session_id = self.session_id,
                peer, round_id, "Lossless TBP sender ignored Need outside an open round"
            );
            return;
        };
        if round_id != self.round {
            debug!(
                session_id = self.session_id,
                peer,
                round_id,
                current_round = self.round,
                "Lossless TBP sender ignored a stale or future Need"
            );
            return;
        }
        match report {
            NeedReport::Complete => {
                round.answers.insert(peer, true);
            }
            NeedReport::Fec { blocks } => {
                round.answers.insert(peer, false);
                for block in blocks {
                    if block.block_id >= self.total_blocks || block.deficit_symbols == 0 {
                        warn!(
                            session_id = self.session_id,
                            peer,
                            block_id = block.block_id,
                            "Lossless TBP sender ignored an invalid Need block"
                        );
                        continue;
                    }
                    let requested = round.requested.entry(block.block_id).or_insert(0);
                    if block.deficit_symbols > *requested {
                        let extra = u64::from(block.deficit_symbols - *requested);
                        *requested = block.deficit_symbols;
                        // `block_id < total_blocks` was checked above.
                        if let Err(err) = self.ctl.request_extras(block.block_id as usize, extra) {
                            warn!(
                                session_id = self.session_id,
                                error = err,
                                "Lossless TBP sender could not queue repair symbols"
                            );
                        }
                    }
                }
                debug!(
                    session_id = self.session_id,
                    peer,
                    round_id,
                    pending_extras = self.ctl.pending_extras(),
                    "Lossless TBP sender queued repair symbols for a Need"
                );
            }
            NeedReport::Plain { .. } => {
                warn!(
                    session_id = self.session_id,
                    peer, round_id, "Lossless TBP sender ignored a plain-mode Need"
                );
            }
        }
    }

    fn check_peer_liveness(&self, now: Instant) -> Result<(), TbpSenderFault> {
        for peer in self.peers.iter().flatten() {
            if let Some(last) = peer.last_report_at
                && now.saturating_duration_since(last) >= self.peer_stall_timeout
            {
                return Err(TbpSenderFault::PeerSilent { node: peer.node });
            }
        }
        Ok(())
    }

    // ----- data plane -----

    fn build_templates(&self, route: TransportRoute) -> Vec<Bytes> {
        let zeros = vec![0u8; self.geometry.symbol_size()];
        let prefix_len = LOSSLESS_TRANSPORT_OVERHEAD + LosslessSessionHeader::LEN;
        self.tree_ids
            .iter()
            .map(|&tree_id| {
                let frame =
                    encode_block_symbol_with_generation(self.session_id, 0, 0, tree_id, 0, &zeros);
                let packet = control::build_packet(
                    FrameRoute {
                        session_id: self.session_id,
                        tree_id: Some(tree_id),
                        src_ip: route.src_ip,
                        src_port: route.src_port,
                        dst_ip: route.dst_ip,
                        dst_port: route.dst_port,
                    },
                    &frame,
                );
                let bytes = packet.bytes();
                debug_assert_eq!(bytes.len() + 4, self.frame_bytes);
                let mut template = BytesMut::with_capacity(4 + prefix_len);
                template.put_u32(bytes.len() as u32);
                template.extend_from_slice(&bytes[..prefix_len]);
                template.freeze()
            })
            .collect()
    }

    /// One framed symbol: `[u32 BE len][IPv4/TCP + lossless option][BlockSymbol frame]`.
    fn encode_frame(
        &self,
        slot: usize,
        generation: u16,
        block: u64,
        esi: u32,
        payload: &[u8],
    ) -> Bytes {
        let template = &self.templates[slot];
        let mut out =
            BytesMut::with_capacity(template.len() + BLOCK_SYMBOL_FIXED_BODY_LEN + payload.len());
        out.extend_from_slice(template);
        out.put_u64(block);
        out.put_u32(esi);
        out.put_u16(self.tree_ids[slot]);
        out.put_u16(generation);
        out.extend_from_slice(payload);
        out.freeze()
    }

    fn source_symbol(
        &mut self,
        source: &BlockSource,
        plan: BlockPlan,
        block: u64,
        esi: u32,
    ) -> Option<Bytes> {
        if self
            .source_cache
            .as_ref()
            .is_none_or(|(cached, _)| *cached != block)
        {
            let span = plan.block_span(block)?;
            self.source_cache = Some((block, source.source_symbols(span, self.geometry)));
        }
        let (_, symbols) = self.source_cache.as_ref()?;
        symbols.get(usize::try_from(esi).ok()?).cloned()
    }

    fn repair_symbol(
        &mut self,
        source: &BlockSource,
        plan: BlockPlan,
        block: u64,
        esi: u32,
    ) -> Option<Vec<u8>> {
        let geometry = self.geometry;
        let session_id = self.session_id;
        let stats = &self.stats;
        let encoder = self.encoders.get_or_build(block, || {
            let span = plan.block_span(block)?;
            let padded = source.padded_symbol_bytes(span, geometry);
            stats.encoder_builds.fetch_add(1, Ordering::Relaxed);
            Encoder::from_block(
                BlockParams::new(
                    geometry.source_symbols(),
                    geometry.symbol_size(),
                    block_seed(session_id, block),
                ),
                padded.as_ref(),
            )
        })?;
        encoder.coded_symbol(esi)
    }

    fn note_capped(&mut self, dst: NodeId) {
        self.stats.cap_hits.fetch_add(1, Ordering::Relaxed);
        if !self.capped.insert(dst) {
            return;
        }
        match self.services.source_edges.below_cap_notified(dst) {
            Some(wait) => self.below_cap.push(Box::pin(async move {
                wait.await;
                (dst, false)
            })),
            // The edge is gone; the next push reports it.
            None => {
                self.capped.remove(&dst);
            }
        }
    }

    /// Source edge queues for the controller; a capped edge counts as full until its
    /// `below_cap` wakeup.
    fn refresh_local_queues(&mut self) {
        let cap = self.ctl.params().fifo_cap_symbols;
        for &(e, dst) in &self.source_out_edges {
            let (mut fifo, kernel) = self
                .services
                .source_edges
                .queue_parts(dst, self.frame_bytes)
                .map_or((0, 0), |(f, k)| (u64::from(f), u64::from(k)));
            if self.capped.contains(&dst) {
                fifo = fifo.max(cap);
            }
            self.ctl.set_local_queue_parts(e, fifo, kernel);
        }
    }

    /// Late binding: every source edge the controller left full waits for its user-space
    /// queue to fall below the source cap, so the loop assigns again as soon as it does.
    fn arm_low_water(&mut self) {
        if !self.ctl.late_binding() {
            return;
        }
        let level = self.ctl.params().source_cap_symbols;
        for i in 0..self.source_out_edges.len() {
            let (e, dst) = self.source_out_edges[i];
            if !self.ctl.source_full(e) || self.capped.contains(&dst) || !self.low_wait.insert(dst)
            {
                continue;
            }
            match self.services.source_edges.below_level_notified(dst, level) {
                Some(wait) => {
                    self.stats.low_water_armed.fetch_add(1, Ordering::Relaxed);
                    self.below_cap.push(Box::pin(async move {
                        wait.await;
                        (dst, true)
                    }));
                }
                // The edge is gone; the next push reports it.
                None => {
                    self.low_wait.remove(&dst);
                }
            }
        }
    }

    fn emit_symbol(
        &mut self,
        shared: &SenderShared,
        slot: usize,
        generation: u16,
        block: u64,
        esi: u32,
    ) -> Result<(), TbpSenderFault> {
        if self.announced.get(slot).copied().flatten() != Some(generation) {
            return Err(TbpSenderFault::Controller(format!(
                "symbol of tree slot {slot} generation {generation} before its descriptor"
            )));
        }
        let payload = if esi < self.k {
            self.source_symbol(&shared.source, shared.plan, block, esi)
        } else {
            self.stats.repair_symbols.fetch_add(1, Ordering::Relaxed);
            self.repair_symbol(&shared.source, shared.plan, block, esi)
                .map(Bytes::from)
        }
        .ok_or(TbpSenderFault::Payload { block, esi })?;
        let frame = self.encode_frame(slot, generation, block, esi, &payload);
        self.stats.symbols_assigned.fetch_add(1, Ordering::Relaxed);
        for i in 0..self.first_hop_nodes[slot].len() {
            let dst = self.first_hop_nodes[slot][i];
            match self
                .services
                .source_edges
                .push_tbp_symbol(dst, self.session_id, frame.clone())
            {
                Ok(at_cap) => {
                    self.stats.frames_pushed.fetch_add(1, Ordering::Relaxed);
                    if at_cap {
                        self.note_capped(dst);
                    }
                }
                Err(EdgeUnavailable) => return Err(TbpSenderFault::EdgeUnavailable { dst }),
            }
        }
        Ok(())
    }

    fn apply_actions(
        &mut self,
        shared: &SenderShared,
        actions: Vec<Action>,
        now: Instant,
    ) -> Result<(), TbpSenderFault> {
        for action in actions {
            match action {
                Action::Assign {
                    tree,
                    generation,
                    block,
                    index,
                    ..
                } => {
                    self.emit_symbol(shared, tree as usize, generation, u64::from(block), index)?
                }
                Action::Descriptor {
                    tree,
                    generation,
                    edges,
                } => self.announce_tree(shared, tree as usize, generation, &edges)?,
                Action::SessionComplete => {
                    info!(
                        session_id = self.session_id,
                        source_symbols = self.ctl.source_symbols_assigned(),
                        extras = self.ctl.extras(),
                        per_tree_sent = ?self.wire_per_tree_sent(),
                        rounds = self.stats.rounds.load(Ordering::Relaxed),
                        max_rtt_ms = self.ctl.max_rtt_s() * 1e3,
                        elapsed_ms = self.elapsed_ms(now),
                        "Lossless TBP sender saw every receiver complete"
                    );
                }
                Action::Added { tree, reactivated } => {
                    let k = tree as usize;
                    let generation = self.ctl.generation(k);
                    info!(
                        session_id = self.session_id,
                        tree_id = self.tree_ids[k],
                        generation,
                        reactivated,
                        recycled = !reactivated && generation > 1,
                        active_trees = self.ctl.active_count(),
                        edges = ?self.tree_node_edges(k),
                        elapsed_ms = self.elapsed_ms(now),
                        "Lossless TBP sender tree added"
                    );
                }
                Action::Retired { tree, replaced } => {
                    let k = tree as usize;
                    let message = if replaced {
                        "Lossless TBP sender tree replaced"
                    } else {
                        "Lossless TBP sender tree retired"
                    };
                    info!(
                        session_id = self.session_id,
                        tree_id = self.tree_ids[k],
                        generation = self.ctl.generation(k),
                        replaced,
                        sent = self.ctl.assigned(k),
                        active_trees = self.ctl.active_count(),
                        elapsed_ms = self.elapsed_ms(now),
                        "{message}"
                    );
                }
            }
        }
        Ok(())
    }

    /// `(parent, child)` node ids of the edges of slot `k`.
    fn tree_node_edges(&self, k: usize) -> Vec<(NodeId, NodeId)> {
        self.ctl
            .tree_edges(k)
            .iter()
            .map(|&e| self.plan.edges[e])
            .collect()
    }

    /// Whether directed overlay edge `e` has a live data edge: the source's own edges by their
    /// edge transport, every other edge by its tail's newest report.
    fn overlay_edge_live(&self, e: usize) -> bool {
        let (u, v) = self.plan.edges[e];
        if u == self.plan.source {
            self.services.source_edges.edge_epoch(v).is_some()
        } else {
            self.edge_live[e]
        }
    }

    /// Needed overlay edges without a live data edge. The quorum waits for them, so no symbol
    /// is pushed onto a tree the overlay cannot carry yet:
    /// - TBP-Generated: every edge a source-rooted tree can use (every edge not into the
    ///   source), so the oracle only ever picks carriable trees;
    /// - TBP-Family: every edge of a family tree, so no relay faults on its first forward
    ///   (`MissingChildEdge`) because its child's data edge is still being dialed.
    fn overlay_edges_down(&self) -> Vec<(NodeId, NodeId)> {
        let needed: Vec<usize> = if self.plan.is_generated() {
            (0..self.plan.edges.len())
                .filter(|&e| self.plan.edges[e].1 != self.plan.source)
                .collect()
        } else {
            let mut tree_edges: Vec<usize> = self
                .plan
                .trees
                .iter()
                .flat_map(|(_, edges)| edges.iter().copied())
                .collect();
            tree_edges.sort_unstable();
            tree_edges.dedup();
            tree_edges
        };
        needed
            .into_iter()
            .filter(|&e| !self.overlay_edge_live(e))
            .map(|e| self.plan.edges[e])
            .collect()
    }

    /// One framed `[u32 BE len][IPv4/TCP + lossless option][TreeDescriptor]` frame, in the same
    /// synthetic packet format as the data symbols.
    fn descriptor_frame(
        &self,
        route: TransportRoute,
        control: &LosslessSessionControl,
    ) -> Result<Bytes, TbpSenderFault> {
        control.validate().map_err(|err| {
            TbpSenderFault::Controller(format!("TreeDescriptor does not validate: {err:?}"))
        })?;
        let packet = build_control_packet(
            FrameRoute {
                session_id: self.session_id,
                tree_id: None,
                src_ip: route.src_ip,
                src_port: route.src_port,
                dst_ip: route.dst_ip,
                dst_port: route.dst_port,
            },
            control,
        );
        let bytes = packet.bytes();
        let mut framed = BytesMut::with_capacity(4 + bytes.len());
        framed.put_u32(bytes.len() as u32);
        framed.extend_from_slice(bytes);
        Ok(framed.freeze())
    }

    /// The `TreeDescriptor` barrier (Generated mode): verify every edge of slot `k`
    /// against the live overlay, then push the descriptor onto the barrier queue of every
    /// first-hop edge. Called for the controller's `Descriptor` action, which directly precedes
    /// the slot's first `Assign` of `generation`; any failure aborts the session before a symbol
    /// of that generation is pushed. Family plans travel in the manifest (no-op).
    fn announce_tree(
        &mut self,
        shared: &SenderShared,
        k: usize,
        generation: u16,
        edges: &[u32],
    ) -> Result<(), TbpSenderFault> {
        if !self.plan.is_generated() {
            return Ok(());
        }
        let mut node_edges = Vec::with_capacity(edges.len());
        for &e in edges {
            let e = e as usize;
            let &(src, dst) = self.plan.edges.get(e).ok_or_else(|| {
                TbpSenderFault::Controller(format!("tree slot {k} uses unknown edge {e}"))
            })?;
            if !self.overlay_edge_live(e) {
                return Err(TbpSenderFault::TreeEdgeUnavailable { src, dst });
            }
            node_edges.push((src, dst));
        }
        let first_hops: Vec<NodeId> = self
            .ctl
            .first_hop(k)
            .iter()
            .map(|&e| self.plan.edges[e].1)
            .collect();
        let tree_id = self.tree_ids[k];
        let control = LosslessSessionControl::TreeDescriptor {
            tree_id,
            generation,
            edges: node_edges
                .iter()
                .map(|&(u, v)| (u as u32, v as u32))
                .collect(),
        };
        let framed = self.descriptor_frame(shared.route, &control)?;
        // nothing of this generation may be pushed unless every first hop got the descriptor
        self.announced[k] = None;
        for &dst in &first_hops {
            self.services
                .source_edges
                .push_barrier(dst, framed.clone())
                .map_err(|EdgeUnavailable| TbpSenderFault::EdgeUnavailable { dst })?;
        }
        self.first_hop_nodes[k] = first_hops;
        self.announced[k] = Some(generation);
        self.stats.descriptors_sent.fetch_add(1, Ordering::Relaxed);
        self.stats
            .max_generation
            .fetch_max(u64::from(generation), Ordering::Relaxed);
        info!(
            session_id = self.session_id,
            tree_id,
            generation,
            first_hops = ?self.first_hop_nodes[k],
            edges = ?node_edges,
            "Lossless TBP sender announced a tree"
        );
        Ok(())
    }

    /// Mirrors the controller's tree-generation counters into the shared stats.
    fn publish_generation_stats(&self) {
        let counters = &self.ctl.counters;
        let stats = &self.stats;
        stats
            .trees_added
            .store(counters.trees_added, Ordering::Relaxed);
        stats
            .trees_retired
            .store(counters.retirements, Ordering::Relaxed);
        stats
            .trees_replaced
            .store(counters.replacements, Ordering::Relaxed);
        stats
            .slots_recycled
            .store(counters.recycles, Ordering::Relaxed);
    }

    fn wire_per_tree_sent(&self) -> Vec<(u16, u64)> {
        self.ctl
            .per_tree_sent()
            .into_iter()
            .map(|(k, sent)| (self.tree_ids[k], sent))
            .collect()
    }

    fn track_progress(&mut self, now: Instant) {
        let mut moved = false;
        let slots = self.ctl.tree_count();
        for (k, last) in self.last_dhat.iter_mut().enumerate().take(slots) {
            let dhat = self.ctl.dhat(k);
            if dhat != *last {
                *last = dhat;
                moved = true;
            }
        }
        if moved {
            self.progress_at = now;
        }
        if !self.sweep_logged && self.ctl.sweep().is_some() {
            self.sweep_logged = true;
            self.progress_at = now;
            let summary = self.ctl.summary();
            info!(
                session_id = self.session_id,
                source_symbols = summary.source_assigned,
                in_flight_at_sweep = summary.sweep_in_flight,
                extra_limit = summary.extra_limit,
                extras = summary.extras,
                v_eff_at_sweep = ?summary.v_eff_at_sweep,
                per_tree_sent = ?self.wire_per_tree_sent(),
                max_rtt_ms = self.ctl.max_rtt_s() * 1e3,
                elapsed_ms = self.elapsed_ms(now),
                "Lossless TBP sender finished the source sweep"
            );
        }
    }

    // ----- finalization -----

    /// Why to open a `SourceDone` round now (`finalize` ends a complete session first).
    fn round_trigger(&self, now: Instant) -> Option<Trigger> {
        if self.ctl.sweep().is_none() || self.ctl.pending_extras() > 0 {
            return None;
        }
        if self.ctl.all_delivered() {
            return Some(Trigger::AllDelivered);
        }
        (now.saturating_duration_since(self.progress_at) >= self.watchdog())
            .then_some(Trigger::StallWatchdog)
    }

    fn open_round(&mut self, now: Instant, trigger: Trigger) {
        let per_tree_sent = self.wire_per_tree_sent();
        let control = LosslessSessionControl::SourceDone {
            round_id: self.round,
            per_tree_sent: per_tree_sent.clone(),
        };
        for &receiver in &self.plan.receivers {
            self.send(receiver, &control);
        }
        self.stats.source_done_sent.fetch_add(1, Ordering::Relaxed);
        self.stats.rounds.fetch_add(1, Ordering::Relaxed);
        info!(
            session_id = self.session_id,
            round_id = self.round,
            trigger = trigger.as_str(),
            source_symbols = self.ctl.source_symbols_assigned(),
            extras = self.ctl.extras(),
            per_tree_sent = ?per_tree_sent,
            max_rtt_ms = self.ctl.max_rtt_s() * 1e3,
            elapsed_ms = self.elapsed_ms(now),
            "Lossless TBP sender sent SourceDone"
        );
        self.phase = Phase::AwaitingNeeds(Round {
            opened_at: now,
            resend_at: now + self.resend_interval(),
            per_tree_sent,
            answers: BTreeMap::new(),
            requested: AHashMap::new(),
        });
    }

    /// Advance the finalization state machine. Returns true when the session is complete:
    /// every receiver reported `object_complete` in its cumulative `TbpReport` (in either
    /// phase, so no `SourceDone` round is opened, or an open one is not waited for), or every
    /// receiver answered the current round with `Complete`.
    fn finalize(&mut self, now: Instant) -> Result<bool, TbpSenderFault> {
        // `object_complete` uses the same predicate as `Need(Complete)` (every block decoded
        // and durably written to the sinks), so the reports alone end the session
        if let Some(at) = self.ctl.session_complete() {
            debug!(
                session_id = self.session_id,
                round_open = matches!(self.phase, Phase::AwaitingNeeds(_)),
                session_complete_s = at,
                "Lossless TBP sender: every receiver reported object_complete"
            );
            return Ok(true);
        }
        let resend_interval = self.resend_interval();
        match &mut self.phase {
            Phase::Running => {
                if let Some(trigger) = self.round_trigger(now) {
                    self.open_round(now, trigger);
                } else if now.saturating_duration_since(self.progress_at)
                    >= self.peer_report_timeout
                {
                    return Err(TbpSenderFault::TransferStalled);
                }
                Ok(false)
            }
            Phase::AwaitingNeeds(round) => {
                let missing: Vec<NodeId> = self
                    .plan
                    .receivers
                    .iter()
                    .copied()
                    .filter(|receiver| !round.answers.contains_key(receiver))
                    .collect();
                if missing.is_empty() {
                    if round.answers.values().all(|complete| *complete) {
                        return Ok(true);
                    }
                    info!(
                        session_id = self.session_id,
                        round_id = self.round,
                        incomplete = ?round.answers.iter().filter(|(_, complete)| !**complete).map(|(node, _)| *node).collect::<Vec<_>>(),
                        pending_extras = self.ctl.pending_extras(),
                        extras_requested = self.ctl.counters.extras_requested,
                        "Lossless TBP sender opening a repair round"
                    );
                    self.round = self.round.wrapping_add(1);
                    self.phase = Phase::Running;
                    self.progress_at = now;
                    return Ok(false);
                }
                if now.saturating_duration_since(round.opened_at) >= self.peer_report_timeout {
                    return Err(TbpSenderFault::RoundTimeout {
                        round: self.round,
                        missing,
                    });
                }
                if now >= round.resend_at {
                    round.resend_at = now + resend_interval;
                    let control = LosslessSessionControl::SourceDone {
                        round_id: self.round,
                        per_tree_sent: round.per_tree_sent.clone(),
                    };
                    debug!(
                        session_id = self.session_id,
                        round_id = self.round,
                        ?missing,
                        "Lossless TBP sender is resending SourceDone"
                    );
                    for receiver in missing {
                        self.send(receiver, &control);
                    }
                    self.stats.source_done_sent.fetch_add(1, Ordering::Relaxed);
                }
                Ok(false)
            }
        }
    }

    /// First-hop edges must keep the identity they had at the quorum: a replaced edge dropped
    /// its queued symbols and a closed one carries nothing.
    fn check_first_hop_edges(&self) -> Result<(), TbpSenderFault> {
        for &(dst, epoch) in &self.first_hop_epochs {
            if self.services.source_edges.edge_epoch(dst) != Some(epoch) {
                return Err(TbpSenderFault::EdgeReset { dst });
            }
        }
        Ok(())
    }

    fn send_session_end(&mut self) {
        info!(
            session_id = self.session_id,
            rounds = self.stats.rounds.load(Ordering::Relaxed),
            source_symbols = self.ctl.source_symbols_assigned(),
            extras = self.ctl.extras(),
            per_tree_sent = ?self.wire_per_tree_sent(),
            max_rtt_ms = self.ctl.max_rtt_s() * 1e3,
            elapsed_ms = self.elapsed_ms(Instant::now()),
            "Lossless TBP sender sending SessionEnd"
        );
        for copy in 1..=SESSION_END_COPIES {
            let control = LosslessSessionControl::SessionEnd {
                ctrl_seq: copy,
                flags: 0,
            };
            for peer in self.plan.peers() {
                self.send(peer, &control);
            }
        }
    }

    fn abort(&mut self, fault: &TbpSenderFault) -> SessionOutcome {
        warn!(
            session_id = self.session_id,
            reason = fault.code(),
            fault = %fault,
            "Lossless TBP sender aborting the session"
        );
        let control = LosslessSessionControl::Abort {
            reason: fault.code(),
        };
        for peer in self.plan.peers() {
            self.send(peer, &control);
        }
        SessionOutcome::Aborted
    }

    // ----- event loop -----

    async fn transfer(
        &mut self,
        shared: &SenderShared,
        ctrl_rx: &mut mpsc::Receiver<InboundFrame>,
    ) -> Result<(), TbpSenderFault> {
        let started = Instant::now();
        self.transfer_started = Some(started);
        self.progress_at = started;
        let mut next_snapshot = started + SNAPSHOT_INTERVAL;
        loop {
            self.stats.loop_iterations.fetch_add(1, Ordering::Relaxed);
            if shared.cancel.is_cancelled() {
                return Err(TbpSenderFault::Cancelled);
            }
            // every pending report is applied before the controller ticks (whatever woke us)
            loop {
                match ctrl_rx.try_recv() {
                    Ok(frame) => self.handle_control(frame, Instant::now()),
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        return Err(TbpSenderFault::ControlChannelClosed);
                    }
                }
            }
            let now = Instant::now();
            if let Some(fault) = self.fault.take() {
                return Err(fault);
            }
            self.check_peer_liveness(now)?;
            self.check_first_hop_edges()?;
            self.refresh_local_queues();
            let calls_before = self.ctl.counters.generator_calls;
            let swept = self.ctl.sweep().is_some();
            let tick_started = std::time::Instant::now();
            let actions = self
                .ctl
                .tick(self.now_ns(now))
                .map_err(TbpSenderFault::Controller)?;
            let tick_time = tick_started.elapsed();
            if self.ctl.counters.generator_calls > calls_before {
                self.gen_ticks.record(tick_time);
            }
            if swept {
                self.eg_ticks.record(tick_time);
            } else if self.ctl.sweep().is_some() {
                self.sweep_tick = tick_time;
            }
            self.apply_actions(shared, actions, now)?;
            self.arm_low_water();
            self.publish_generation_stats();
            self.track_progress(now);
            if self.finalize(now)? {
                return Ok(());
            }
            if now >= next_snapshot {
                next_snapshot = now + SNAPSHOT_INTERVAL;
                self.log_snapshot();
            }

            let wake = tokio::select! {
                () = shared.cancel.cancelled() => return Err(TbpSenderFault::Cancelled),
                frame = ctrl_rx.recv() => Wake::Frame(frame),
                dst = self.below_cap.next(), if !self.below_cap.is_empty() => Wake::BelowCap(dst),
                _ = tokio::time::sleep_until(now + SAFETY_TICK) => Wake::Tick,
            };
            match wake {
                Wake::Frame(None) => return Err(TbpSenderFault::ControlChannelClosed),
                // the rest of the batch is drained at the top of the next iteration
                Wake::Frame(Some(frame)) => self.handle_control(frame, Instant::now()),
                Wake::BelowCap(Some((dst, true))) => {
                    self.low_wait.remove(&dst);
                    self.stats.low_water_wakeups.fetch_add(1, Ordering::Relaxed);
                }
                Wake::BelowCap(Some((dst, false))) => {
                    self.capped.remove(&dst);
                    self.stats.below_cap_wakeups.fetch_add(1, Ordering::Relaxed);
                }
                Wake::BelowCap(None) | Wake::Tick => {}
            }
        }
    }

    // ----- logging -----

    fn log_snapshot(&self) {
        let snapshot = self.ctl.snapshot();
        let trees: Vec<(u16, u64, u64, u64, u64, u64, u64)> = snapshot
            .trees
            .iter()
            .map(|t| {
                (
                    self.tree_ids[t.tree],
                    t.s,
                    t.dhat,
                    t.fhat,
                    t.w.round() as u64,
                    t.price,
                    (t.rtt_s * 1e3).round() as u64,
                )
            })
            .collect();
        // every edge with a queue, as (tail, head, tail's queue, head's unread symbols)
        let queued: Vec<(NodeId, NodeId, u64, u64)> = self
            .plan
            .edges
            .iter()
            .zip(snapshot.edge_q.iter().zip(&snapshot.edge_in_q))
            .filter(|&(_, (&q, _))| q > 0)
            .map(|(&(src, dst), (&q, &head))| (src, dst, q - head, head))
            .collect();
        debug!(
            session_id = self.session_id,
            v_eff = snapshot.v_eff,
            source_assigned = snapshot.source_assigned,
            extras = snapshot.extras,
            in_flight = snapshot.in_flight,
            active_trees = snapshot.active_trees,
            trees_tree_s_dhat_fhat_w_price_rttms = ?trees,
            edge_q = ?snapshot.edge_q,
            queued_edges_src_dst_tail_head = ?queued,
            reports_accepted = snapshot.counters.reports_accepted,
            window_updates = snapshot.counters.window_updates,
            "Lossless TBP sender controller snapshot"
        );
    }

    fn log_summary(&self, outcome: &SessionOutcome) {
        let summary = self.ctl.summary();
        let counters = &summary.counters;
        let stats = &self.stats;
        stats.extras.store(summary.extras, Ordering::Relaxed);
        stats
            .extra_limit
            .store(summary.extra_limit, Ordering::Relaxed);
        stats
            .extras_requested
            .store(counters.extras_requested, Ordering::Relaxed);
        *stats
            .per_tree_sent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = self.wire_per_tree_sent();
        info!(
            session_id = self.session_id,
            outcome = ?outcome,
            source_symbols = summary.source_assigned,
            source_total = summary.source_total.unwrap_or(0),
            extras = summary.extras,
            extras_requested = counters.extras_requested,
            extra_limit = summary.extra_limit,
            rounds = stats.rounds.load(Ordering::Relaxed),
            per_tree_sent = ?self.wire_per_tree_sent(),
            sweep_s = ?summary.sweep_s,
            session_complete_s = ?summary.session_complete_s,
            reports_accepted = counters.reports_accepted,
            reports_stale = counters.reports_stale,
            reports_rejected = counters.reports_rejected,
            window_updates = counters.window_updates,
            source_blocked_passes = counters.source_blocked_passes,
            frames_pushed = stats.frames_pushed.load(Ordering::Relaxed),
            repair_symbols = stats.repair_symbols.load(Ordering::Relaxed),
            encoder_builds = stats.encoder_builds.load(Ordering::Relaxed),
            cap_hits = stats.cap_hits.load(Ordering::Relaxed),
            below_cap_wakeups = stats.below_cap_wakeups.load(Ordering::Relaxed),
            low_water_wakeups = stats.low_water_wakeups.load(Ordering::Relaxed),
            low_water_armed = stats.low_water_armed.load(Ordering::Relaxed),
            loop_iterations = stats.loop_iterations.load(Ordering::Relaxed),
            control_send_errors = stats.control_send_errors.load(Ordering::Relaxed),
            max_rtt_ms = self.ctl.max_rtt_s() * 1e3,
            elapsed_ms = self.elapsed_ms(Instant::now()),
            generator_calls = counters.generator_calls,
            oracle_calls = counters.oracle_calls,
            gen_tick_us_mean = self.gen_ticks.mean_us(),
            gen_tick_us_max = self.gen_ticks.max.as_secs_f64() * 1e6,
            eg_ticks = self.eg_ticks.count,
            eg_tick_ms_total = self.eg_ticks.total.as_secs_f64() * 1e3,
            eg_tick_us_max = self.eg_ticks.max.as_secs_f64() * 1e6,
            sweep_tick_us = self.sweep_tick.as_secs_f64() * 1e6,
            eg_rebuilds = counters.eg_rebuilds,
            eg_reuses = counters.eg_reuses,
            eg_decode_extras = counters.eg_decode_extras,
            "Lossless TBP sender summary"
        );
        if self.plan.is_generated() {
            self.publish_generation_stats();
            // (tree id, generation, activations, S_k, active) of every slot used
            let slots: Vec<(u16, u16, u64, u64, bool)> = summary
                .trees
                .iter()
                .map(|t| {
                    (
                        self.tree_ids[t.tree],
                        t.generation,
                        t.activations,
                        t.s,
                        t.active,
                    )
                })
                .collect();
            info!(
                session_id = self.session_id,
                outcome = ?outcome,
                slots_used = summary.trees.len(),
                slot_capacity = self.ctl.slot_capacity(),
                trees_added = counters.trees_added,
                activations = counters.activations,
                retirements = counters.retirements,
                replacements = counters.replacements,
                recycles = counters.recycles,
                cap_refusals = counters.cap_refusals,
                slot_refusals = counters.slot_refusals,
                descriptors = counters.descriptors,
                descriptors_sent = stats.descriptors_sent.load(Ordering::Relaxed),
                max_generation = stats.max_generation.load(Ordering::Relaxed),
                generator_calls = counters.generator_calls,
                oracle_calls = counters.oracle_calls,
                slots_tree_gen_activations_s_active = ?slots,
                "Lossless TBP sender generation summary"
            );
        }
    }
}
