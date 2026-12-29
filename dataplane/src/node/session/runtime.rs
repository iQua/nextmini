//! Background runtime that owns lossless sender and receiver session tasks.

use std::collections::VecDeque;
use std::fs::File;
use std::net::Ipv4Addr;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use ahash::AHashMap;
use bytes::Bytes;
use tokio::sync::{Mutex, mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use nextmini_messages::lossless_session::{self, LosslessSessionControl, LosslessSessionManifest};
use nextmini_messages::{GroupTreeEdges, TokenBucketSpec};

use crate::node::NodeId;
use crate::node::config::LosslessConfig;
use crate::node::network::framing::Drops;
use crate::node::processor::ProcessorHandle;
use crate::node::session::api::{
    CompletedReceiverReplay, InboundFrame, LosslessRuntimeMessage, LosslessSessionHandle,
    SessionId, SessionOutcome, SessionState, StartError,
};
use crate::node::session::fast_path::{TbpControlInbox, TbpFaultReason, TbpNodeServices};
pub use crate::node::session::fec_policy::PreflightError;
use crate::node::session::plan::BlockPlan;
use crate::node::session::receiver::tbp::{
    TbpReceiverSinks, TbpSessionConfig, TbpSessionRole, TbpSessionStats, run_tbp_session,
};
use crate::node::session::{control, fec_policy, receiver, sender};

/// Settings shared by sender and receiver session tasks.
#[derive(Clone, Debug)]
pub struct SessionConfig {
    /// Session identifier used for frame routing.
    pub session_id: SessionId,
    /// Canonical logical block size for this transfer.
    pub block_size: usize,
}

/// The processor uses these addresses to select a path for the session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TransportRoute {
    pub src_ip: Ipv4Addr,
    pub dst_ip: Ipv4Addr,
}

/// Local tree-striping settings for Cloudcast mode.
#[derive(Clone, Debug, PartialEq)]
pub struct CloudcastRuntimeConfig {
    tree_ids: Vec<u16>,
    stripe_tree_ids: Vec<u16>,
}

impl CloudcastRuntimeConfig {
    #[must_use]
    pub fn new(tree_ids: Vec<u16>, stripe_tree_ids: Vec<u16>) -> Self {
        Self {
            tree_ids,
            stripe_tree_ids,
        }
    }

    pub fn tree_ids(&self) -> &[u16] {
        &self.tree_ids
    }

    pub fn stripe_tree_ids(&self) -> &[u16] {
        &self.stripe_tree_ids
    }
}

/// User-facing request used to start a sender session.
#[derive(Clone, Debug)]
pub struct SenderRequest {
    /// Shared per-session settings.
    pub session: SessionConfig,
    /// Precomputed transport envelope for sender traffic.
    pub route: TransportRoute,
    /// Optional pacing configuration applied to outbound data.
    pub pacing: Option<TokenBucketSpec>,
    /// Receiver node IDs expected to provide lossless feedback.
    pub receiver_ids: Vec<usize>,
    /// Total logical object length in bytes.
    pub total_bytes: u64,
    /// Source bytes used to build payload blocks.
    pub source_buffer: Bytes,
    /// Maximum time to wait for READY frames during session start.
    pub ready_grace_ms: u64,
    /// Maximum time to wait for frozen-quorum feedback after `SourceDone`.
    pub peer_report_timeout_ms: u64,
    /// TBP overlay and family trees. `None` on a TBP session resolves them from the node's
    /// configured `tbp.directed_edges` and the family trees installed for `group_id`.
    pub tbp: Option<TbpSenderSpec>,
    /// Session mode: `None` runs TBP exactly when the node has TBP enabled, `Some(true)`
    /// requires TBP, `Some(false)` runs an ordinary session even on a TBP node.
    pub use_tbp: Option<bool>,
    /// Multicast group of the transfer: a TBP session without `tbp` uses the family trees the
    /// controller installed for `(group_id, this node)` (`InstallGroupRoutes`).
    pub group_id: Option<u64>,
}

/// Family trees installed per `(group_id, source node)` by the controller's
/// `InstallGroupRoutes` (`ControllerInterfaceHandle::group_tree_topologies`).
pub type GroupTreeLookup = Arc<dyn Fn(u64, NodeId) -> Option<Vec<GroupTreeEdges>> + Send + Sync>;

/// Overlay description a TBP-Family source advertises in its manifest (node ids).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TbpSenderSpec {
    /// Directed overlay edges `(src, dst)` whose queues feed the tree prices.
    pub directed_edges: Vec<(usize, usize)>,
    /// Static family trees `(tree_id, directed (parent, child) edges)`.
    pub family_trees: Vec<(u16, Vec<(usize, usize)>)>,
}

impl TbpSenderSpec {
    /// Spec from configured directed edges and family trees. Empty `directed_edges` fall back
    /// to the union of the family tree edges (first occurrence order).
    #[cfg_attr(not(feature = "python-extension"), allow(dead_code))]
    pub fn from_config(
        directed_edges: &[[usize; 2]],
        family_trees: Vec<(u16, Vec<(usize, usize)>)>,
    ) -> Self {
        let mut edges: Vec<(usize, usize)> = Vec::new();
        let candidates: Vec<(usize, usize)> = if directed_edges.is_empty() {
            family_trees
                .iter()
                .flat_map(|(_, tree)| tree.iter().copied())
                .collect()
        } else {
            directed_edges.iter().map(|[u, v]| (*u, *v)).collect()
        };
        for edge in candidates {
            if !edges.contains(&edge) {
                edges.push(edge);
            }
        }
        Self {
            directed_edges: edges,
            family_trees,
        }
    }
}

/// User-facing request used to start a receiver session.
#[derive(Clone, Debug)]
pub struct ReceiverRequest {
    /// Session identifier used for frame routing.
    pub session_id: SessionId,
    /// Precomputed transport envelope for receiver control traffic.
    pub route: TransportRoute,
    /// Local node identifier advertised in READY.
    pub local_node_id: usize,
    /// Optional in-memory sink populated with completed blocks.
    pub sink_buffer: Option<Arc<Mutex<Vec<u8>>>>,
    /// Optional file sink populated with completed blocks at their object offsets.
    pub sink_file: Option<Arc<Mutex<File>>>,
    /// Optional progress tracker updated when the first payload unit arrives.
    pub progress: Option<Arc<ReceiverProgress>>,
    /// Session mode, as [`SenderRequest::use_tbp`]; must match the sender's.
    pub use_tbp: Option<bool>,
}

/// Shared receiver-side progress markers exported to integration harnesses.
#[derive(Debug, Default)]
pub struct ReceiverProgress {
    first_payload_unit_at: OnceLock<Instant>,
    object_complete_at: OnceLock<Instant>,
    #[cfg(feature = "python-extension")]
    object_ready: tokio::sync::Notify,
    pub(super) expected_synthetic_bytes: Option<u64>,
}

impl ReceiverProgress {
    /// Record when the first payload unit arrived at the receiver.
    pub fn mark_first_payload_unit(&self) {
        let _ = self.first_payload_unit_at.set(Instant::now());
    }

    /// Return the timestamp of the first payload unit, if any.
    pub fn first_payload_unit_at(&self) -> Option<Instant> {
        self.first_payload_unit_at.get().copied()
    }

    /// Record when the receiver first reached local object completion.
    pub fn mark_object_complete(&self) {
        let _ = self.object_complete_at.set(Instant::now());
        #[cfg(feature = "python-extension")]
        self.object_ready.notify_one();
    }

    /// The receiver checks every block against the generated pattern.
    #[cfg(any(test, feature = "python-extension"))]
    pub(crate) fn for_synthetic_payload(size: u64) -> Self {
        Self {
            expected_synthetic_bytes: Some(size),
            ..Self::default()
        }
    }

    #[cfg(feature = "python-extension")]
    pub(crate) async fn wait_for_object(&self) {
        if self.object_complete_at().is_none() {
            self.object_ready.notified().await;
        }
    }

    /// Return the timestamp of local object completion, if any.
    pub fn object_complete_at(&self) -> Option<Instant> {
        self.object_complete_at.get().copied()
    }
}

/// Fully derived sender configuration passed to the sender task.
#[derive(Clone, Debug)]
pub struct SenderConfig {
    /// Shared per-session settings.
    pub session: SessionConfig,
    /// Precomputed transport envelope for sender traffic.
    pub route: TransportRoute,
    /// Optional pacing configuration applied to outbound data.
    pub pacing: Option<TokenBucketSpec>,
    /// Receiver node IDs expected to provide lossless feedback.
    pub receiver_ids: Vec<usize>,
    /// Source bytes used to build payload blocks.
    pub source_buffer: Bytes,
    /// Validated manifest emitted during the READY handshake.
    pub manifest: LosslessSessionManifest,
    /// Maximum time to wait for READY frames during session start.
    pub ready_grace_ms: u64,
    /// Maximum time to wait for frozen-quorum feedback after `SourceDone`.
    pub peer_report_timeout_ms: u64,
    /// Optional topology-ready gate shared by newly spawned senders.
    pub topology_ready: Option<watch::Receiver<bool>>,
    /// Optional local Cloudcast tree-striping mode.
    pub cloudcast: Option<CloudcastRuntimeConfig>,
}

/// Fully derived receiver configuration passed to the receiver task.
#[derive(Clone, Debug)]
pub struct ReceiverConfig {
    /// Session identifier used for frame routing.
    pub session_id: SessionId,
    /// Precomputed transport envelope for receiver control traffic.
    pub route: TransportRoute,
    /// Local node identifier advertised in READY.
    pub local_node_id: usize,
    /// Optional in-memory sink populated with completed blocks.
    pub sink_buffer: Option<Arc<Mutex<Vec<u8>>>>,
    /// Optional file sink populated with completed blocks at their object offsets.
    pub sink_file: Option<Arc<Mutex<File>>>,
    /// Optional progress tracker updated when the first payload unit arrives.
    pub progress: Option<Arc<ReceiverProgress>>,
    /// Maximum time to keep a passive-complete receiver alive while waiting for later rounds.
    pub peer_report_timeout_ms: u64,
    /// Whether FEC manifests are accepted by this runtime.
    pub fec_enabled: bool,
    /// Optional local Cloudcast tree-boundary mode.
    pub cloudcast: Option<CloudcastRuntimeConfig>,
}

/// Handle for interacting with the background lossless runtime actor.
#[derive(Clone, Debug)]
pub struct LosslessRuntimeHandle {
    message_sender: mpsc::Sender<LosslessRuntimeMessage>,
}

impl TbpControlInbox for LosslessRuntimeHandle {
    fn deliver_control(
        &self,
        session_id: SessionId,
        frame: InboundFrame,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(self.deliver(session_id, frame))
    }
}

struct SessionEntry {
    /// Unique per entry: a `SessionExited` only removes the entry of the same generation.
    entry_gen: u64,
    control_inbox: mpsc::Sender<InboundFrame>,
    data_inbox: Option<mpsc::Sender<InboundFrame>>,
    state_sender: watch::Sender<SessionState>,
    abort_handle: tokio::task::AbortHandle,
    /// Asks a TBP session to tell its peers and end. `None` for an ordinary session, which has
    /// no such message.
    tbp_cancel: Option<CancellationToken>,
}

/// How long a cancelled TBP session may take to tell its peers before its task is aborted.
const ABORT_GRACE: Duration = Duration::from_millis(250);

/// Aborted session ids remembered so a late `start_*` fails fast instead of waiting forever.
const ABORTED_SESSION_CAPACITY: usize = 1024;

/// How long an aborted session id is remembered.
const ABORTED_SESSION_TTL: Duration = Duration::from_secs(60);

/// Where an abort of a session id was decided.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AbortOrigin {
    /// `abort_session` on this node (the application cancelled the session here).
    Local,
    /// An `Abort` from a peer for a session without a live task on this node.
    Remote,
}

/// One remembered abort.
#[derive(Clone, Copy, Debug)]
struct AbortedSession {
    reason: u32,
    origin: AbortOrigin,
    /// A TBP Manifest for this id was already answered with `Abort` (see
    /// [`LosslessRuntime::reply_abort_to_manifest`]).
    manifest_answered: bool,
}

/// Bounded FIFO of recently aborted session ids and their abort reasons.
#[derive(Debug, Default)]
struct AbortedSessions {
    order: VecDeque<(SessionId, Instant)>,
    reasons: AHashMap<SessionId, AbortedSession>,
}

impl AbortedSessions {
    /// Remember `session_id` (the first record wins until it expires).
    fn record(&mut self, session_id: SessionId, reason: u32, origin: AbortOrigin, now: Instant) {
        self.prune(now);
        if self.reasons.contains_key(&session_id) {
            return;
        }
        self.reasons.insert(
            session_id,
            AbortedSession {
                reason,
                origin,
                manifest_answered: false,
            },
        );
        self.order.push_back((session_id, now));
        while self.order.len() > ABORTED_SESSION_CAPACITY {
            if let Some((evicted, _)) = self.order.pop_front() {
                self.reasons.remove(&evicted);
            }
        }
    }

    /// Abort reason and origin of `session_id` if it was aborted within the TTL.
    fn lookup(&mut self, session_id: SessionId, now: Instant) -> Option<(u32, AbortOrigin)> {
        self.prune(now);
        self.reasons
            .get(&session_id)
            .map(|aborted| (aborted.reason, aborted.origin))
    }

    /// Abort reason of `session_id` if it was aborted within the TTL.
    fn reason(&mut self, session_id: SessionId, now: Instant) -> Option<u32> {
        self.lookup(session_id, now).map(|(reason, _)| reason)
    }

    /// Reason to answer a Manifest of `session_id` with: `Some` only for a live `Local` entry
    /// whose Manifest was not answered yet.
    fn unanswered_local(&mut self, session_id: SessionId, now: Instant) -> Option<u32> {
        self.prune(now);
        self.reasons
            .get(&session_id)
            .filter(|aborted| aborted.origin == AbortOrigin::Local && !aborted.manifest_answered)
            .map(|aborted| aborted.reason)
    }

    fn mark_manifest_answered(&mut self, session_id: SessionId) {
        if let Some(aborted) = self.reasons.get_mut(&session_id) {
            aborted.manifest_answered = true;
        }
    }

    fn prune(&mut self, now: Instant) {
        while let Some(&(session_id, at)) = self.order.front() {
            if now.saturating_duration_since(at) < ABORTED_SESSION_TTL {
                break;
            }
            self.order.pop_front();
            self.reasons.remove(&session_id);
        }
    }
}

impl LosslessRuntimeHandle {
    /// Spawn a new runtime actor bound to the provided processor handle.
    // used by tests; a node starts its runtime with `with_tbp`
    #[allow(dead_code)]
    pub fn new(processors: ProcessorHandle, config: LosslessConfig) -> Self {
        Self::with_tbp(processors, config, None, None)
    }

    /// [`Self::new`] for a node that may run TBP sessions. `tbp` carries the node-wide TBP
    /// services (`None` when TBP is disabled), and `group_trees` the family trees the controller
    /// installed per group, for TBP senders started without an explicit spec.
    pub fn with_tbp(
        processors: ProcessorHandle,
        config: LosslessConfig,
        tbp: Option<TbpNodeServices>,
        group_trees: Option<GroupTreeLookup>,
    ) -> Self {
        let (message_sender, message_receiver) = mpsc::channel(config.runtime_message_capacity);
        let runtime = LosslessRuntime::new(
            processors,
            config,
            tbp,
            group_trees,
            message_sender.clone(),
            message_receiver,
        );

        tokio::spawn(async move {
            let mut runtime = runtime;
            runtime.run().await;
        });

        Self { message_sender }
    }

    /// Start a sender task after deriving and validating its manifest.
    pub async fn start_sender(
        &self,
        cfg: SenderRequest,
    ) -> Result<LosslessSessionHandle, StartError> {
        let (reply_tx, reply_rx) = oneshot::channel();

        if self
            .message_sender
            .send(LosslessRuntimeMessage::StartSender {
                cfg,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            return Err(StartError::RuntimeChannelClosed);
        }

        reply_rx
            .await
            .unwrap_or(Err(StartError::RuntimeChannelClosed))
    }

    /// Start a receiver task for a precomputed session identifier.
    pub async fn start_receiver(
        &self,
        cfg: ReceiverRequest,
    ) -> Result<LosslessSessionHandle, StartError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .message_sender
            .send(LosslessRuntimeMessage::StartReceiver {
                cfg,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            return Err(StartError::RuntimeChannelClosed);
        }
        reply_rx
            .await
            .unwrap_or(Err(StartError::RuntimeChannelClosed))
    }

    /// Abort a session by id (no handle needed); a no-op for an unknown session.
    // used by the Python bindings and tests; the dataplane binary never aborts a session
    #[allow(dead_code)]
    pub async fn abort_session(&self, session_id: SessionId) {
        let _ = self
            .message_sender
            .send(LosslessRuntimeMessage::Abort { session_id })
            .await;
    }

    /// Ids of the live sessions and of the remembered aborted sessions.
    #[cfg(test)]
    pub(crate) async fn snapshot_for_test(&self) -> RuntimeSnapshot {
        let (reply, reply_rx) = oneshot::channel();
        let _ = self
            .message_sender
            .send(LosslessRuntimeMessage::Snapshot { reply })
            .await;
        reply_rx.await.expect("runtime replies to snapshots")
    }

    /// Deliver one already-decoded frame to a running session task.
    pub async fn deliver(&self, session: SessionId, frame: InboundFrame) {
        let _ = self
            .message_sender
            .send(LosslessRuntimeMessage::Deliver { session, frame })
            .await;
    }

    /// Open (or close) the controller topology gate: TBP senders start once the controller
    /// reported every node connected (`TopologyReady`); multicast group routes are not needed.
    pub async fn set_controller_topology_ready(&self, ready: bool) {
        let _ = self
            .message_sender
            .send(LosslessRuntimeMessage::SetControllerTopologyReady { ready })
            .await;
    }

    /// Open (or close) the group topology gate: ordinary senders also wait for the group
    /// directory, every group's routes and a route quiet period.
    pub async fn set_group_topology_ready(&self, ready: bool) {
        let _ = self
            .message_sender
            .send(LosslessRuntimeMessage::SetGroupTopologyReady { ready })
            .await;
    }

    /// Handle whose runtime never drains its bounded message channel (a backed-up runtime).
    /// Keep the returned guard alive for as long as the channel must stay open.
    #[cfg(test)]
    pub(crate) fn stalled_for_test() -> (Self, Box<dyn std::any::Any + Send>) {
        let (message_sender, message_receiver) = mpsc::channel::<LosslessRuntimeMessage>(1);
        (Self { message_sender }, Box::new(message_receiver))
    }

    /// Handle in front of `inner`: every message reaches `inner` unchanged, and a copy of every
    /// delivered frame lands in the returned channel (observes control traffic in tests).
    #[cfg(test)]
    pub(crate) fn tee_for_test(
        inner: LosslessRuntimeHandle,
    ) -> (Self, mpsc::UnboundedReceiver<(SessionId, InboundFrame)>) {
        let (message_sender, mut message_receiver) = mpsc::channel(64);
        let (tap_tx, tap_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(message) = message_receiver.recv().await {
                if let LosslessRuntimeMessage::Deliver { session, frame } = &message {
                    let _ = tap_tx.send((*session, frame.clone()));
                }
                if inner.message_sender.send(message).await.is_err() {
                    break;
                }
            }
        });
        (Self { message_sender }, tap_rx)
    }

    /// Handle without a runtime actor: every delivered frame lands in the returned channel.
    #[cfg(test)]
    pub(crate) fn delivery_capture_for_test()
    -> (Self, mpsc::UnboundedReceiver<(SessionId, InboundFrame)>) {
        let (message_sender, mut message_receiver) = mpsc::channel(64);
        let (delivered_tx, delivered_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(message) = message_receiver.recv().await {
                if let LosslessRuntimeMessage::Deliver { session, frame } = message {
                    let _ = delivered_tx.send((session, frame));
                }
            }
        });
        (Self { message_sender }, delivered_rx)
    }
}

/// Test view of the runtime's session tables.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct RuntimeSnapshot {
    pub(crate) live: Vec<SessionId>,
    pub(crate) aborted: Vec<(SessionId, u32)>,
    pub(crate) controller_topology_ready: bool,
    pub(crate) group_topology_ready: bool,
}

/// Background actor that owns live sender and receiver tasks.
struct LosslessRuntime {
    processors: ProcessorHandle,
    config: LosslessConfig,
    /// Node-wide TBP services; `Some` only when TBP is enabled.
    tbp: Option<TbpNodeServices>,
    sessions: AHashMap<SessionId, SessionEntry>,
    next_entry_gen: u64,
    aborted: AbortedSessions,
    completed_receivers: AHashMap<SessionId, CompletedReceiverReplay>,
    drops: Drops,
    /// Gate of TBP senders: the controller's `TopologyReady` (all nodes connected).
    controller_topology_ready_sender: watch::Sender<bool>,
    controller_topology_ready: bool,
    /// Gate of ordinary senders: controller topology plus the group directory, every group's
    /// routes and the route quiet period.
    group_topology_ready_sender: watch::Sender<bool>,
    group_topology_ready: bool,
    /// Installed family trees for TBP senders without an explicit spec.
    group_trees: Option<GroupTreeLookup>,
    message_sender: mpsc::Sender<LosslessRuntimeMessage>,
    message_receiver: mpsc::Receiver<LosslessRuntimeMessage>,
}

impl LosslessRuntime {
    /// Build a new runtime actor with both topology gates initially closed.
    fn new(
        processors: ProcessorHandle,
        config: LosslessConfig,
        tbp: Option<TbpNodeServices>,
        group_trees: Option<GroupTreeLookup>,
        message_sender: mpsc::Sender<LosslessRuntimeMessage>,
        message_receiver: mpsc::Receiver<LosslessRuntimeMessage>,
    ) -> Self {
        let (controller_topology_ready_sender, _) = watch::channel(false);
        let (group_topology_ready_sender, _) = watch::channel(false);
        let tbp = match (config.tbp.enabled, tbp) {
            (true, Some(services)) => Some(services),
            (true, None) => {
                warn!(
                    "Lossless runtime: TBP enabled in config but no TBP node services were \
                     provided; running ordinary sessions"
                );
                None
            }
            (false, Some(_)) => {
                debug!("Lossless runtime: TBP services ignored because TBP is disabled");
                None
            }
            (false, None) => None,
        };

        Self {
            processors,
            config,
            tbp,
            sessions: AHashMap::default(),
            next_entry_gen: 0,
            aborted: AbortedSessions::default(),
            completed_receivers: AHashMap::default(),
            drops: Drops::default(),
            controller_topology_ready_sender,
            controller_topology_ready: false,
            group_topology_ready_sender,
            group_topology_ready: false,
            group_trees,
            message_sender,
            message_receiver,
        }
    }

    /// Main command loop for the runtime actor.
    async fn run(&mut self) {
        while let Some(message) = self.message_receiver.recv().await {
            match message {
                LosslessRuntimeMessage::StartSender { cfg, reply } => {
                    let _ = reply.send(self.start_sender_session(cfg));
                }
                LosslessRuntimeMessage::StartReceiver { cfg, reply } => {
                    let _ = reply.send(self.start_receiver_session(cfg));
                }
                LosslessRuntimeMessage::Abort { session_id } => {
                    self.abort_session(session_id);
                }
                LosslessRuntimeMessage::Deliver { session, frame } => {
                    self.deliver_frame(session, frame).await;
                }
                LosslessRuntimeMessage::ReceiverCompleted {
                    session_id,
                    replay,
                    ack,
                } => {
                    self.completed_receivers.insert(session_id, replay);
                    let _ = ack.send(());
                }
                LosslessRuntimeMessage::SessionExited {
                    session_id,
                    entry_gen,
                    outcome,
                } => {
                    self.finish_session(session_id, entry_gen, outcome);
                }
                LosslessRuntimeMessage::SetControllerTopologyReady { ready } => {
                    self.controller_topology_ready = ready;
                    info!(
                        ready,
                        "Lossless runtime updated the controller topology gate"
                    );
                    let _ = self.controller_topology_ready_sender.send(ready);
                }
                LosslessRuntimeMessage::SetGroupTopologyReady { ready } => {
                    self.group_topology_ready = ready;
                    info!(ready, "Lossless runtime updated the group topology gate");
                    let _ = self.group_topology_ready_sender.send(ready);
                }
                #[cfg(test)]
                LosslessRuntimeMessage::Snapshot { reply } => {
                    let now = Instant::now();
                    self.aborted.prune(now);
                    let mut live: Vec<SessionId> = self.sessions.keys().copied().collect();
                    live.sort_unstable();
                    let mut aborted: Vec<(SessionId, u32)> = self
                        .aborted
                        .reasons
                        .iter()
                        .map(|(sid, aborted)| (*sid, aborted.reason))
                        .collect();
                    aborted.sort_unstable();
                    let _ = reply.send(RuntimeSnapshot {
                        live,
                        aborted,
                        controller_topology_ready: self.controller_topology_ready,
                        group_topology_ready: self.group_topology_ready,
                    });
                }
            }
        }
    }

    /// Forward one inbound frame to the matching session task.
    async fn deliver_frame(&mut self, session: SessionId, frame: InboundFrame) {
        let Some(header) = lossless_session::peek_header(&frame.bytes) else {
            return;
        };
        if header.session_id != session {
            return;
        }
        if header.version != lossless_session::LOSSLESS_SESSION_VERSION {
            if let Some(drops) = self.drops.record_count(1) {
                warn!(
                    drops,
                    session_id = session,
                    peer_id = frame.peer_id,
                    observed_version = header.version,
                    expected_version = lossless_session::LOSSLESS_SESSION_VERSION,
                    kind = header.kind,
                    ctrl_kind = header.ctrl_kind,
                    "Lossless runtime: dropping frame with unsupported session version."
                );
            }
            return;
        }

        if !self.sessions.contains_key(&session) {
            if self.tbp.is_some() && self.dispatch_tbp_unknown_session(session, &frame) {
                return;
            }
            if let Some((_, LosslessSessionControl::Abort { reason })) =
                lossless_session::decode_control(&frame.bytes)
            {
                // e.g. the source gave up on its startup quorum before this receiver was
                // started: a later `start_receiver` must fail fast instead of hanging
                self.record_aborted(session, reason, AbortOrigin::Remote);
                if let Some(services) = &self.tbp {
                    services.registry.tombstone(session);
                }
                info!(
                    session_id = session,
                    peer_id = frame.peer_id,
                    reason,
                    "Lossless runtime: remembered Abort for a session without a live task"
                );
                return;
            }
        }

        let control = header.kind == lossless_session::LosslessSessionKind::Control as u8;
        let (frame, reason) = match self.deliver_live_receiver(session, frame, control).await {
            LiveDeliveryOutcome::Delivered => return,
            LiveDeliveryOutcome::Closed(frame) => (frame, "session inbox closed"),
            LiveDeliveryOutcome::Missing(frame) => (frame, "unknown session"),
        };
        if self.replay_completed_receiver(session, &frame).await {
            return;
        }
        if let Some(drops) = self.drops.record_count(1) {
            warn!(
                drops,
                reason,
                session_id = session,
                peer_id = frame.peer_id,
                kind = header.kind,
                ctrl_kind = header.ctrl_kind,
                "Lossless runtime: session dropped inbound frame."
            );
        }
    }

    /// Remove the session, report it `Aborted` and stop its task. A TBP session tells its peers
    /// first, within [`ABORT_GRACE`].
    fn abort_session(&mut self, session_id: SessionId) {
        if let Some(entry) = self.sessions.remove(&session_id) {
            let _ = entry
                .state_sender
                .send(SessionState::Finished(Ok(SessionOutcome::Aborted)));
            if let Some(cancel) = entry.tbp_cancel {
                cancel.cancel();
                // TBP ids are single-use. Retire the id here too: a receiver aborted before its
                // Manifest never registered a fast path, so nothing else would tombstone it, and
                // after the TTL it could be re-posted for a sender that is long gone. A live
                // fast path keeps its frames (`classify` checks the registry first) until its
                // guard unregisters it, and a racing registration clears the tombstone.
                self.record_aborted(
                    session_id,
                    TbpFaultReason::Cancelled.code(),
                    AbortOrigin::Local,
                );
                if let Some(services) = &self.tbp {
                    services.registry.tombstone(session_id);
                }
                tokio::spawn(async move {
                    tokio::time::sleep(ABORT_GRACE).await;
                    entry.abort_handle.abort();
                });
            } else {
                entry.abort_handle.abort();
            }
            info!(
                session_id,
                entry_gen = entry.entry_gen,
                "Lossless runtime aborted session"
            );
        }
        self.completed_receivers.remove(&session_id);
    }

    fn finish_session(
        &mut self,
        session_id: SessionId,
        entry_gen: u64,
        outcome: Result<SessionOutcome, String>,
    ) {
        if self
            .sessions
            .get(&session_id)
            .is_none_or(|entry| entry.entry_gen != entry_gen)
        {
            // the entry was aborted (and possibly replaced) before its task exited
            debug!(
                session_id,
                entry_gen,
                outcome = ?outcome,
                "Lossless runtime ignored the exit of a removed session entry"
            );
            return;
        }
        let keep_completed_replay = matches!(outcome, Ok(SessionOutcome::Completed));
        if let Some(entry) = self.sessions.remove(&session_id) {
            let _ = entry.state_sender.send(SessionState::Finished(outcome));
        }
        if !keep_completed_replay {
            self.completed_receivers.remove(&session_id);
        }
    }

    fn record_aborted(&mut self, session_id: SessionId, reason: u32, origin: AbortOrigin) {
        self.aborted
            .record(session_id, reason, origin, Instant::now());
    }

    /// Common admission checks of `start_*`: the id is not live, was not aborted recently,
    /// and did not end on this node (a tombstoned id never gets a manifest or frames again;
    /// ordinary frames of a tombstoned id are dropped as late TBP frames too).
    fn admit(&mut self, session_id: SessionId) -> Result<(), StartError> {
        if self.sessions.contains_key(&session_id) {
            return Err(StartError::SessionAlreadyActive { session_id });
        }
        if let Some(reason) = self.aborted.reason(session_id, Instant::now()) {
            return Err(StartError::SessionAborted { session_id, reason });
        }
        if self
            .tbp
            .as_ref()
            .is_some_and(|services| services.registry.is_tombstoned(session_id))
        {
            return Err(StartError::SessionEnded { session_id });
        }
        Ok(())
    }

    /// Whether a session requesting `use_tbp` runs TBP on this node.
    fn resolve_use_tbp(&self, use_tbp: Option<bool>) -> Result<bool, StartError> {
        match (use_tbp, self.tbp.is_some()) {
            (Some(true), false) => Err(PreflightError::Tbp {
                reason: "the session requires TBP but TBP is not enabled on this node".into(),
            }
            .into()),
            (Some(requested), _) => Ok(requested),
            (None, enabled) => Ok(enabled),
        }
    }

    /// TBP spec of a sender request without one: the configured `tbp.directed_edges` and the
    /// family trees installed for `(group_id, local_node_id)` (none without a group or a
    /// cache entry; TBP-Family then accepts only a single receiver, see
    /// `resolve_family_spec`). The second value names the group whose cached trees were used,
    /// so preflight errors can say where the trees came from.
    fn default_tbp_spec(
        &self,
        group_id: Option<u64>,
        local_node_id: NodeId,
    ) -> (TbpSenderSpec, Option<u64>) {
        let cached = group_id.and_then(|group_id| {
            let trees = self.group_trees.as_ref()?(group_id, local_node_id)?;
            (!trees.is_empty()).then_some((group_id, trees))
        });
        let (family_trees, cached_trees_of) = match cached {
            Some((group_id, trees)) => (
                trees
                    .into_iter()
                    .map(|tree| {
                        let edges = tree
                            .edges
                            .into_iter()
                            .map(|(u, v)| (u as NodeId, v as NodeId))
                            .collect();
                        (tree.tree_id, edges)
                    })
                    .collect(),
                Some(group_id),
            ),
            None => (Vec::new(), None),
        };
        (
            TbpSenderSpec::from_config(&self.config.tbp.directed_edges, family_trees),
            cached_trees_of,
        )
    }

    fn next_gen(&mut self) -> u64 {
        self.next_entry_gen += 1;
        self.next_entry_gen
    }

    /// Report the exit of the task behind entry `entry_gen` back to the runtime.
    fn spawn_exit_reporter(
        &self,
        sid: SessionId,
        entry_gen: u64,
        task: tokio::task::JoinHandle<Result<SessionOutcome, String>>,
    ) {
        let message_sender = self.message_sender.clone();
        tokio::spawn(async move {
            let outcome = task.await.unwrap_or(Ok(SessionOutcome::Aborted));
            let _ = message_sender
                .send(LosslessRuntimeMessage::SessionExited {
                    session_id: sid,
                    entry_gen,
                    outcome,
                })
                .await;
        });
    }

    /// Derive sender state, allocate an ingress channel, and spawn the sender task.
    fn start_sender_session(
        &mut self,
        req: SenderRequest,
    ) -> Result<LosslessSessionHandle, StartError> {
        let session = req.session;
        let sid = session.session_id;
        self.admit(sid)?;
        let use_tbp = self.resolve_use_tbp(req.use_tbp)?;
        self.completed_receivers.remove(&sid);

        let tbp_services = if use_tbp { self.tbp.clone() } else { None };
        let cloudcast = if use_tbp {
            None
        } else {
            self.derive_cloudcast_config()?
        };
        let mode = if tbp_services.is_some() {
            // the manifest lists the session's own trees; only the symbol count matters here
            lossless_session::LosslessSessionMode::Fec(
                lossless_session::LosslessSessionFecMode::new_raptorq(
                    self.config.fec_default_symbols_per_block,
                    vec![0],
                ),
            )
        } else if cloudcast.is_some() {
            lossless_session::LosslessSessionMode::Plain
        } else {
            fec_policy::derive_sender_policy(&self.config)?.mode
        };
        let block_size = fec_policy::validate_block_size(session.block_size, &mode)?;
        let plan = BlockPlan::new(req.total_bytes, session.block_size).map_err(|_| {
            PreflightError::InvalidBlockSize {
                value: session.block_size,
            }
        })?;
        let (manifest, tbp) = if let Some(services) = tbp_services {
            let local_node_id = services.local_node_id;
            let (spec, cached_trees_of) = match req.tbp {
                Some(spec) => (spec, None),
                None => self.default_tbp_spec(req.group_id, local_node_id),
            };
            let (manifest, setup) = sender::tbp::prepare_sender(
                &self.config,
                services,
                Some(&spec),
                &req.receiver_ids,
                block_size,
                plan,
                req.total_bytes,
            )
            .map_err(|reason| PreflightError::Tbp {
                reason: match cached_trees_of {
                    Some(group_id) => format!(
                        "{reason} (family trees from the routes installed for group {group_id} \
                         by set_group_routes)"
                    ),
                    None => reason,
                },
            })?;
            #[cfg(test)]
            sender::tbp::test_stats::register(sid, &setup.stats);
            (manifest, Some(setup))
        } else {
            let manifest = LosslessSessionManifest {
                block_size,
                total_bytes: req.total_bytes,
                total_blocks: plan.total_blocks(),
                mode,
                tbp: None,
            };
            (manifest, None)
        };
        let mut cfg = SenderConfig {
            session,
            route: req.route,
            pacing: req.pacing,
            receiver_ids: req.receiver_ids,
            source_buffer: req.source_buffer,
            manifest,
            ready_grace_ms: req.ready_grace_ms,
            peer_report_timeout_ms: req.peer_report_timeout_ms,
            topology_ready: None,
            cloudcast,
        };
        // TBP senders need only the controller's TopologyReady: their startup quorum checks
        // every overlay edge in-band, so they never wait for group routes or a quiet period
        let (gate_open, gate) = if tbp.is_some() {
            (
                self.controller_topology_ready,
                &self.controller_topology_ready_sender,
            )
        } else {
            (self.group_topology_ready, &self.group_topology_ready_sender)
        };
        if !gate_open {
            cfg.topology_ready = Some(gate.subscribe());
        }

        let processors = self.processors.clone();
        let (control_inbox, control_inbox_receiver) =
            mpsc::channel(self.config.session_control_inbox_capacity);
        let (state_sender, state_receiver) = watch::channel(SessionState::Running);

        let tbp_cancel = tbp.is_some().then(CancellationToken::new);
        let cancel = tbp_cancel.clone().unwrap_or_default();
        let task = tokio::spawn(async move {
            Ok(match tbp {
                Some(setup) => sender::tbp::run(cfg, setup, control_inbox_receiver, cancel).await,
                None => sender::run(cfg, control_inbox_receiver, processors).await,
            })
        });
        let abort_handle = task.abort_handle();
        let entry_gen = self.next_gen();
        info!(
            session_id = sid,
            entry_gen,
            topology_ready = gate_open,
            tbp = tbp_cancel.is_some(),
            "Lossless runtime started sender session task"
        );
        self.spawn_exit_reporter(sid, entry_gen, task);

        self.sessions.insert(
            sid,
            SessionEntry {
                entry_gen,
                control_inbox,
                data_inbox: None,
                state_sender,
                abort_handle,
                tbp_cancel,
            },
        );

        Ok(LosslessSessionHandle::new(
            sid,
            state_receiver,
            self.message_sender.clone(),
        ))
    }

    /// Allocate an ingress channel and spawn the receiver task.
    fn start_receiver_session(
        &mut self,
        req: ReceiverRequest,
    ) -> Result<LosslessSessionHandle, StartError> {
        let sid = req.session_id;
        let local_node_id = req.local_node_id;
        self.admit(sid)?;
        let use_tbp = self.resolve_use_tbp(req.use_tbp)?;
        self.completed_receivers.remove(&sid);

        if use_tbp {
            let role = TbpSessionRole::Receiver(TbpReceiverSinks {
                sink_buffer: req.sink_buffer,
                sink_file: req.sink_file,
                progress: req.progress,
            });
            return Ok(self.start_tbp_session(sid, local_node_id, role));
        }

        let cfg = ReceiverConfig {
            session_id: req.session_id,
            route: req.route,
            local_node_id: req.local_node_id,
            sink_buffer: req.sink_buffer,
            sink_file: req.sink_file,
            progress: req.progress,
            peer_report_timeout_ms: self.config.peer_report_timeout_ms,
            fec_enabled: self.config.fec_enabled,
            cloudcast: self.derive_cloudcast_config()?,
        };
        let processors = self.processors.clone();

        let (control_inbox, control_inbox_receiver) =
            mpsc::channel(self.config.session_control_inbox_capacity);
        let (data_inbox, data_inbox_receiver) = mpsc::channel(self.config.session_inbox_capacity);
        let (state_sender, state_receiver) = watch::channel(SessionState::Running);

        let message_sender = self.message_sender.clone();
        let task = tokio::spawn(async move {
            let result = receiver::run_with_runtime(
                cfg,
                control_inbox_receiver,
                data_inbox_receiver,
                processors,
                Some(message_sender),
            )
            .await;
            result.map(|()| SessionOutcome::Completed).map_err(|cause| {
                warn!(session_id = sid, local_node_id, %cause, "Lossless receiver failed");
                format!("receiver session {sid}: {cause}")
            })
        });
        let abort_handle = task.abort_handle();
        let entry_gen = self.next_gen();
        info!(
            session_id = sid,
            entry_gen, local_node_id, "Lossless runtime started receiver session task"
        );
        self.spawn_exit_reporter(sid, entry_gen, task);

        self.sessions.insert(
            sid,
            SessionEntry {
                entry_gen,
                control_inbox,
                data_inbox: Some(data_inbox),
                state_sender,
                abort_handle,
                tbp_cancel: None,
            },
        );

        Ok(LosslessSessionHandle::new(
            sid,
            state_receiver,
            self.message_sender.clone(),
        ))
    }

    /// Spawn one TBP receiver or relay session task and register its control inbox.
    fn start_tbp_session(
        &mut self,
        sid: SessionId,
        local_node_id: usize,
        role: TbpSessionRole,
    ) -> LosslessSessionHandle {
        let services = self
            .tbp
            .clone()
            .expect("TBP sessions are only started when TBP services exist");
        let relay = matches!(role, TbpSessionRole::Relay);
        let cancel = CancellationToken::new();
        let cfg = TbpSessionConfig {
            session_id: sid,
            local_node_id,
            role,
            params: self.config.tbp.params.clone(),
            peer_report_timeout: Duration::from_millis(self.config.peer_report_timeout_ms),
            max_rtt: Duration::ZERO,
            services,
            stats: Arc::new(TbpSessionStats::default()),
            decode_delay: None,
            cancel: cancel.clone(),
        };
        let (control_inbox, control_inbox_receiver) =
            mpsc::channel(self.config.session_control_inbox_capacity);
        let (state_sender, state_receiver) = watch::channel(SessionState::Running);
        let stats = Arc::clone(&cfg.stats);
        let task = tokio::spawn(async move {
            let outcome = run_tbp_session(cfg, control_inbox_receiver).await;
            match stats.failure.get() {
                Some(cause) => Err(format!("receiver session {sid}: {cause}")),
                None => Ok(outcome),
            }
        });
        let abort_handle = task.abort_handle();
        let entry_gen = self.next_gen();
        info!(
            session_id = sid,
            entry_gen, local_node_id, relay, "Lossless runtime started TBP session task"
        );
        self.spawn_exit_reporter(sid, entry_gen, task);
        self.sessions.insert(
            sid,
            SessionEntry {
                entry_gen,
                control_inbox,
                data_inbox: None,
                state_sender,
                abort_handle,
                tbp_cancel: Some(cancel),
            },
        );
        LosslessSessionHandle::new(sid, state_receiver, self.message_sender.clone())
    }

    /// TBP handling of a frame for a session without a live task. Returns true when the frame
    /// was consumed (answered with `Abort`, dropped as a tombstone, ignored, or handed to a new
    /// relay session).
    fn dispatch_tbp_unknown_session(&mut self, session: SessionId, frame: &InboundFrame) -> bool {
        // before the tombstone check: `abort_session` tombstones the id it answers for
        if self.reply_abort_to_manifest(session, frame) {
            return true;
        }
        let Some(services) = self.tbp.as_ref() else {
            return false;
        };
        if services.registry.drop_if_tombstoned(session) {
            return true;
        }
        let Some((_, LosslessSessionControl::Manifest { manifest })) =
            lossless_session::decode_control(&frame.bytes)
        else {
            return false;
        };
        let Some(ext) = manifest.tbp.as_ref() else {
            return false;
        };
        let local_node_id = services.local_node_id;
        let Ok(local) = u32::try_from(local_node_id) else {
            return false;
        };
        if ext.receiver_ids.contains(&local) {
            debug!(
                session_id = session,
                local_node_id,
                "Lossless runtime: receiver-designated node has no receiver session yet; \
                 ignoring TBP manifest"
            );
            return true;
        }
        if !ext.overlay_node_ids.contains(&local) {
            debug!(
                session_id = session,
                local_node_id, "Lossless runtime: TBP manifest does not include this node"
            );
            return true;
        }
        self.start_tbp_session(session, local_node_id, TbpSessionRole::Relay);
        let delivered = self
            .sessions
            .get(&session)
            .is_some_and(|entry| entry.control_inbox.try_send(frame.clone()).is_ok());
        if !delivered {
            warn!(
                session_id = session,
                "Lossless runtime: new TBP relay session could not accept its manifest"
            );
        }
        true
    }

    /// A TBP session aborted on this node before its Manifest arrived (e.g. a pre-posted
    /// receiver whose wait timed out) has no task left to tell the source, which would retry its
    /// Manifest until `ready_grace` expires. Answer the first such Manifest with `Abort` so the
    /// sender fails fast. Only Manifests trigger it and a sender stops sending Manifests once it
    /// has a fault, so this can never ping-pong; remotely learned aborts are never answered
    /// (that sender has already gone). Returns true when the frame was consumed.
    fn reply_abort_to_manifest(&mut self, session: SessionId, frame: &InboundFrame) -> bool {
        let Some(reason) = self.aborted.unanswered_local(session, Instant::now()) else {
            return false;
        };
        let Some(services) = self.tbp.as_ref() else {
            return false;
        };
        let Some((_, LosslessSessionControl::Manifest { manifest })) =
            lossless_session::decode_control(&frame.bytes)
        else {
            return false;
        };
        let Some(ext) = manifest.tbp.as_ref() else {
            return false;
        };
        // a designated receiver, or an overlay node the sender counts on (a receiver posted
        // on a relay node): either way the sender waits for this node
        let expected = u32::try_from(services.local_node_id).is_ok_and(|local| {
            ext.receiver_ids.contains(&local) || ext.overlay_node_ids.contains(&local)
        });
        if !expected {
            return false;
        }
        // `LosslessSessionTbpExt` names no source: the Manifest comes from it directly
        let Some(peer) = frame.peer_id else {
            return false;
        };
        match services.control.send_control(
            session,
            peer,
            &LosslessSessionControl::Abort { reason },
        ) {
            Ok(()) => {
                self.aborted.mark_manifest_answered(session);
                info!(
                    session_id = session,
                    peer_id = peer,
                    reason,
                    "Lossless runtime: answered the Manifest of a locally aborted TBP session \
                     with Abort"
                );
            }
            Err(err) => warn!(
                session_id = session,
                peer_id = peer,
                error = %err,
                "Lossless runtime: could not answer the Manifest of a locally aborted TBP \
                 session; retrying on the next Manifest"
            ),
        }
        true
    }

    async fn replay_completed_receiver(
        &mut self,
        session: SessionId,
        frame: &InboundFrame,
    ) -> bool {
        let Some(replay) = self.completed_receivers.get_mut(&session) else {
            return false;
        };
        let Some((_, LosslessSessionControl::SourceDone { round_id, .. })) =
            lossless_session::decode_control(&frame.bytes)
        else {
            return false;
        };
        match replay {
            CompletedReceiverReplay::Plain {
                round_id: replay_round_id,
                route,
                report,
            } => {
                if round_id != *replay_round_id {
                    debug!(
                        session_id = session,
                        round_id,
                        replay_round_id,
                        "Lossless runtime dropped out-of-round replay attempt for a completed plain receiver"
                    );
                    return false;
                }
                control::send_control(
                    &self.processors,
                    control::FrameRoute {
                        session_id: session,
                        tree_id: None,
                        src_ip: route.src_ip,
                        dst_ip: route.dst_ip,
                    },
                    &LosslessSessionControl::Need {
                        round_id,
                        report: report.clone(),
                    },
                )
                .await;
                true
            }
            CompletedReceiverReplay::Fec {
                round_id: replay_round_id,
                route,
                report,
            } => {
                if round_id < *replay_round_id {
                    debug!(
                        session_id = session,
                        round_id,
                        replay_round_id,
                        "Lossless runtime dropped stale replay attempt for a completed FEC receiver"
                    );
                    return false;
                }
                *replay_round_id = round_id;
                control::send_control(
                    &self.processors,
                    control::FrameRoute {
                        session_id: session,
                        tree_id: None,
                        src_ip: route.src_ip,
                        dst_ip: route.dst_ip,
                    },
                    &LosslessSessionControl::Need {
                        round_id,
                        report: report.clone(),
                    },
                )
                .await;
                true
            }
        }
    }

    async fn deliver_live_receiver(
        &self,
        session: SessionId,
        frame: InboundFrame,
        control: bool,
    ) -> LiveDeliveryOutcome {
        let Some(entry) = self.sessions.get(&session) else {
            return LiveDeliveryOutcome::Missing(frame);
        };

        let inbox = if control {
            entry.control_inbox.clone()
        } else if let Some(data_inbox) = &entry.data_inbox {
            data_inbox.clone()
        } else if self.tbp.is_some() {
            debug!(
                session_id = session,
                "Lossless runtime: dropping TBP data frame outside the data-socket fast path."
            );
            return LiveDeliveryOutcome::Delivered;
        } else {
            warn!(
                session_id = session,
                "Lossless runtime: dropping unexpected data frame for sender session."
            );
            return LiveDeliveryOutcome::Delivered;
        };
        match inbox.send(frame).await {
            Ok(()) => LiveDeliveryOutcome::Delivered,
            Err(error) => LiveDeliveryOutcome::Closed(error.0),
        }
    }

    fn derive_cloudcast_config(&self) -> Result<Option<CloudcastRuntimeConfig>, StartError> {
        if !self.config.session_mode.is_cloudcast() {
            return Ok(None);
        }
        let tree_ids = fec_policy::derive_sender_tree_ids(&self.config)?;
        let stripe_tree_ids = derive_cloudcast_stripe_tree_ids(&self.config, &tree_ids);
        let used_tree_ids = cloudcast_used_tree_ids(&stripe_tree_ids);
        Ok(Some(CloudcastRuntimeConfig::new(
            used_tree_ids,
            stripe_tree_ids,
        )))
    }
}

fn normalize_cloudcast_tree_weights(tree_count: usize, configured: &[f64]) -> Vec<f64> {
    if tree_count == 0 {
        return Vec::new();
    }
    if configured.len() != tree_count {
        return vec![1.0; tree_count];
    }
    configured
        .iter()
        .map(|weight| {
            if weight.is_finite() && *weight > 0.0 {
                *weight
            } else {
                1.0
            }
        })
        .collect()
}

fn derive_cloudcast_stripe_tree_ids(config: &LosslessConfig, tree_ids: &[u16]) -> Vec<u16> {
    let explicit = config
        .cloudcast_stripe_tree_ids
        .iter()
        .copied()
        .filter(|tree_id| tree_ids.contains(tree_id))
        .collect::<Vec<_>>();
    if !explicit.is_empty() {
        return explicit;
    }

    let stripe_count = if config.cloudcast_stripes > 0 {
        config.cloudcast_stripes
    } else {
        tree_ids.len()
    };
    quantize_cloudcast_tree_weights(
        tree_ids,
        &normalize_cloudcast_tree_weights(tree_ids.len(), &config.fec_default_tree_weights),
        stripe_count,
    )
}

fn quantize_cloudcast_tree_weights(
    tree_ids: &[u16],
    weights: &[f64],
    stripe_count: usize,
) -> Vec<u16> {
    if tree_ids.is_empty() || stripe_count == 0 {
        return Vec::new();
    }
    let normalized_weights = if weights.len() == tree_ids.len() {
        weights.to_vec()
    } else {
        vec![1.0; tree_ids.len()]
    };
    let total_weight = normalized_weights
        .iter()
        .copied()
        .filter(|weight| weight.is_finite() && *weight > 0.0)
        .sum::<f64>();
    if total_weight <= 0.0 {
        return (0..stripe_count)
            .map(|idx| tree_ids[idx % tree_ids.len()])
            .collect();
    }

    let mut allocations = normalized_weights
        .iter()
        .enumerate()
        .map(|(idx, weight)| {
            let safe_weight = if weight.is_finite() && *weight > 0.0 {
                *weight
            } else {
                0.0
            };
            let exact = safe_weight / total_weight * stripe_count as f64;
            let floor = exact.floor() as usize;
            (idx, floor, exact - floor as f64)
        })
        .collect::<Vec<_>>();
    let assigned = allocations
        .iter()
        .map(|(_, floor, _)| *floor)
        .sum::<usize>();
    let remaining = stripe_count.saturating_sub(assigned);
    allocations.sort_by(|left, right| {
        right
            .2
            .partial_cmp(&left.2)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| tree_ids[left.0].cmp(&tree_ids[right.0]))
    });
    let allocation_count = allocations.len();
    for idx in 0..remaining {
        allocations[idx % allocation_count].1 += 1;
    }
    allocations.sort_by_key(|(idx, _, _)| *idx);

    let mut stripes = Vec::with_capacity(stripe_count);
    for (idx, count, _) in allocations {
        stripes.extend(std::iter::repeat_n(tree_ids[idx], count));
    }
    stripes
}

fn cloudcast_used_tree_ids(stripe_tree_ids: &[u16]) -> Vec<u16> {
    let mut tree_ids = stripe_tree_ids.to_vec();
    tree_ids.sort_unstable();
    tree_ids.dedup();
    tree_ids
}

enum LiveDeliveryOutcome {
    Delivered,
    Closed(InboundFrame),
    Missing(InboundFrame),
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::watch;
    use tokio::time::timeout;

    use nextmini_messages::lossless_session::{self, NeedReport};
    use nextmini_messages::{RouteForwardingMode, RoutingTableEntry};

    use super::*;
    use crate::node::config::LocalConfig;
    use crate::node::packet::Packet;
    use crate::node::session::test_link::{self, Feedback};

    const SOURCE_NODE_ID: usize = 61;
    const RECEIVER_NODE_ID: usize = 62;

    #[tokio::test]
    async fn lossless_source_and_relay_preserve_the_frame_for_the_receiver() {
        use crate::node::header::{Header, TEST_HEADER};
        use crate::node::network::scope::TransportScope;

        let mut processors = ProcessorHandle::new(LocalConfig {
            node_id: 2,
            num_packet_processors: 1,
            channel_backpressure: false,
            ..Default::default()
        });
        processors
            .update_routing_table(vec![RoutingTableEntry {
                route_id: 1,
                src_node_id: 1,
                dst_node_id: 2,
                next_hops: vec![2],
                forward_mode: RouteForwardingMode::Unicast,
            }])
            .await;
        let (message_sender, mut inbox) = mpsc::channel(2);
        processors.connect_lossless_handle(LosslessRuntimeHandle { message_sender });
        processors.sync_workers().await;
        let header = Header {
            kind: 0x88b5,
            ..TEST_HEADER
        };
        let bytes = Bytes::from(lossless_session::encode_block_data(header.label, 1, b"raw"));
        let packet = Packet::from_link(header, TransportScope::Default, bytes.clone());
        processors
            .process_packets(vec![packet.clone(), packet])
            .await;
        for _ in 0..2 {
            let Some(LosslessRuntimeMessage::Deliver { session, frame }) =
                timeout(Duration::from_secs(1), inbox.recv()).await.unwrap()
            else {
                panic!("expected a lossless frame");
            };
            assert_eq!(session, header.label);
            assert_eq!(frame.peer_id, Some(1));
            assert_eq!(frame.bytes, bytes);
            assert_eq!(frame.bytes.as_ptr(), bytes.as_ptr());
        }
    }

    #[tokio::test]
    async fn deliver_frame_falls_back_to_completed_plain_receiver_on_source_done() {
        let (mut runtime, mut packet_rx, route) = test_runtime().await;
        let session_id = 0xA11C_E401;
        let (inbox, inbox_rx) = mpsc::channel(1);
        drop(inbox_rx);
        let (state_sender, _) = watch::channel(SessionState::Running);
        let abort_task = tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(60)).await;
        });

        runtime.sessions.insert(
            session_id,
            SessionEntry {
                entry_gen: 0,
                control_inbox: inbox,
                data_inbox: None,
                state_sender,
                abort_handle: abort_task.abort_handle(),
                tbp_cancel: None,
            },
        );
        runtime.completed_receivers.insert(
            session_id,
            CompletedReceiverReplay::Plain {
                round_id: 0,
                route,
                report: NeedReport::Complete,
            },
        );

        runtime
            .deliver_frame(
                session_id,
                InboundFrame {
                    bytes: lossless_session::encode_control(
                        session_id,
                        &LosslessSessionControl::SourceDone {
                            round_id: 0,
                            per_tree_sent: Vec::new(),
                        },
                    )
                    .into(),
                    peer_id: Some(SOURCE_NODE_ID),
                },
            )
            .await;

        abort_task.abort();
        assert_complete_for_round(&mut packet_rx, 0).await;
        assert_eq!(runtime.drops.count, 0);
    }

    #[tokio::test]
    async fn deliver_frame_replays_fec_complete_for_source_done() {
        let (mut runtime, mut packet_rx, route) = test_runtime().await;
        let session_id = 0xA11C_E402;

        runtime.completed_receivers.insert(
            session_id,
            CompletedReceiverReplay::Fec {
                round_id: 0,
                route,
                report: NeedReport::Complete,
            },
        );

        runtime
            .deliver_frame(
                session_id,
                InboundFrame {
                    bytes: lossless_session::encode_control(
                        session_id,
                        &LosslessSessionControl::SourceDone {
                            round_id: 0,
                            per_tree_sent: Vec::new(),
                        },
                    )
                    .into(),
                    peer_id: Some(SOURCE_NODE_ID),
                },
            )
            .await;
        assert_complete_for_round(&mut packet_rx, 0).await;

        runtime
            .deliver_frame(
                session_id,
                InboundFrame {
                    bytes: lossless_session::encode_control(
                        session_id,
                        &LosslessSessionControl::SourceDone {
                            round_id: 0,
                            per_tree_sent: Vec::new(),
                        },
                    )
                    .into(),
                    peer_id: Some(SOURCE_NODE_ID),
                },
            )
            .await;
        assert_complete_for_round(&mut packet_rx, 0).await;
        assert_eq!(runtime.drops.count, 0);
    }

    #[tokio::test]
    async fn completed_fec_replay_advances_to_future_round_and_rejects_stale_rounds() {
        let (mut runtime, mut packet_rx, route) = test_runtime().await;
        let session_id = 0xA11C_E40B;

        runtime.completed_receivers.insert(
            session_id,
            CompletedReceiverReplay::Fec {
                round_id: 1,
                route,
                report: NeedReport::Complete,
            },
        );

        runtime
            .deliver_frame(
                session_id,
                InboundFrame {
                    bytes: lossless_session::encode_control(
                        session_id,
                        &LosslessSessionControl::SourceDone {
                            round_id: 2,
                            per_tree_sent: Vec::new(),
                        },
                    )
                    .into(),
                    peer_id: Some(SOURCE_NODE_ID),
                },
            )
            .await;
        assert_complete_for_round(&mut packet_rx, 2).await;
        assert_eq!(
            runtime.completed_receivers.get(&session_id),
            Some(&CompletedReceiverReplay::Fec {
                round_id: 2,
                route,
                report: NeedReport::Complete,
            })
        );

        runtime
            .deliver_frame(
                session_id,
                InboundFrame {
                    bytes: lossless_session::encode_control(
                        session_id,
                        &LosslessSessionControl::SourceDone {
                            round_id: 1,
                            per_tree_sent: Vec::new(),
                        },
                    )
                    .into(),
                    peer_id: Some(SOURCE_NODE_ID),
                },
            )
            .await;
        assert!(
            timeout(Duration::from_millis(100), packet_rx.recv())
                .await
                .is_err(),
            "completed FEC replay must reject rounds older than its advanced cache"
        );
        assert_eq!(
            runtime.completed_receivers.get(&session_id),
            Some(&CompletedReceiverReplay::Fec {
                round_id: 2,
                route,
                report: NeedReport::Complete,
            }),
            "stale replay must not change the cached round"
        );

        runtime
            .deliver_frame(
                session_id,
                InboundFrame {
                    bytes: lossless_session::encode_control(
                        session_id,
                        &LosslessSessionControl::SourceDone {
                            round_id: 2,
                            per_tree_sent: Vec::new(),
                        },
                    )
                    .into(),
                    peer_id: Some(SOURCE_NODE_ID),
                },
            )
            .await;
        assert_complete_for_round(&mut packet_rx, 2).await;
        assert_eq!(
            runtime.completed_receivers.get(&session_id),
            Some(&CompletedReceiverReplay::Fec {
                round_id: 2,
                route,
                report: NeedReport::Complete,
            }),
            "equal-round replay must not change the cached round"
        );
    }

    #[tokio::test]
    async fn deliver_frame_replays_completed_receiver_for_the_cached_round_only() {
        let (mut runtime, mut packet_rx, route) = test_runtime().await;
        let session_id = 0xA11C_E40A;

        runtime.completed_receivers.insert(
            session_id,
            CompletedReceiverReplay::Plain {
                round_id: 1,
                route,
                report: NeedReport::Complete,
            },
        );

        runtime
            .deliver_frame(
                session_id,
                InboundFrame {
                    bytes: lossless_session::encode_control(
                        session_id,
                        &LosslessSessionControl::SourceDone {
                            round_id: 0,
                            per_tree_sent: Vec::new(),
                        },
                    )
                    .into(),
                    peer_id: Some(SOURCE_NODE_ID),
                },
            )
            .await;
        assert!(
            timeout(Duration::from_millis(100), packet_rx.recv())
                .await
                .is_err(),
            "stale round replay must be dropped"
        );

        runtime
            .deliver_frame(
                session_id,
                InboundFrame {
                    bytes: lossless_session::encode_control(
                        session_id,
                        &LosslessSessionControl::SourceDone {
                            round_id: 1,
                            per_tree_sent: Vec::new(),
                        },
                    )
                    .into(),
                    peer_id: Some(SOURCE_NODE_ID),
                },
            )
            .await;
        assert_complete_for_round(&mut packet_rx, 1).await;

        runtime
            .deliver_frame(
                session_id,
                InboundFrame {
                    bytes: lossless_session::encode_control(
                        session_id,
                        &LosslessSessionControl::SourceDone {
                            round_id: 2,
                            per_tree_sent: Vec::new(),
                        },
                    )
                    .into(),
                    peer_id: Some(SOURCE_NODE_ID),
                },
            )
            .await;
        assert!(
            timeout(Duration::from_millis(100), packet_rx.recv())
                .await
                .is_err(),
            "future round replay must be dropped"
        );
    }

    #[tokio::test]
    async fn deliver_frame_prefers_live_plain_inbox_over_completed_replay_during_handoff() {
        let (mut runtime, mut packet_rx, route) = test_runtime().await;
        let session_id = 0xA11C_E403;
        let (inbox, mut inbox_rx) = mpsc::channel(1);
        let (state_sender, _) = watch::channel(SessionState::Running);
        let abort_task = tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(60)).await;
        });

        runtime.sessions.insert(
            session_id,
            SessionEntry {
                entry_gen: 0,
                control_inbox: inbox,
                data_inbox: None,
                state_sender,
                abort_handle: abort_task.abort_handle(),
                tbp_cancel: None,
            },
        );
        runtime.completed_receivers.insert(
            session_id,
            CompletedReceiverReplay::Plain {
                round_id: 0,
                route,
                report: NeedReport::Complete,
            },
        );

        runtime
            .deliver_frame(
                session_id,
                InboundFrame {
                    bytes: lossless_session::encode_control(
                        session_id,
                        &LosslessSessionControl::SourceDone {
                            round_id: 0,
                            per_tree_sent: Vec::new(),
                        },
                    )
                    .into(),
                    peer_id: Some(SOURCE_NODE_ID),
                },
            )
            .await;

        abort_task.abort();
        assert!(
            timeout(Duration::from_millis(100), packet_rx.recv())
                .await
                .is_err(),
            "runtime-owned replay must not preempt a live receiver inbox during handoff"
        );
        let delivered = timeout(Duration::from_secs(2), inbox_rx.recv())
            .await
            .expect("timed out waiting for live plain handoff delivery")
            .expect("live plain inbox should receive the duplicate frame");
        assert!(matches!(
            lossless_session::decode_control(&delivered.bytes),
            Some((_, LosslessSessionControl::SourceDone { round_id: 0, .. }))
        ));
    }

    #[tokio::test]
    async fn deliver_frame_prefers_live_fec_inbox_over_completed_replay_during_handoff() {
        let (mut runtime, mut packet_rx, route) = test_runtime().await;
        let session_id = 0xA11C_E404;
        let (inbox, mut inbox_rx) = mpsc::channel(1);
        let (state_sender, _) = watch::channel(SessionState::Running);
        let abort_task = tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(60)).await;
        });

        runtime.sessions.insert(
            session_id,
            SessionEntry {
                entry_gen: 0,
                control_inbox: inbox,
                data_inbox: None,
                state_sender,
                abort_handle: abort_task.abort_handle(),
                tbp_cancel: None,
            },
        );
        runtime.completed_receivers.insert(
            session_id,
            CompletedReceiverReplay::Fec {
                round_id: 0,
                route,
                report: NeedReport::Complete,
            },
        );

        runtime
            .deliver_frame(
                session_id,
                InboundFrame {
                    bytes: lossless_session::encode_control(
                        session_id,
                        &LosslessSessionControl::SourceDone {
                            round_id: 0,
                            per_tree_sent: Vec::new(),
                        },
                    )
                    .into(),
                    peer_id: Some(SOURCE_NODE_ID),
                },
            )
            .await;

        abort_task.abort();
        assert!(
            timeout(Duration::from_millis(100), packet_rx.recv())
                .await
                .is_err(),
            "runtime-owned replay must not preempt a live receiver inbox during handoff"
        );
        let delivered = timeout(Duration::from_secs(2), inbox_rx.recv())
            .await
            .expect("timed out waiting for live FEC handoff delivery")
            .expect("live FEC inbox should receive the duplicate frame");
        assert!(matches!(
            lossless_session::decode_control(&delivered.bytes),
            Some((_, LosslessSessionControl::SourceDone { round_id: 0, .. }))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn unknown_sessions_share_one_warning_per_half_second() {
        let (mut runtime, _packet_rx, _route) = test_runtime().await;
        let (tx, logs) = mpsc::unbounded_channel();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || {
                tx.send(()).unwrap();
                std::io::sink()
            })
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        let frame = |bytes: Vec<u8>| InboundFrame {
            bytes: bytes.into(),
            peer_id: Some(SOURCE_NODE_ID),
        };
        for session in 1..=2_000 {
            let control = lossless_session::encode_control(session, &LosslessSessionControl::Ready);
            let block = lossless_session::encode_block_data(session, 1, b"block");
            runtime.deliver_frame(session, frame(control)).await;
            runtime.deliver_frame(session, frame(block)).await;
        }
        assert_eq!(logs.len(), 1);
        tokio::time::advance(Duration::from_millis(499)).await;
        let mut invalid = lossless_session::encode_block_data(1, 1, b"block");
        invalid[4] = lossless_session::LOSSLESS_SESSION_VERSION - 1;
        runtime.deliver_frame(1, frame(invalid)).await;
        assert_eq!(logs.len(), 1);
        tokio::time::advance(Duration::from_millis(1)).await;
        let block = lossless_session::encode_block_data(2, 1, b"block");
        runtime.deliver_frame(2, frame(block)).await;
        assert_eq!(logs.len(), 2);
        assert_eq!(runtime.drops.count, 4_002);
    }

    #[tokio::test]
    async fn deliver_frame_drops_unsupported_version_and_mismatched_session_before_dispatch() {
        let (mut runtime, _packet_rx, _route) = test_runtime().await;
        let session_id = 0xA11C_E405;
        let (inbox, mut inbox_rx) = mpsc::channel(1);
        let (state_sender, _) = watch::channel(SessionState::Running);
        let abort_task = tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(60)).await;
        });

        runtime.sessions.insert(
            session_id,
            SessionEntry {
                entry_gen: 0,
                control_inbox: inbox,
                data_inbox: None,
                state_sender,
                abort_handle: abort_task.abort_handle(),
                tbp_cancel: None,
            },
        );

        let mut bytes =
            lossless_session::encode_control(session_id, &LosslessSessionControl::Ready);
        bytes[4] = lossless_session::LOSSLESS_SESSION_VERSION - 1;
        let mismatch =
            lossless_session::encode_control(session_id + 1, &LosslessSessionControl::Ready);
        for bytes in [bytes, mismatch] {
            runtime
                .deliver_frame(
                    session_id,
                    InboundFrame {
                        bytes: bytes.into(),
                        peer_id: Some(SOURCE_NODE_ID),
                    },
                )
                .await;
            assert!(inbox_rx.try_recv().is_err());
        }
        abort_task.abort();
    }

    fn tbp_runtime(
        local_node_id: usize,
        enabled: bool,
    ) -> (
        LosslessRuntimeHandle,
        TbpNodeServices,
        mpsc::UnboundedReceiver<crate::node::session::tbp_test_support::SentControl>,
    ) {
        tbp_runtime_with_group_trees(local_node_id, enabled, None)
    }

    fn tbp_runtime_with_group_trees(
        local_node_id: usize,
        enabled: bool,
        group_trees: Option<GroupTreeLookup>,
    ) -> (
        LosslessRuntimeHandle,
        TbpNodeServices,
        mpsc::UnboundedReceiver<crate::node::session::tbp_test_support::SentControl>,
    ) {
        use crate::node::session::tbp_test_support::{RecordingControl, TestEdges, test_services};
        let (control, sent_rx) = RecordingControl::new();
        let services = test_services(local_node_id, control, TestEdges::new(&[2, 3, 4]));
        let mut config = LosslessConfig::default();
        config.tbp.enabled = enabled;
        config.tbp.params.report_period_s = 3600.0;
        config.tbp.params.report_m = 1 << 40;
        let runtime = LosslessRuntimeHandle::with_tbp(
            ProcessorHandle::new(LocalConfig::default()),
            config,
            Some(services.clone()),
            group_trees,
        );
        (runtime, services, sent_rx)
    }

    fn tbp_manifest_frame(session_id: SessionId) -> InboundFrame {
        use crate::node::session::tbp_test_support::{ManifestSpec, control_frame};
        control_frame(
            session_id,
            &LosslessSessionControl::Manifest {
                manifest: ManifestSpec::family(256, 64, 4).build(),
            },
        )
    }

    async fn wait_for(what: &str, mut condition: impl FnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while !condition() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {what}"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    #[tokio::test]
    async fn tbp_manifest_spawns_relay_session_and_session_end_tombstones_it() {
        use crate::node::session::tbp_test_support::{control_frame, next_control};
        // Node 5 is an overlay node but not a receiver in the test manifest.
        let (runtime, services, mut sent_rx) = tbp_runtime(5, true);
        let session_id = 0xC0_0001;
        runtime
            .deliver(session_id, tbp_manifest_frame(session_id))
            .await;

        let first = next_control(&mut sent_rx).await;
        assert!(matches!(
            first.control,
            LosslessSessionControl::TbpReport {
                report_seq: 1,
                receiver: false,
                ..
            }
        ));
        let fast_path = services.registry.get(session_id).expect("relay fast path");
        assert!(!fast_path.is_receiver);

        // Duplicate manifests reach the live relay session instead of spawning another.
        runtime
            .deliver(session_id, tbp_manifest_frame(session_id))
            .await;
        assert!(matches!(
            next_control(&mut sent_rx).await.control,
            LosslessSessionControl::TbpReport { report_seq: 2, .. }
        ));
        assert!(Arc::ptr_eq(
            &fast_path,
            &services.registry.get(session_id).expect("still registered")
        ));

        runtime
            .deliver(
                session_id,
                control_frame(
                    session_id,
                    &LosslessSessionControl::SessionEnd {
                        ctrl_seq: 1,
                        flags: 0,
                    },
                ),
            )
            .await;
        wait_for("relay teardown", || {
            services.registry.get(session_id).is_none()
        })
        .await;
        assert!(services.registry.is_tombstoned(session_id));

        // Late frames for the ended session are dropped silently and counted.
        runtime
            .deliver(session_id, tbp_manifest_frame(session_id))
            .await;
        wait_for("tombstone drop", || {
            services.registry.tombstone_drops() == 1
        })
        .await;
        assert!(services.registry.get(session_id).is_none());
        assert!(
            timeout(Duration::from_millis(50), sent_rx.recv())
                .await
                .is_err(),
            "no relay respawn for a tombstoned session"
        );
    }

    fn tbp_sender_request(tbp: Option<TbpSenderSpec>) -> SenderRequest {
        SenderRequest {
            session: SessionConfig {
                session_id: 0xC0_0010,
                block_size: 256,
            },
            route: TransportRoute {
                src_ip: Ipv4Addr::new(10, 0, 0, 1),
                dst_ip: Ipv4Addr::new(239, 0, 0, 1),
            },
            pacing: None,
            receiver_ids: vec![2, 3, 4],
            total_bytes: 1000,
            source_buffer: Bytes::new(),
            ready_grace_ms: 60_000,
            peer_report_timeout_ms: 1_000,
            tbp,
            use_tbp: None,
            group_id: None,
        }
    }

    fn relay_family() -> TbpSenderSpec {
        TbpSenderSpec {
            directed_edges: vec![],
            family_trees: vec![(0, vec![(1, 2), (2, 3), (2, 4)])],
        }
    }

    #[tokio::test]
    async fn tbp_start_sender_unicasts_the_family_manifest_and_rejects_bad_requests() {
        use crate::node::session::tbp_test_support::next_control;
        let (runtime, _services, mut sent_rx) = tbp_runtime(1, true);
        // only the controller gate: TBP senders never wait for group routes
        runtime.set_controller_topology_ready(true).await;
        let snapshot = runtime.snapshot_for_test().await;
        assert!(snapshot.controller_topology_ready);
        assert!(!snapshot.group_topology_ready);
        let missing = runtime
            .start_sender(tbp_sender_request(None))
            .await
            .unwrap_err();
        assert!(
            matches!(missing, StartError::Preflight(PreflightError::Tbp { .. })),
            "{missing}"
        );

        let handle = runtime
            .start_sender(tbp_sender_request(Some(relay_family())))
            .await
            .expect("TBP sender starts");
        let mut dsts = Vec::new();
        for _ in 0..3 {
            let sent = next_control(&mut sent_rx).await;
            let LosslessSessionControl::Manifest { manifest } = sent.control else {
                panic!("the startup quorum begins with manifests");
            };
            let ext = manifest.tbp.expect("TBP manifest extension");
            assert_eq!(ext.tree_mode, lossless_session::TbpTreeMode::Family);
            assert_eq!(ext.overlay_node_ids, vec![1, 2, 3, 4]);
            assert_eq!(ext.directed_edges, vec![(1, 2), (2, 3), (2, 4)]);
            assert!(manifest.mode.is_fec());
            dsts.push(sent.dst_node);
        }
        dsts.sort_unstable();
        assert_eq!(dsts, vec![2, 3, 4]);
        handle.abort();
    }

    /// A receiver may already wait at a peer that is connected.
    #[tokio::test]
    async fn aborting_a_tbp_sender_before_the_topology_is_ready_tells_the_overlay() {
        use crate::node::session::tbp_test_support::next_control;
        let (runtime, _services, mut sent_rx) = tbp_runtime(1, true);
        let handle = runtime
            .start_sender(tbp_sender_request(Some(relay_family())))
            .await
            .expect("TBP sender starts");
        handle.abort();
        let mut told = Vec::new();
        for _ in 0..3 {
            let sent = next_control(&mut sent_rx).await;
            assert!(matches!(sent.control, LosslessSessionControl::Abort { .. }));
            told.push(sent.dst_node);
        }
        told.sort_unstable();
        assert_eq!(told, vec![2, 3, 4]);
    }

    #[tokio::test]
    async fn tbp_receiver_designated_node_ignores_manifest_without_receiver_session() {
        let (runtime, services, mut sent_rx) = tbp_runtime(3, true);
        let session_id = 0xC0_0002;
        runtime
            .deliver(session_id, tbp_manifest_frame(session_id))
            .await;
        assert!(
            timeout(Duration::from_millis(100), sent_rx.recv())
                .await
                .is_err(),
            "receiver-designated node must wait for start_receiver"
        );
        assert!(services.registry.is_empty());
    }

    #[tokio::test]
    async fn tbp_start_receiver_runs_tbp_session_over_control_sender() {
        use crate::node::session::tbp_test_support::{SOURCE_NODE, control_frame, next_control};
        let (runtime, services, mut sent_rx) = tbp_runtime(3, true);
        let session_id = 0xC0_0003;
        let mut handle = runtime
            .start_receiver(ReceiverRequest {
                session_id,
                route: TransportRoute {
                    src_ip: Ipv4Addr::new(10, 0, 0, 3),
                    dst_ip: Ipv4Addr::new(10, 0, 0, 1),
                },
                local_node_id: 3,
                sink_buffer: None,
                sink_file: None,
                progress: None,
                use_tbp: None,
            })
            .await
            .expect("TBP receiver starts");
        runtime
            .deliver(session_id, tbp_manifest_frame(session_id))
            .await;
        // The receiver's first TbpReport (`receiver: true`) acknowledges the manifest
        let report = next_control(&mut sent_rx).await;
        assert_eq!(report.dst_node, SOURCE_NODE);
        assert!(matches!(
            report.control,
            LosslessSessionControl::TbpReport {
                report_seq: 1,
                receiver: true,
                ..
            }
        ));
        assert!(
            services
                .registry
                .get(session_id)
                .expect("fast path")
                .is_receiver
        );

        runtime
            .deliver(
                session_id,
                control_frame(session_id, &LosslessSessionControl::Abort { reason: 3 }),
            )
            .await;
        assert_eq!(
            timeout(Duration::from_secs(2), handle.wait())
                .await
                .expect("session finished"),
            SessionOutcome::Aborted
        );
        assert!(services.registry.is_tombstoned(session_id));
    }

    #[tokio::test]
    async fn tbp_services_are_ignored_when_tbp_is_disabled() {
        let (runtime, services, mut sent_rx) = tbp_runtime(5, false);
        let session_id = 0xC0_0004;
        runtime
            .deliver(session_id, tbp_manifest_frame(session_id))
            .await;
        assert!(
            timeout(Duration::from_millis(100), sent_rx.recv())
                .await
                .is_err(),
            "ordinary runtime never spawns TBP relays"
        );
        assert!(services.registry.is_empty());
    }

    /// TBP sender request from node 1 to receivers 2, 3, 4 without an explicit spec.
    fn group_sender_request(session_id: SessionId, group_id: Option<u64>) -> SenderRequest {
        SenderRequest {
            session: SessionConfig {
                session_id,
                block_size: 256,
            },
            route: TransportRoute {
                src_ip: Ipv4Addr::new(10, 0, 0, 1),
                dst_ip: Ipv4Addr::new(239, 0, 0, 1),
            },
            pacing: None,
            receiver_ids: vec![2, 3, 4],
            total_bytes: 1000,
            source_buffer: Bytes::new(),
            ready_grace_ms: 60_000,
            peer_report_timeout_ms: 1_000,
            tbp: None,
            use_tbp: None,
            group_id,
        }
    }

    /// Group tree cache with `trees` installed for `(7, node 1)` and a non-arborescence for
    /// `(9, node 1)`.
    fn group_tree_cache() -> GroupTreeLookup {
        Arc::new(|group_id, src_node_id| match (group_id, src_node_id) {
            (7, 1) => Some(vec![GroupTreeEdges {
                tree_id: 3,
                edges: vec![(1, 2), (2, 3), (2, 4)],
            }]),
            // node 3 has two parents
            (9, 1) => Some(vec![GroupTreeEdges {
                tree_id: 0,
                edges: vec![(1, 2), (1, 3), (2, 3), (2, 4)],
            }]),
            _ => None,
        })
    }

    /// A TBP sender without an explicit spec uses the family trees the controller
    /// installed for its group (tree ids kept); a cache miss with several receivers and
    /// invalid cached trees fail preflight with a clear reason, never a silent fallback.
    #[tokio::test]
    async fn tbp_sender_without_a_spec_uses_the_installed_group_trees() {
        use crate::node::session::tbp_test_support::next_control;
        let (runtime, _services, mut sent_rx) =
            tbp_runtime_with_group_trees(1, true, Some(group_tree_cache()));
        runtime.set_controller_topology_ready(true).await;

        let handle = runtime
            .start_sender(group_sender_request(0xC0_0030, Some(7)))
            .await
            .expect("TBP sender starts with the installed trees");
        let sent = next_control(&mut sent_rx).await;
        let LosslessSessionControl::Manifest { manifest } = sent.control else {
            panic!("the startup quorum begins with manifests");
        };
        let ext = manifest.tbp.expect("TBP manifest extension");
        assert_eq!(ext.family_trees.len(), 1);
        assert_eq!(ext.family_trees[0].tree_id, 3);
        assert_eq!(ext.family_trees[0].edges, vec![(1, 2), (2, 3), (2, 4)]);
        assert_eq!(ext.overlay_node_ids, vec![1, 2, 3, 4]);
        handle.abort();

        for group_id in [None, Some(8)] {
            let err = runtime
                .start_sender(group_sender_request(0xC0_0031, group_id))
                .await
                .unwrap_err();
            let StartError::Preflight(PreflightError::Tbp { reason }) = err else {
                panic!("cache miss must fail preflight: {err}");
            };
            assert!(
                reason.contains("needs family trees for 3 receivers"),
                "{reason}"
            );
        }

        let err = runtime
            .start_sender(group_sender_request(0xC0_0032, Some(9)))
            .await
            .unwrap_err();
        let StartError::Preflight(PreflightError::Tbp { reason }) = err else {
            panic!("invalid cached trees must fail preflight: {err}");
        };
        assert!(
            reason.contains("family trees from the routes installed for group 9"),
            "{reason}"
        );
    }

    fn receiver_request(session_id: SessionId, local_node_id: usize) -> ReceiverRequest {
        ReceiverRequest {
            session_id,
            route: TransportRoute {
                src_ip: Ipv4Addr::new(10, 0, 0, 3),
                dst_ip: Ipv4Addr::new(10, 0, 0, 1),
            },
            local_node_id,
            sink_buffer: None,
            sink_file: None,
            progress: None,
            use_tbp: None,
        }
    }

    #[test]
    fn aborted_sessions_expire_and_stay_bounded() {
        let mut aborted = AbortedSessions::default();
        let t0 = Instant::now();
        aborted.record(7, 0x101, AbortOrigin::Remote, t0);
        aborted.record(7, 0x102, AbortOrigin::Local, t0 + Duration::from_secs(1));
        assert_eq!(aborted.reason(7, t0 + Duration::from_secs(59)), Some(0x101));
        assert_eq!(
            aborted.lookup(7, t0 + Duration::from_secs(59)),
            Some((0x101, AbortOrigin::Remote)),
            "the first record wins, origin included"
        );
        assert_eq!(aborted.unanswered_local(7, t0), None);
        assert_eq!(aborted.reason(7, t0 + ABORTED_SESSION_TTL), None);
        assert_eq!(aborted.reason(8, t0), None);
        let t1 = t0 + Duration::from_secs(120);
        for sid in 0..(ABORTED_SESSION_CAPACITY as u64 + 10) {
            aborted.record(sid, 1, AbortOrigin::Local, t1);
        }
        assert_eq!(aborted.order.len(), ABORTED_SESSION_CAPACITY);
        assert_eq!(aborted.reasons.len(), ABORTED_SESSION_CAPACITY);
        assert_eq!(
            aborted.reason(0, t1),
            None,
            "oldest entries are evicted first"
        );
        assert_eq!(
            aborted.reason(ABORTED_SESSION_CAPACITY as u64 + 9, t1),
            Some(1)
        );
    }

    /// An `Abort` for a session that has no task yet (the source gave up on its quorum
    /// before this receiver was posted) is remembered: a later `start_receiver` fails fast.
    #[tokio::test]
    async fn late_abort_makes_a_later_start_receiver_fail_fast() {
        use crate::node::session::tbp_test_support::control_frame;
        let (runtime, services, _sent_rx) = tbp_runtime(3, true);
        let session_id = 0xC0_0020;
        runtime
            .deliver(
                session_id,
                control_frame(session_id, &LosslessSessionControl::Abort { reason: 0x101 }),
            )
            .await;
        let err = runtime
            .start_receiver(receiver_request(session_id, 3))
            .await
            .unwrap_err();
        assert_eq!(
            err,
            StartError::SessionAborted {
                session_id,
                reason: 0x101
            }
        );
        assert!(err.to_string().contains("single-use"), "{err}");
        assert!(services.registry.is_tombstoned(session_id));
        let snapshot = runtime.snapshot_for_test().await;
        assert!(snapshot.live.is_empty());
        assert_eq!(snapshot.aborted, vec![(session_id, 0x101)]);
    }

    /// Cooperative abort of an installed TBP receiver: it tells the source (`Abort` with the
    /// `Cancelled` reason), reports `Aborted`, leaves no live session, and its id is not reusable.
    #[tokio::test]
    async fn aborting_a_tbp_receiver_tells_the_source_and_retires_the_id() {
        use crate::node::session::tbp_test_support::{SOURCE_NODE, next_control, next_non_report};
        let (runtime, services, mut sent_rx) = tbp_runtime(3, true);
        let session_id = 0xC0_0021;
        let mut handle = runtime
            .start_receiver(receiver_request(session_id, 3))
            .await
            .expect("TBP receiver starts");
        runtime
            .deliver(session_id, tbp_manifest_frame(session_id))
            .await;
        assert!(matches!(
            next_control(&mut sent_rx).await.control,
            LosslessSessionControl::TbpReport { receiver: true, .. }
        ));
        wait_for("fast path registered", || {
            services.registry.get(session_id).is_some()
        })
        .await;

        handle.abort();
        assert_eq!(handle.wait().await, SessionOutcome::Aborted);
        let abort = next_non_report(&mut sent_rx).await;
        assert_eq!(abort.dst_node, SOURCE_NODE);
        assert_eq!(
            abort.control,
            LosslessSessionControl::Abort {
                reason: TbpFaultReason::Cancelled.code()
            }
        );
        wait_for("fast path unregistered", || {
            services.registry.get(session_id).is_none()
        })
        .await;
        assert!(services.registry.is_tombstoned(session_id));
        let snapshot = runtime.snapshot_for_test().await;
        assert!(snapshot.live.is_empty(), "{snapshot:?}");
        assert!(matches!(
            runtime
                .start_receiver(receiver_request(session_id, 3))
                .await,
            Err(StartError::SessionAborted { .. })
        ));
    }

    /// Abort a TBP receiver on `local_node_id` before any Manifest reached it, then deliver the
    /// sender's Manifest twice: the first is answered with `Abort { Cancelled }` to the source,
    /// the duplicate is dropped as a tombstone; no relay ever spawns and the id stays retired.
    async fn pre_manifest_abort_answers_the_manifest(local_node_id: usize, session_id: SessionId) {
        use crate::node::session::tbp_test_support::{SOURCE_NODE, next_control};
        let (runtime, services, mut sent_rx) = tbp_runtime(local_node_id, true);
        let mut handle = runtime
            .start_receiver(receiver_request(session_id, local_node_id))
            .await
            .expect("TBP receiver starts");
        handle.abort();
        assert_eq!(handle.wait().await, SessionOutcome::Aborted);
        // retired at once: nothing registered a fast path that could tombstone it later
        assert!(services.registry.is_tombstoned(session_id));
        assert!(
            timeout(Duration::from_millis(50), sent_rx.recv())
                .await
                .is_err(),
            "a receiver without a manifest does not know its source"
        );

        runtime
            .deliver(session_id, tbp_manifest_frame(session_id))
            .await;
        let abort = next_control(&mut sent_rx).await;
        assert_eq!(abort.session_id, session_id);
        assert_eq!(abort.dst_node, SOURCE_NODE);
        assert_eq!(
            abort.control,
            LosslessSessionControl::Abort {
                reason: TbpFaultReason::Cancelled.code()
            }
        );

        runtime
            .deliver(session_id, tbp_manifest_frame(session_id))
            .await;
        wait_for("duplicate manifest dropped as a tombstone", || {
            services.registry.tombstone_drops() == 1
        })
        .await;
        assert!(
            timeout(Duration::from_millis(50), sent_rx.recv())
                .await
                .is_err(),
            "one Abort per locally aborted id"
        );
        assert!(services.registry.get(session_id).is_none(), "no relay");
        assert!(services.registry.is_tombstoned(session_id));
        let snapshot = runtime.snapshot_for_test().await;
        assert!(snapshot.live.is_empty(), "{snapshot:?}");
        assert_eq!(
            snapshot.aborted,
            vec![(session_id, TbpFaultReason::Cancelled.code())]
        );
        assert_eq!(
            runtime
                .start_receiver(receiver_request(session_id, local_node_id))
                .await
                .unwrap_err(),
            StartError::SessionAborted {
                session_id,
                reason: TbpFaultReason::Cancelled.code()
            }
        );
    }

    /// A designated receiver aborted before its Manifest makes the sender fail fast
    /// instead of retrying its Manifest until `ready_grace`.
    #[tokio::test]
    async fn pre_manifest_receiver_abort_answers_the_manifest_with_abort() {
        // node 3 is a designated receiver of the test manifest
        pre_manifest_abort_answers_the_manifest(3, 0xC0_0025).await;
    }

    /// A receiver posted on a relay-only overlay node and aborted before its Manifest is
    /// answered the same way (the sender's quorum waits for that node too) and never turns
    /// into a relay for the cancelled id.
    #[tokio::test]
    async fn pre_manifest_abort_on_a_relay_node_answers_the_manifest_without_spawning_a_relay() {
        // node 5 is an overlay node but not a receiver of the test manifest
        pre_manifest_abort_answers_the_manifest(5, 0xC0_0026).await;
    }

    /// An abort learned from a peer is never answered: that sender has already gone.
    #[tokio::test]
    async fn remote_abort_is_never_answered_on_a_later_manifest() {
        use crate::node::session::tbp_test_support::control_frame;
        let (runtime, services, mut sent_rx) = tbp_runtime(3, true);
        let session_id = 0xC0_0027;
        runtime
            .deliver(
                session_id,
                control_frame(session_id, &LosslessSessionControl::Abort { reason: 0x101 }),
            )
            .await;
        runtime
            .deliver(session_id, tbp_manifest_frame(session_id))
            .await;
        wait_for("manifest dropped as a tombstone", || {
            services.registry.tombstone_drops() == 1
        })
        .await;
        assert!(
            timeout(Duration::from_millis(100), sent_rx.recv())
                .await
                .is_err(),
            "no reply to a remotely aborted session"
        );
        assert!(services.registry.get(session_id).is_none());
        let snapshot = runtime.snapshot_for_test().await;
        assert!(snapshot.live.is_empty(), "{snapshot:?}");
        assert_eq!(snapshot.aborted, vec![(session_id, 0x101)]);
    }

    /// The exit of an aborted session task never removes a newer entry that reuses
    /// its id (ordinary ids may be reused after an abort).
    #[tokio::test]
    async fn stale_session_exit_never_removes_a_newer_entry() {
        let (runtime, _services, _sent_rx) = tbp_runtime(3, false);
        let session_id = 0xC0_0022;
        let old = runtime
            .start_receiver(receiver_request(session_id, 3))
            .await
            .expect("ordinary receiver starts");
        old.abort();
        let mut new = loop {
            match runtime
                .start_receiver(receiver_request(session_id, 3))
                .await
            {
                Ok(handle) => break handle,
                Err(StartError::SessionAlreadyActive { .. }) => {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                Err(err) => panic!("ordinary ids are reusable after an abort: {err}"),
            }
        };
        // the old task has exited (aborted at once) and its exit was processed
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(runtime.snapshot_for_test().await.live, vec![session_id]);
        assert!(
            timeout(Duration::from_millis(50), new.wait())
                .await
                .is_err(),
            "the new session is still running"
        );
        new.abort();
        assert_eq!(new.wait().await, SessionOutcome::Aborted);
    }

    /// `use_tbp`: `Some(false)` runs an ordinary receiver on a TBP node (which rejects TBP
    /// manifests), `Some(true)` fails on a node without TBP.
    #[tokio::test]
    async fn use_tbp_selects_the_session_mode_per_request() {
        let (runtime, services, mut sent_rx) = tbp_runtime(3, true);
        let session_id = 0xC0_0023;
        let mut ordinary = receiver_request(session_id, 3);
        ordinary.use_tbp = Some(false);
        let handle = runtime
            .start_receiver(ordinary)
            .await
            .expect("ordinary receiver on a TBP node");
        runtime
            .deliver(session_id, tbp_manifest_frame(session_id))
            .await;
        assert!(
            timeout(Duration::from_millis(100), sent_rx.recv())
                .await
                .is_err(),
            "an ordinary receiver never answers a TBP manifest"
        );
        assert!(services.registry.get(session_id).is_none());
        handle.abort();

        let (plain, _, _) = tbp_runtime(3, false);
        let mut tbp = receiver_request(0xC0_0024, 3);
        tbp.use_tbp = Some(true);
        assert!(matches!(
            plain.start_receiver(tbp).await,
            Err(StartError::Preflight(PreflightError::Tbp { .. }))
        ));
    }

    async fn test_runtime() -> (LosslessRuntime, Feedback, TransportRoute) {
        let (processors, route, packet_rx) =
            test_link::capture(RECEIVER_NODE_ID, SOURCE_NODE_ID).await;
        let cfg = LocalConfig::default();
        let (message_sender, message_receiver) =
            mpsc::channel(cfg.lossless_runtime_config.runtime_message_capacity);
        (
            LosslessRuntime::new(
                processors,
                cfg.lossless_runtime_config.clone(),
                None,
                None,
                message_sender,
                message_receiver,
            ),
            packet_rx,
            route,
        )
    }

    async fn assert_complete_for_round(packet_rx: &mut Feedback, round_id: u32) {
        assert_eq!(
            test_link::recv_control(packet_rx).await,
            LosslessSessionControl::Need {
                round_id,
                report: NeedReport::Complete,
            }
        );
    }
}
