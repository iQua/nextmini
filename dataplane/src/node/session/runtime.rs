//! Background runtime that owns lossless sender and receiver session tasks.

use std::fs::File;
use std::net::Ipv4Addr;
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use ahash::AHashMap;
use bytes::Bytes;
use tokio::sync::{Mutex, mpsc, oneshot, watch};
use tracing::{debug, info, warn};

use nextmini_messages::TokenBucketSpec;
use nextmini_messages::lossless_session::{self, LosslessSessionControl, LosslessSessionManifest};

use crate::node::config::LosslessConfig;
use crate::node::network::framing::Drops;
use crate::node::processor::ProcessorHandle;
use crate::node::session::api::{
    CompletedReceiverReplay, InboundFrame, LosslessRuntimeMessage, LosslessSessionHandle,
    SessionId, SessionOutcome, SessionState, StartError,
};
pub use crate::node::session::fec_policy::PreflightError;
use crate::node::session::plan::BlockPlan;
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
}

/// Shared receiver-side progress markers exported to integration harnesses.
#[derive(Debug, Default)]
pub struct ReceiverProgress {
    first_payload_unit_at: OnceLock<Instant>,
    object_complete_at: OnceLock<Instant>,
    #[cfg(feature = "python-extension")]
    object_ready: tokio::sync::Notify,
    #[cfg(feature = "python-extension")]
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

    #[cfg(all(test, feature = "python-extension"))]
    pub(crate) fn for_synthetic_payload(size: u64) -> Self {
        Self {
            expected_synthetic_bytes: Some(size),
            ..Self::default()
        }
    }

    #[cfg(all(test, feature = "python-extension"))]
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

struct SessionEntry {
    control_inbox: mpsc::Sender<InboundFrame>,
    data_inbox: Option<mpsc::Sender<InboundFrame>>,
    state_sender: watch::Sender<SessionState>,
    abort_handle: tokio::task::AbortHandle,
}

impl LosslessRuntimeHandle {
    /// Spawn a new runtime actor bound to the provided processor handle.
    pub fn new(processors: ProcessorHandle, config: LosslessConfig) -> Self {
        let (message_sender, message_receiver) = mpsc::channel(config.runtime_message_capacity);
        let runtime =
            LosslessRuntime::new(processors, config, message_sender.clone(), message_receiver);

        tokio::spawn(async move {
            let mut runtime = runtime;
            runtime.run().await;
        });

        Self { message_sender }
    }

    /// Start a sender task after deriving and validating its manifest.
    #[allow(dead_code, reason = "packet session API kept for integration tests")]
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
    #[allow(dead_code, reason = "packet session API kept for integration tests")]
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

    /// Deliver one already-decoded frame to a running session task.
    pub async fn deliver(&self, session: SessionId, frame: InboundFrame) {
        let _ = self
            .message_sender
            .send(LosslessRuntimeMessage::Deliver { session, frame })
            .await;
    }

    /// Update the topology-ready gate shared by newly spawned senders.
    pub async fn set_topology_ready(&self, ready: bool) {
        let _ = self
            .message_sender
            .send(LosslessRuntimeMessage::SetTopologyReady { ready })
            .await;
    }
}

/// Background actor that owns live sender and receiver tasks.
struct LosslessRuntime {
    processors: ProcessorHandle,
    config: LosslessConfig,
    sessions: AHashMap<SessionId, SessionEntry>,
    completed_receivers: AHashMap<SessionId, CompletedReceiverReplay>,
    drops: Drops,
    topology_ready_sender: watch::Sender<bool>,
    topology_ready: bool,
    message_sender: mpsc::Sender<LosslessRuntimeMessage>,
    message_receiver: mpsc::Receiver<LosslessRuntimeMessage>,
}

impl LosslessRuntime {
    /// Build a new runtime actor with an initially closed topology gate.
    fn new(
        processors: ProcessorHandle,
        config: LosslessConfig,
        message_sender: mpsc::Sender<LosslessRuntimeMessage>,
        message_receiver: mpsc::Receiver<LosslessRuntimeMessage>,
    ) -> Self {
        let (topology_ready_sender, _) = watch::channel(false);

        Self {
            processors,
            config,
            sessions: AHashMap::default(),
            completed_receivers: AHashMap::default(),
            drops: Drops::default(),
            topology_ready_sender,
            topology_ready: false,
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
                    outcome,
                } => {
                    self.finish_session(session_id, outcome);
                }
                LosslessRuntimeMessage::SetTopologyReady { ready } => {
                    self.set_topology_ready(ready);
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

    fn abort_session(&mut self, session_id: SessionId) {
        if let Some(entry) = self.sessions.remove(&session_id) {
            entry.abort_handle.abort();
            let _ = entry
                .state_sender
                .send(SessionState::Finished(Ok(SessionOutcome::Aborted)));
        }
        self.completed_receivers.remove(&session_id);
    }

    fn finish_session(&mut self, session_id: SessionId, outcome: Result<SessionOutcome, String>) {
        let keep_completed_replay = matches!(outcome, Ok(SessionOutcome::Completed));
        if let Some(entry) = self.sessions.remove(&session_id) {
            let _ = entry.state_sender.send(SessionState::Finished(outcome));
        }
        if !keep_completed_replay {
            self.completed_receivers.remove(&session_id);
        }
    }

    /// Derive sender state, allocate an ingress channel, and spawn the sender task.
    fn start_sender_session(
        &mut self,
        req: SenderRequest,
    ) -> Result<LosslessSessionHandle, StartError> {
        let session = req.session;
        let sid = session.session_id;
        if self.sessions.contains_key(&sid) {
            return Err(StartError::SessionAlreadyActive { session_id: sid });
        }
        self.completed_receivers.remove(&sid);

        let cloudcast = self.derive_cloudcast_config()?;
        let policy = if cloudcast.is_some() {
            fec_policy::SenderPolicy {
                mode: lossless_session::LosslessSessionMode::Plain,
            }
        } else {
            fec_policy::derive_sender_policy(&self.config)?
        };
        let block_size = fec_policy::validate_block_size(session.block_size, &policy.mode)?;
        let plan = BlockPlan::new(req.total_bytes, session.block_size).map_err(|_| {
            PreflightError::InvalidBlockSize {
                value: session.block_size,
            }
        })?;
        let manifest = LosslessSessionManifest {
            block_size,
            total_bytes: req.total_bytes,
            total_blocks: plan.total_blocks(),
            mode: policy.mode,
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
        if !self.topology_ready {
            cfg.topology_ready = Some(self.topology_ready_sender.subscribe());
        }

        let processors = self.processors.clone();
        let (control_inbox, control_inbox_receiver) =
            mpsc::channel(self.config.session_control_inbox_capacity);
        let (state_sender, state_receiver) = watch::channel(SessionState::Running);

        let task = tokio::spawn(sender::run(cfg, control_inbox_receiver, processors));
        let abort_handle = task.abort_handle();
        let message_sender = self.message_sender.clone();
        info!(
            session_id = sid,
            topology_ready = self.topology_ready,
            "Lossless runtime started sender session task"
        );
        tokio::spawn(async move {
            let outcome = match task.await {
                Ok(outcome) => Ok(outcome),
                Err(_) => Ok(SessionOutcome::Aborted),
            };
            let _ = message_sender
                .send(LosslessRuntimeMessage::SessionExited {
                    session_id: sid,
                    outcome,
                })
                .await;
        });

        self.sessions.insert(
            sid,
            SessionEntry {
                control_inbox,
                data_inbox: None,
                state_sender,
                abort_handle,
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
        if self.sessions.contains_key(&sid) {
            return Err(StartError::SessionAlreadyActive { session_id: sid });
        }
        self.completed_receivers.remove(&sid);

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
        let task = tokio::spawn(receiver::run_with_runtime(
            cfg,
            control_inbox_receiver,
            data_inbox_receiver,
            processors,
            Some(message_sender.clone()),
        ));
        let abort_handle = task.abort_handle();
        info!(
            session_id = sid,
            local_node_id, "Lossless runtime started receiver session task"
        );
        tokio::spawn(async move {
            let outcome = match task.await {
                Ok(Ok(())) => Ok(SessionOutcome::Completed),
                Ok(Err(cause)) => {
                    warn!(session_id = sid, local_node_id, %cause, "Lossless receiver failed");
                    Err(format!("receiver session {sid}: {cause}"))
                }
                Err(_) => Ok(SessionOutcome::Aborted),
            };
            let _ = message_sender
                .send(LosslessRuntimeMessage::SessionExited {
                    session_id: sid,
                    outcome,
                })
                .await;
        });

        self.sessions.insert(
            sid,
            SessionEntry {
                control_inbox,
                data_inbox: Some(data_inbox),
                state_sender,
                abort_handle,
            },
        );

        Ok(LosslessSessionHandle::new(
            sid,
            state_receiver,
            self.message_sender.clone(),
        ))
    }

    /// Publish the current topology-ready state to newly waiting senders.
    fn set_topology_ready(&mut self, ready: bool) {
        self.topology_ready = ready;
        info!(ready, "Lossless runtime updated topology-ready gate");
        let _ = self.topology_ready_sender.send(ready);
    }

    async fn replay_completed_receiver(
        &mut self,
        session: SessionId,
        frame: &InboundFrame,
    ) -> bool {
        let Some(replay) = self.completed_receivers.get_mut(&session) else {
            return false;
        };
        let Some((_, LosslessSessionControl::SourceDone { round_id })) =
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

pub(crate) fn derive_cloudcast_stripe_tree_ids(
    config: &LosslessConfig,
    tree_ids: &[u16],
) -> Vec<u16> {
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

pub(crate) fn cloudcast_used_tree_ids(stripe_tree_ids: &[u16]) -> Vec<u16> {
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

    #[tokio::test(start_paused = true)]
    async fn late_data_cannot_block_receiver_completion_or_replay() {
        let (mut runtime, mut packet_rx, route) = test_runtime().await;
        runtime.config.session_inbox_capacity = 1;
        runtime.config.session_control_inbox_capacity = 1;
        let session = 42;
        let mut receiver = runtime
            .start_receiver_session(ReceiverRequest {
                session_id: session,
                route,
                local_node_id: RECEIVER_NODE_ID,
                sink_buffer: None,
                sink_file: None,
                progress: None,
            })
            .unwrap();
        let frame = |bytes: Vec<u8>| InboundFrame {
            bytes: bytes.into(),
            peer_id: Some(SOURCE_NODE_ID),
        };
        let manifest = LosslessSessionManifest {
            block_size: 8,
            total_bytes: 8,
            total_blocks: 1,
            mode: lossless_session::LosslessSessionMode::Plain,
        };
        let control = |msg| frame(lossless_session::encode_control(session, &msg));
        let block = frame(lossless_session::encode_block_data(session, 0, b"abcdefgh"));
        let done = control(LosslessSessionControl::SourceDone { round_id: 0 });
        runtime
            .deliver_frame(
                session,
                control(LosslessSessionControl::Manifest { manifest }),
            )
            .await;
        assert_eq!(
            test_link::recv_control(&mut packet_rx).await,
            LosslessSessionControl::Ready
        );
        runtime.deliver_frame(session, block.clone()).await;
        runtime.deliver_frame(session, done.clone()).await;
        assert_complete_for_round(&mut packet_rx, 0).await;

        // Hold the runtime until the passive receiver finishes. Two late deliveries
        // precede registration, so the second cannot fit in the one-slot inbox.
        let handle = LosslessRuntimeHandle {
            message_sender: runtime.message_sender.clone(),
        };
        handle.deliver(session, block.clone()).await;
        handle.deliver(session, block).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(runtime.message_receiver.len(), 3);

        // The runtime will see this request after registration but before exit.
        handle.deliver(session, done.clone()).await;
        let task = tokio::spawn(async move { runtime.run().await });
        let outcome = timeout(Duration::from_millis(500), receiver.wait())
            .await
            .expect("late data blocked the completion acknowledgment");
        assert_eq!(outcome, SessionOutcome::Completed);
        assert_complete_for_round(&mut packet_rx, 0).await;

        handle.deliver(session, done).await;
        assert_complete_for_round(&mut packet_rx, 0).await;
        task.abort();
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
                control_inbox: inbox,
                data_inbox: None,
                state_sender,
                abort_handle: abort_task.abort_handle(),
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
                        &LosslessSessionControl::SourceDone { round_id: 0 },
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
                        &LosslessSessionControl::SourceDone { round_id: 0 },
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
                        &LosslessSessionControl::SourceDone { round_id: 0 },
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
                        &LosslessSessionControl::SourceDone { round_id: 2 },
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
                        &LosslessSessionControl::SourceDone { round_id: 1 },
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
                        &LosslessSessionControl::SourceDone { round_id: 2 },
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
                        &LosslessSessionControl::SourceDone { round_id: 0 },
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
                        &LosslessSessionControl::SourceDone { round_id: 1 },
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
                        &LosslessSessionControl::SourceDone { round_id: 2 },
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
                control_inbox: inbox,
                data_inbox: None,
                state_sender,
                abort_handle: abort_task.abort_handle(),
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
                        &LosslessSessionControl::SourceDone { round_id: 0 },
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
            Some((_, LosslessSessionControl::SourceDone { round_id: 0 }))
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
                control_inbox: inbox,
                data_inbox: None,
                state_sender,
                abort_handle: abort_task.abort_handle(),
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
                        &LosslessSessionControl::SourceDone { round_id: 0 },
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
            Some((_, LosslessSessionControl::SourceDone { round_id: 0 }))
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
                control_inbox: inbox,
                data_inbox: None,
                state_sender,
                abort_handle: abort_task.abort_handle(),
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
