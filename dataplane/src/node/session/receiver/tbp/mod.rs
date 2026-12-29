//! TBP receiver and relay session tasks.
//!
//! One task per session owns the control inbox. On the first TBP manifest it registers the
//! session's [`SessionFastPath`] (idempotent guard: a duplicate manifest only re-sends a
//! `TbpReport`), spawns the [`decode`] worker (receivers only) and the [`reporter`], and
//! answers `SourceDone` through the `S_k` barrier. Data symbols never reach this task: the
//! data-socket reader feeds the fast path directly.
//!
//! Lifecycle: local completion does not tear anything down. Only `SessionEnd`, `Abort`,
//! a local cancel (which first sends `Abort` to the source), closure of the control inbox, or
//! the orphan GC unregister the fast path (leaving a tombstone), stop the reporter and
//! barrier, and stop the decode worker. The orphan GC never
//! fires for a healthy session while a control route towards its source is alive: after the
//! startup quorum the source sends relays nothing until `SessionEnd`, and a relay whose trees
//! carry no symbols must keep its fast path.

mod decode;
mod reporter;
#[cfg(test)]
mod tests;

use std::fs::File;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use nextmini_messages::lossless_session::{
    self, LosslessSessionControl, LosslessSessionManifest, LosslessSessionMode,
    LosslessSessionTbpExt, NeedReport, TbpTreeMode, block_symbol_packet_len,
};

use crate::node::NodeId;
use crate::node::config::LosslessTbpParams;
use crate::node::session::api::{InboundFrame, SessionId, SessionOutcome};
use crate::node::session::fast_path::{
    DecodeWorkItem, LosslessFastPathRegistry, SessionFastPath, TBP_LEN_BYTES, TbpFaultReason,
    TbpNodeServices,
};
use crate::node::session::plan::BlockPlan;
use crate::node::session::runtime::ReceiverProgress;

use super::sinks::Sinks;

use self::decode::{DecodeWorkerContext, run_decode_worker};
use self::reporter::{TbpReporter, run_reporter};

/// Longest interval between two checks of the tree children's data edges.
const CHILD_EDGE_CHECK_MAX: Duration = Duration::from_millis(100);

/// Lower bound of the receiver-side `SourceDone` dead-link watchdog.
pub(crate) const BARRIER_WATCHDOG_FLOOR: Duration = Duration::from_millis(2000);

/// Receiver dead-link watchdog: `max(4 * max_rtt, 2000 ms)` without `rx_total_symbols` progress.
pub(crate) fn barrier_watchdog(max_rtt: Duration) -> Duration {
    max_rtt.saturating_mul(4).max(BARRIER_WATCHDOG_FLOOR)
}

/// Local sinks of a TBP receiver and the progress it reports.
#[derive(Clone, Default)]
pub(crate) struct TbpReceiverSinks {
    pub(crate) sink_buffer: Option<Arc<Mutex<Vec<u8>>>>,
    pub(crate) sink_file: Option<Arc<Mutex<File>>>,
    pub(crate) progress: Option<Arc<ReceiverProgress>>,
}

impl TbpReceiverSinks {
    fn blocks(&self) -> Sinks {
        let synthetic = self
            .progress
            .as_ref()
            .and_then(|progress| progress.expected_synthetic_bytes);
        Sinks::new(self.sink_buffer.clone(), self.sink_file.clone(), synthetic)
    }
}

/// Role requested for a TBP session task.
pub(crate) enum TbpSessionRole {
    /// Started through `start_receiver`. Serves as a relay if the manifest lists the local
    /// node as an overlay node but not as a receiver.
    Receiver(TbpReceiverSinks),
    /// Spawned by the runtime for a TBP manifest on a relay-only overlay node.
    Relay,
}

/// Counters exported by one TBP session.
#[derive(Debug, Default)]
pub(crate) struct TbpSessionStats {
    pub(crate) decoded_blocks: AtomicU64,
    pub(crate) needs_sent: AtomicU64,
    pub(crate) reports_sent: AtomicU64,
    pub(crate) control_send_errors: AtomicU64,
    /// Peak of `SessionFastPath::queued_decode_bytes`.
    pub(crate) peak_queued_decode_bytes: AtomicU64,
    /// Peak of `SessionFastPath::pinned_rx_bytes`.
    pub(crate) peak_pinned_rx_bytes: AtomicU64,
    /// Why this node could not store the object.
    pub(crate) failure: OnceLock<String>,
}

/// Static configuration of one TBP session task.
pub(crate) struct TbpSessionConfig {
    pub(crate) session_id: SessionId,
    pub(crate) local_node_id: NodeId,
    pub(crate) role: TbpSessionRole,
    pub(crate) params: LosslessTbpParams,
    /// Orphan GC timeout is `2 * peer_report_timeout`: without any control route towards the
    /// source (healthy sessions), or without control frames and symbols (faulted sessions).
    pub(crate) peer_report_timeout: Duration,
    /// Largest known path RTT for the barrier watchdog (zero when unknown).
    pub(crate) max_rtt: Duration,
    pub(crate) services: TbpNodeServices,
    pub(crate) stats: Arc<TbpSessionStats>,
    /// Test hook: extra delay before every block decode attempt.
    pub(crate) decode_delay: Option<Duration>,
    /// Cooperative cancellation (runtime `abort`): an installed session tells the source.
    pub(crate) cancel: CancellationToken,
}

/// Latest `SourceDone` round shared with the decode worker (stale evaluations are skipped).
#[derive(Debug, Default)]
pub(crate) struct RoundTracker {
    /// `round_id + 1` of the latest round, 0 before the first `SourceDone`.
    latest_plus_one: AtomicU64,
}

impl RoundTracker {
    fn latest(&self) -> Option<u32> {
        let value = self.latest_plus_one.load(Ordering::Acquire);
        value.checked_sub(1).map(|round| round as u32)
    }

    fn set(&self, round_id: u32) {
        self.latest_plus_one
            .store(u64::from(round_id) + 1, Ordering::Release);
    }

    fn is_stale(&self, round_id: u32) -> bool {
        u64::from(round_id) + 1 < self.latest_plus_one.load(Ordering::Acquire)
    }
}

/// Run one TBP receiver or relay session until `SessionEnd`, `Abort`, orphan GC, or inbox
/// closure.
pub(crate) async fn run_tbp_session(
    cfg: TbpSessionConfig,
    mut control_rx: mpsc::Receiver<InboundFrame>,
) -> SessionOutcome {
    let mut session = TbpSession::new(cfg);
    session.run(&mut control_rx).await
}

/// Unregisters the fast path and cancels helper tasks even when the session task is aborted.
struct RegistrationGuard {
    registry: Arc<LosslessFastPathRegistry>,
    session_id: SessionId,
    registered: bool,
    shutdown: CancellationToken,
}

impl RegistrationGuard {
    fn release(&mut self) {
        if std::mem::take(&mut self.registered) {
            self.registry.unregister(self.session_id);
        }
        self.shutdown.cancel();
    }
}

impl Drop for RegistrationGuard {
    fn drop(&mut self) {
        self.release();
    }
}

struct Installed {
    manifest: LosslessSessionManifest,
    source_node: NodeId,
    fast_path: Arc<SessionFastPath>,
    /// Identity of the data edge to every tree child at install; a replaced (symbols dropped)
    /// or closed child edge faults the session.
    child_epochs: Vec<(NodeId, u64)>,
    reporter: Arc<TbpReporter>,
    tasks: Vec<JoinHandle<()>>,
}

struct BarrierTask {
    round_id: u32,
    handle: JoinHandle<()>,
}

struct TbpSession {
    cfg: TbpSessionConfig,
    sinks: TbpReceiverSinks,
    installed: Option<Installed>,
    rounds: Arc<RoundTracker>,
    barrier: Option<BarrierTask>,
    guard: RegistrationGuard,
    last_activity_at: Instant,
    last_seen_total: u64,
    /// Since when no control route towards the source exists (healthy installed sessions).
    route_lost_at: Option<Instant>,
    fault_reported: bool,
}

impl TbpSession {
    fn new(cfg: TbpSessionConfig) -> Self {
        let sinks = match &cfg.role {
            TbpSessionRole::Receiver(sinks) => sinks.clone(),
            TbpSessionRole::Relay => TbpReceiverSinks::default(),
        };
        let guard = RegistrationGuard {
            registry: Arc::clone(&cfg.services.registry),
            session_id: cfg.session_id,
            registered: false,
            shutdown: CancellationToken::new(),
        };
        Self {
            cfg,
            sinks,
            installed: None,
            rounds: Arc::new(RoundTracker::default()),
            barrier: None,
            guard,
            last_activity_at: Instant::now(),
            last_seen_total: 0,
            route_lost_at: None,
            fault_reported: false,
        }
    }

    fn is_relay_role(&self) -> bool {
        matches!(self.cfg.role, TbpSessionRole::Relay)
    }

    async fn run(&mut self, control_rx: &mut mpsc::Receiver<InboundFrame>) -> SessionOutcome {
        info!(
            session_id = self.cfg.session_id,
            local_node_id = self.cfg.local_node_id,
            relay = self.is_relay_role(),
            "TBP session started"
        );
        let gc_timeout = self.cfg.peer_report_timeout.saturating_mul(2);
        let mut gc_tick = tokio::time::interval((gc_timeout / 4).max(Duration::from_millis(5)));
        gc_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        gc_tick.tick().await;
        let edge_check = self
            .cfg
            .params
            .report_period()
            .clamp(Duration::from_millis(1), CHILD_EDGE_CHECK_MAX);
        let mut edge_tick = tokio::time::interval(edge_check);
        edge_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        edge_tick.tick().await;

        let cancel = self.cfg.cancel.clone();
        loop {
            let fault_wait = {
                let fast_path = self
                    .installed
                    .as_ref()
                    .map(|installed| Arc::clone(&installed.fast_path));
                async move {
                    match fast_path {
                        Some(fast_path) => fast_path.fault_notify.notified().await,
                        None => std::future::pending().await,
                    }
                }
            };
            tokio::select! {
                biased;
                // before the inbox: an abort through the runtime also closes it
                () = cancel.cancelled() => return self.cancel_session().await,
                frame = control_rx.recv() => {
                    let Some(frame) = frame else {
                        return self
                            .teardown(SessionOutcome::Aborted, "control inbox closed")
                            .await;
                    };
                    self.last_activity_at = Instant::now();
                    if let Some(outcome) = self.handle_control(frame).await {
                        return outcome;
                    }
                }
                _ = fault_wait => {}
                _ = edge_tick.tick() => self.check_child_edges(),
                _ = gc_tick.tick() => {
                    if let Some(outcome) = self.check_orphan(gc_timeout).await {
                        return outcome;
                    }
                }
            }
            self.check_fault();
        }
    }

    async fn handle_control(&mut self, frame: InboundFrame) -> Option<SessionOutcome> {
        let (_, control) = lossless_session::decode_control(&frame.bytes)?;
        match control {
            LosslessSessionControl::Manifest { manifest } => {
                self.on_manifest(manifest, frame.peer_id).await;
                if self.cfg.stats.failure.get().is_some() {
                    return Some(self.teardown(SessionOutcome::Aborted, "sink").await);
                }
            }
            LosslessSessionControl::SourceDone {
                round_id,
                per_tree_sent,
            } => self.on_source_done(round_id, per_tree_sent).await,
            LosslessSessionControl::SessionEnd { ctrl_seq, .. } => {
                let outcome = if self.locally_complete() {
                    SessionOutcome::Completed
                } else {
                    warn!(
                        session_id = self.cfg.session_id,
                        ctrl_seq, "TBP session received SessionEnd before local completion"
                    );
                    SessionOutcome::Aborted
                };
                return Some(self.teardown(outcome, "session_end").await);
            }
            LosslessSessionControl::Abort { reason } => {
                warn!(
                    session_id = self.cfg.session_id,
                    reason, "TBP session aborted by the source"
                );
                return Some(self.teardown(SessionOutcome::Aborted, "abort").await);
            }
            LosslessSessionControl::Ready
            | LosslessSessionControl::Need { .. }
            | LosslessSessionControl::TbpReport { .. }
            | LosslessSessionControl::TreeDescriptor { .. } => {
                debug!(
                    session_id = self.cfg.session_id,
                    peer_id = frame.peer_id,
                    "TBP session ignored control frame not addressed to receivers"
                );
            }
        }
        None
    }

    /// Local cancel: tell the source (its session aborts and tells every other peer), then
    /// tear down.
    async fn cancel_session(&mut self) -> SessionOutcome {
        if let Some(installed) = &self.installed {
            warn!(
                session_id = self.cfg.session_id,
                local_node_id = self.cfg.local_node_id,
                source_node = installed.source_node,
                "TBP session cancelled locally; sending Abort to the source"
            );
            self.send_control(
                installed.source_node,
                &LosslessSessionControl::Abort {
                    reason: TbpFaultReason::Cancelled.code(),
                },
            );
        }
        self.teardown(SessionOutcome::Aborted, "cancelled").await
    }

    /// Whether this node finished its part of the transfer. Runtime-spawned relays are always
    /// done; a requested receiver demoted to relay duty never received the object.
    fn locally_complete(&self) -> bool {
        match &self.installed {
            Some(installed) if installed.fast_path.is_receiver => installed
                .fast_path
                .all_blocks_decoded
                .load(Ordering::Acquire),
            _ => self.is_relay_role(),
        }
    }

    fn send_control(&self, dst_node: NodeId, control: &LosslessSessionControl) -> bool {
        match self
            .cfg
            .services
            .control
            .send_control(self.cfg.session_id, dst_node, control)
        {
            Ok(()) => true,
            Err(err) => {
                self.cfg
                    .stats
                    .control_send_errors
                    .fetch_add(1, Ordering::Relaxed);
                warn!(
                    session_id = self.cfg.session_id,
                    dst_node,
                    error = %err,
                    "TBP session failed to send control frame"
                );
                false
            }
        }
    }

    fn send_need(&self, dst_node: NodeId, round_id: u32, report: NeedReport) {
        if self.send_control(dst_node, &LosslessSessionControl::Need { round_id, report }) {
            self.cfg.stats.needs_sent.fetch_add(1, Ordering::Relaxed);
        }
    }

    async fn on_manifest(&mut self, manifest: LosslessSessionManifest, peer_id: Option<usize>) {
        let session_id = self.cfg.session_id;
        if let Some(installed) = &self.installed {
            if installed.manifest == manifest {
                // Duplicate manifest (re-sent every 250 ms until quorum): re-acknowledge with a
                // fresh report (`receiver: true` is the receiver's acknowledgement).
                installed.reporter.send_now();
            } else {
                warn!(
                    session_id,
                    "TBP session ignored conflicting manifest after install"
                );
            }
            return;
        }

        let Some(ext) = manifest.tbp.as_ref() else {
            warn!(
                session_id,
                "TBP session ignored manifest without TBP extension while TBP is enabled"
            );
            return;
        };
        if let Err(err) = manifest.validate() {
            warn!(session_id, error = ?err, "TBP session rejected invalid manifest");
            return;
        }
        let LosslessSessionMode::Fec(fec) = &manifest.mode else {
            return;
        };
        let Some(source_node) = peer_id else {
            warn!(
                session_id,
                "TBP session ignored manifest without source peer identity"
            );
            return;
        };
        if let Some(root) = ext.family_root()
            && root as NodeId != source_node
        {
            warn!(
                session_id,
                root,
                source_node,
                "TBP session rejected manifest whose family trees are not rooted at the source"
            );
            return;
        }
        let Some(is_receiver) = self.resolve_role(ext) else {
            return;
        };
        let Ok(block_size) = usize::try_from(manifest.block_size) else {
            return;
        };
        let Ok(plan) = BlockPlan::new(manifest.total_bytes, block_size) else {
            return;
        };
        let Ok(geometry) = plan.symbol_geometry(fec.symbols_per_block) else {
            warn!(session_id, "TBP session rejected manifest symbol geometry");
            return;
        };
        if is_receiver {
            let Some(object_len) = plan.total_bytes_usize() else {
                warn!(
                    session_id,
                    total_bytes = manifest.total_bytes,
                    "TBP session rejected manifest that does not fit local address space"
                );
                return;
            };
            if let Err(cause) = self.sinks.blocks().prepare(object_len).await {
                error!(session_id, %cause, "TBP receiver cannot store the object");
                let _ = self.cfg.stats.failure.set(cause);
                let reason = TbpFaultReason::SinkWriteFailed.code();
                self.send_control(source_node, &LosslessSessionControl::Abort { reason });
                return;
            }
        }

        let (decode_tx, decode_rx) = if is_receiver {
            let (tx, rx) = mpsc::unbounded_channel::<DecodeWorkItem>();
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let fast_path = match SessionFastPath::from_manifest(
            session_id,
            self.cfg.local_node_id,
            is_receiver,
            &manifest,
            self.cfg.params.report_threshold(),
            decode_tx,
        ) {
            // generated trees must be rooted at the source that sent the manifest
            Ok(fast_path) => fast_path.with_source_node(source_node),
            Err(err) => {
                warn!(session_id, error = %err, "TBP session could not build fast path");
                return;
            }
        };
        let (fast_path, created) = self
            .cfg
            .services
            .registry
            .register_once(session_id, move || fast_path);
        if !created {
            error!(
                session_id,
                "TBP fast path already registered by another session task; ignoring manifest"
            );
            return;
        }
        self.guard.registered = true;
        self.last_seen_total = 0;

        let mut child_epochs: Vec<(NodeId, u64)> = Vec::new();
        // Family plans are static; Generated plans record their child edges when a descriptor
        // installs them (watched through `SessionFastPath::stale_child_edge`)
        for tree_id in 0..fast_path.tree_slot_count() {
            let Some(plan) = u16::try_from(tree_id)
                .ok()
                .and_then(|tree_id| fast_path.tree_plan(tree_id))
            else {
                continue;
            };
            for &child in &plan.children {
                if child_epochs.iter().any(|(node, _)| *node == child) {
                    continue;
                }
                // a missing child edge already faults the session on the first forward
                if let Some(epoch) = self.cfg.services.edges.edge_epoch(child) {
                    child_epochs.push((child, epoch));
                }
            }
        }

        let mut tasks = Vec::new();
        if let Some(decode_rx) = decode_rx {
            if manifest.total_blocks == 0
                && let Some(progress) = &self.sinks.progress
            {
                progress.mark_object_complete();
            }
            let ctx = DecodeWorkerContext {
                fast_path: Arc::clone(&fast_path),
                plan,
                geometry,
                sinks: self.sinks.clone(),
                control: Arc::clone(&self.cfg.services.control),
                source_node,
                stats: Arc::clone(&self.cfg.stats),
                rounds: Arc::clone(&self.rounds),
                decode_delay: self.cfg.decode_delay,
            };
            tasks.push(tokio::spawn(run_decode_worker(
                ctx,
                decode_rx,
                self.guard.shutdown.child_token(),
            )));
        }

        let frame_bytes = TBP_LEN_BYTES
            + block_symbol_packet_len(geometry.symbol_size(), 0).unwrap_or(geometry.symbol_size());
        let reporter = Arc::new(TbpReporter::new(
            Arc::clone(&fast_path),
            Arc::clone(&self.cfg.services.control),
            Arc::clone(&self.cfg.services.edges),
            source_node,
            permitted_out_edges(ext, self.cfg.local_node_id),
            permitted_in_edges(ext, self.cfg.local_node_id),
            frame_bytes,
            &self.cfg.params,
            Arc::clone(&self.cfg.stats),
        ));
        // The fast path is registered before the first report leaves, so no data frame can
        // precede it; a receiver's `TbpReport { receiver: true }` acknowledges the manifest
        // (no separate `Ready`).
        reporter.send_now();
        tasks.push(tokio::spawn(run_reporter(
            Arc::clone(&reporter),
            self.guard.shutdown.child_token(),
        )));

        info!(
            session_id,
            local_node_id = self.cfg.local_node_id,
            source_node,
            is_receiver,
            tree_mode = ?fast_path.tree_mode,
            total_blocks = manifest.total_blocks,
            tree_slots = fast_path.tree_slot_count(),
            "TBP session installed manifest and registered fast path"
        );
        self.installed = Some(Installed {
            manifest,
            source_node,
            fast_path,
            child_epochs,
            reporter,
            tasks,
        });
    }

    /// Decide whether this node serves as receiver (`Some(true)`), relay (`Some(false)`), or
    /// ignores the manifest (`None`).
    fn resolve_role(&self, ext: &LosslessSessionTbpExt) -> Option<bool> {
        let session_id = self.cfg.session_id;
        let local = u32::try_from(self.cfg.local_node_id).ok()?;
        let in_receivers = ext.receiver_ids.contains(&local);
        let in_overlay = ext.overlay_node_ids.contains(&local);
        match (&self.cfg.role, in_receivers, in_overlay) {
            (TbpSessionRole::Receiver(_), true, _) => Some(true),
            (TbpSessionRole::Receiver(_), false, true) => {
                warn!(
                    session_id,
                    local_node_id = local,
                    "TBP manifest does not list this receiver; serving as relay only"
                );
                Some(false)
            }
            (TbpSessionRole::Relay, false, true) => Some(false),
            (TbpSessionRole::Relay, true, _) => {
                debug!(
                    session_id,
                    local_node_id = local,
                    "TBP relay session ignored manifest for a receiver-designated node"
                );
                None
            }
            (_, false, false) => {
                warn!(
                    session_id,
                    local_node_id = local,
                    "TBP manifest does not include this node in its overlay; ignoring"
                );
                None
            }
        }
    }

    async fn on_source_done(&mut self, round_id: u32, per_tree_sent: Vec<(u16, u64)>) {
        let session_id = self.cfg.session_id;
        let Some(installed) = &self.installed else {
            debug!(
                session_id,
                round_id, "TBP session ignored SourceDone before manifest install"
            );
            return;
        };
        if !installed.fast_path.is_receiver {
            debug!(session_id, round_id, "TBP relay ignored SourceDone");
            return;
        }
        let fast_path = Arc::clone(&installed.fast_path);
        let source_node = installed.source_node;

        if let Some(latest) = self.rounds.latest() {
            if round_id < latest {
                debug!(
                    session_id,
                    round_id, latest, "TBP receiver ignored stale SourceDone"
                );
                return;
            }
            if round_id == latest {
                if self
                    .barrier
                    .as_ref()
                    .is_some_and(|barrier| !barrier.handle.is_finished())
                {
                    debug!(
                        session_id,
                        round_id, "TBP receiver barrier already pending for duplicate SourceDone"
                    );
                    return;
                }
                // The barrier for this round was satisfied before; counts are monotone, so
                // re-evaluate behind any symbols still queued.
                self.evaluate_satisfied_round(&fast_path, source_node, round_id);
                return;
            }
        }

        self.rounds.set(round_id);
        if let Some(previous) = self.barrier.take() {
            previous.handle.abort();
            let _ = previous.handle.await;
            fast_path.barrier_pending.store(false, Ordering::SeqCst);
            debug!(
                session_id,
                previous_round = previous.round_id,
                round_id,
                "TBP receiver superseded a pending SourceDone barrier"
            );
        }
        if fast_path.all_blocks_decoded.load(Ordering::Acquire) {
            self.send_need(source_node, round_id, NeedReport::Complete);
            return;
        }

        let ctx = BarrierContext {
            fast_path,
            round_id,
            per_tree_sent,
            watchdog: barrier_watchdog(self.cfg.max_rtt),
            control: Arc::clone(&self.cfg.services.control),
            source_node,
            stats: Arc::clone(&self.cfg.stats),
            shutdown: self.guard.shutdown.child_token(),
        };
        self.barrier = Some(BarrierTask {
            round_id,
            handle: tokio::spawn(run_source_done_barrier(ctx)),
        });
    }

    fn evaluate_satisfied_round(
        &self,
        fast_path: &SessionFastPath,
        source_node: NodeId,
        round_id: u32,
    ) {
        if fast_path.all_blocks_decoded.load(Ordering::Acquire) {
            self.send_need(source_node, round_id, NeedReport::Complete);
            return;
        }
        if fast_path
            .send_decode(DecodeWorkItem::EvaluateSourceDone { round_id })
            .is_err()
        {
            if fast_path.all_blocks_decoded.load(Ordering::Acquire) {
                self.send_need(source_node, round_id, NeedReport::Complete);
            } else {
                warn!(
                    session_id = self.cfg.session_id,
                    round_id, "TBP receiver decode worker gone while answering SourceDone"
                );
            }
        }
    }

    /// Faults the session when the data edge to a tree child was replaced or closed: the
    /// Family children recorded at manifest install, and the children of every installed
    /// Generated plan as recorded when its descriptor arrived.
    fn check_child_edges(&self) {
        let Some(installed) = &self.installed else {
            return;
        };
        if installed.fast_path.is_faulted() {
            return;
        }
        let edges = &self.cfg.services.edges;
        let stale = installed
            .child_epochs
            .iter()
            .find(|(child, epoch)| edges.edge_epoch(*child) != Some(*epoch))
            .map(|(child, _)| *child)
            .or_else(|| {
                (installed.fast_path.tree_mode == TbpTreeMode::Generated)
                    .then(|| installed.fast_path.stale_child_edge(edges.as_ref()))
                    .flatten()
            });
        if let Some(child) = stale {
            warn!(
                session_id = self.cfg.session_id,
                local_node_id = self.cfg.local_node_id,
                child,
                "TBP child data edge was replaced or closed; queued symbols are lost"
            );
            installed.fast_path.fault(TbpFaultReason::MissingChildEdge);
        }
    }

    fn check_fault(&mut self) {
        let Some(installed) = &self.installed else {
            return;
        };
        if self.fault_reported || !installed.fast_path.is_faulted() {
            return;
        }
        self.fault_reported = true;
        let reason = installed.fast_path.fault_reason();
        error!(
            session_id = self.cfg.session_id,
            local_node_id = self.cfg.local_node_id,
            reason = ?reason,
            rejected_frames = installed.fast_path.rx_rejected_frames.load(Ordering::Relaxed),
            forward_failures = installed.fast_path.forward_failures.load(Ordering::Relaxed),
            "TBP session faulted; reporting Abort to the source"
        );
        let reason = reason.map_or(0, |reason| reason.code());
        self.send_control(
            installed.source_node,
            &LosslessSessionControl::Abort { reason },
        );
    }

    /// Orphan GC ("after control EOF"):
    /// - healthy installed receivers whose own blocks are all decoded: after `gc_timeout`
    ///   without any control frame and without any symbol (`SessionEnd` was lost, e.g. on a
    ///   control edge that was reset or with a source that exited; a stale route may remain),
    ///   ending `Completed`; symbols still arriving keep a receiver that forwards for others;
    /// - other healthy installed sessions (relays get no control frame between the quorum and
    ///   `SessionEnd`): only after no control route towards the source existed for the whole
    ///   `gc_timeout`; otherwise they wait for `SessionEnd`/`Abort`;
    /// - faulted sessions, and relay tasks without an installed manifest: after `gc_timeout`
    ///   without any control frame and without symbol progress.
    async fn check_orphan(&mut self, gc_timeout: Duration) -> Option<SessionOutcome> {
        let now = Instant::now();
        let reason = match &self.installed {
            Some(installed) if !installed.fast_path.is_faulted() => {
                let total = installed.fast_path.rx_total_symbols.load(Ordering::Relaxed);
                if total != self.last_seen_total {
                    self.last_seen_total = total;
                    self.last_activity_at = now;
                }
                let decoded = installed.fast_path.is_receiver
                    && installed
                        .fast_path
                        .all_blocks_decoded
                        .load(Ordering::Acquire);
                if decoded
                    && !self.fault_reported
                    && now.saturating_duration_since(self.last_activity_at) >= gc_timeout
                {
                    "decoded receiver got no control frame and no symbol (SessionEnd lost)"
                } else {
                    if self.cfg.services.control.has_route(installed.source_node) {
                        self.route_lost_at = None;
                        return None;
                    }
                    let lost_at = *self.route_lost_at.get_or_insert(now);
                    if now.saturating_duration_since(lost_at) < gc_timeout {
                        return None;
                    }
                    "no control route towards the source"
                }
            }
            Some(installed) => {
                let total = installed.fast_path.rx_total_symbols.load(Ordering::Relaxed);
                if total != self.last_seen_total {
                    self.last_seen_total = total;
                    self.last_activity_at = now;
                }
                if now.saturating_duration_since(self.last_activity_at) < gc_timeout {
                    return None;
                }
                "faulted session without control frames or symbol progress"
            }
            None => {
                if !self.is_relay_role()
                    || now.saturating_duration_since(self.last_activity_at) < gc_timeout
                {
                    return None;
                }
                "relay without an installed manifest received no control frame"
            }
        };
        warn!(
            session_id = self.cfg.session_id,
            local_node_id = self.cfg.local_node_id,
            timeout_ms = gc_timeout.as_millis() as u64,
            reason,
            "TBP session orphaned; tearing down"
        );
        let outcome = if self.locally_complete() && !self.fault_reported {
            SessionOutcome::Completed
        } else {
            SessionOutcome::Aborted
        };
        Some(self.teardown(outcome, "orphan_gc").await)
    }

    async fn teardown(&mut self, outcome: SessionOutcome, reason: &'static str) -> SessionOutcome {
        self.guard.release();
        if let Some(barrier) = self.barrier.take() {
            barrier.handle.abort();
            let _ = barrier.handle.await;
        }
        if let Some(installed) = self.installed.take() {
            for task in installed.tasks {
                let _ = task.await;
            }
            let fast_path = &installed.fast_path;
            let stats = &self.cfg.stats;
            // final values are what stayed queued when the decode worker stopped
            let queued_decode_bytes = fast_path.queued_decode_bytes.load(Ordering::Relaxed);
            let pinned_rx_bytes = fast_path.pinned_rx_bytes.load(Ordering::Relaxed);
            info!(
                session_id = self.cfg.session_id,
                local_node_id = self.cfg.local_node_id,
                outcome = ?outcome,
                reason,
                rx_total_symbols = fast_path.rx_total_symbols.load(Ordering::Relaxed),
                rejected_frames = fast_path.rx_rejected_frames.load(Ordering::Relaxed),
                queued_decode_bytes,
                peak_queued_decode_bytes = stats
                    .peak_queued_decode_bytes
                    .load(Ordering::Relaxed)
                    .max(queued_decode_bytes),
                pinned_rx_bytes,
                peak_pinned_rx_bytes = stats
                    .peak_pinned_rx_bytes
                    .load(Ordering::Relaxed)
                    .max(pinned_rx_bytes),
                decoded_blocks = self.cfg.stats.decoded_blocks.load(Ordering::Relaxed),
                reports_sent = self.cfg.stats.reports_sent.load(Ordering::Relaxed),
                "TBP session torn down"
            );
        } else {
            info!(
                session_id = self.cfg.session_id,
                outcome = ?outcome,
                reason,
                "TBP session finished before manifest install"
            );
        }
        outcome
    }
}

/// Permitted directed out-edges `δ+(u) ∩ E_directed` of the local node, sorted and unique.
fn permitted_out_edges(ext: &LosslessSessionTbpExt, local_node_id: NodeId) -> Vec<NodeId> {
    let mut out: Vec<NodeId> = ext
        .directed_edges
        .iter()
        .filter(|(src, _)| *src as NodeId == local_node_id)
        .map(|(_, dst)| *dst as NodeId)
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// In-neighbors `{u : (u, local) ∈ E_directed}` of the local node, sorted and unique.
fn permitted_in_edges(ext: &LosslessSessionTbpExt, local_node_id: NodeId) -> Vec<NodeId> {
    let mut sources: Vec<NodeId> = ext
        .directed_edges
        .iter()
        .filter(|(_, dst)| *dst as NodeId == local_node_id)
        .map(|(src, _)| *src as NodeId)
        .collect();
    sources.sort_unstable();
    sources.dedup();
    sources
}

struct BarrierContext {
    fast_path: Arc<SessionFastPath>,
    round_id: u32,
    per_tree_sent: Vec<(u16, u64)>,
    watchdog: Duration,
    control: Arc<dyn crate::node::session::fast_path::TbpControlSender>,
    source_node: NodeId,
    stats: Arc<TbpSessionStats>,
    shutdown: CancellationToken,
}

/// `S_k` barrier: wait until every `rx_tree_counts[k] >= s_k`, then queue
/// `EvaluateSourceDone` behind every symbol counted so far.
async fn run_source_done_barrier(ctx: BarrierContext) {
    let fast_path = &ctx.fast_path;
    let session_id = fast_path.session_id;
    let mut targets = Vec::with_capacity(ctx.per_tree_sent.len());
    for &(tree_id, sent) in &ctx.per_tree_sent {
        if sent == 0 {
            continue;
        }
        if (tree_id as usize) < fast_path.rx_tree_counts.len() && fast_path.is_tree_valid(tree_id) {
            targets.push((tree_id as usize, sent));
        } else {
            warn!(
                session_id,
                round_id = ctx.round_id,
                tree_id,
                sent,
                "TBP SourceDone lists a tree outside the manifest; skipping it in the barrier"
            );
        }
    }

    fast_path.barrier_pending.store(true, Ordering::SeqCst);
    let mut last_total = fast_path.rx_total_symbols.load(Ordering::Relaxed);
    let mut last_progress = Instant::now();
    let satisfied = loop {
        let woken = fast_path.barrier_wakeup.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        // SeqCst pairs with the decode worker's SeqCst store / `barrier_pending` load
        if fast_path.all_blocks_decoded.load(Ordering::SeqCst)
            || targets
                .iter()
                .all(|(tree, sent)| fast_path.rx_tree_counts[*tree].load(Ordering::SeqCst) >= *sent)
        {
            break true;
        }
        let now = Instant::now();
        let total = fast_path.rx_total_symbols.load(Ordering::Relaxed);
        if total != last_total {
            last_total = total;
            last_progress = now;
        }
        let deadline = last_progress + ctx.watchdog;
        if now >= deadline {
            break false;
        }
        tokio::select! {
            biased;
            _ = ctx.shutdown.cancelled() => {
                fast_path.barrier_pending.store(false, Ordering::SeqCst);
                return;
            }
            _ = &mut woken => {}
            _ = tokio::time::sleep_until(deadline) => {}
        }
    };
    fast_path.barrier_pending.store(false, Ordering::SeqCst);
    if !satisfied {
        warn!(
            session_id,
            round_id = ctx.round_id,
            watchdog_ms = ctx.watchdog.as_millis() as u64,
            "TBP SourceDone barrier watchdog expired without symbol progress; evaluating now"
        );
    }
    if fast_path
        .send_decode(DecodeWorkItem::EvaluateSourceDone {
            round_id: ctx.round_id,
        })
        .is_ok()
    {
        return;
    }
    if fast_path.all_blocks_decoded.load(Ordering::SeqCst) {
        let need = LosslessSessionControl::Need {
            round_id: ctx.round_id,
            report: NeedReport::Complete,
        };
        match ctx.control.send_control(session_id, ctx.source_node, &need) {
            Ok(()) => {
                ctx.stats.needs_sent.fetch_add(1, Ordering::Relaxed);
            }
            Err(err) => {
                ctx.stats
                    .control_send_errors
                    .fetch_add(1, Ordering::Relaxed);
                warn!(session_id, error = %err, "TBP receiver failed to send Complete Need");
            }
        }
    } else {
        warn!(
            session_id,
            round_id = ctx.round_id,
            "TBP receiver decode worker gone before SourceDone evaluation"
        );
    }
}
