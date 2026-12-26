//! Receiver task for block-first lossless sessions.
//!
//! The receiver accepts a manifest, records completed plain blocks locally, and
//! optionally accumulates FEC symbols until a block can be decoded. After
//! `SourceDone(round_id)`, plain mode emits end-of-round `Need` feedback while
//! FEC mode emits one aggregate `Need` describing either completion or the
//! remaining per-block deficits for the next retransmit round.

mod cloudcast;
mod fec;
mod plain;

use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::ops::Bound::{Excluded, Unbounded};
use std::os::unix::fs::FileExt;

use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tracing::{debug, info, warn};

use nextmini_messages::lossless_session::{
    self, LosslessSessionControl, LosslessSessionManifest, LosslessSessionMode, MissingBlockRange,
    NeedReport,
};

use crate::node::processor::ProcessorHandle;
use crate::node::session::api::{CompletedReceiverReplay, InboundFrame, LosslessRuntimeMessage};
use crate::node::session::api::{SessionId, ValidatedFrame};
use crate::node::session::control;
use crate::node::session::plan::BlockPlan;
use crate::node::session::runtime::{ReceiverConfig, TransportRoute};
use crate::node::session::timing;

use self::cloudcast::CloudcastReceiver;
use self::fec::FecReceiver;
use self::plain::PlainReceiver;

/// Run one receiver session until the transfer is complete or the channel closes.
#[allow(dead_code)]
pub async fn run(
    cfg: ReceiverConfig,
    data_rx: mpsc::Receiver<InboundFrame>,
    processors: ProcessorHandle,
) -> Result<(), String> {
    let (_control_tx, control_rx) = mpsc::channel(1);
    run_with_runtime(cfg, control_rx, data_rx, processors, None).await
}

pub(super) async fn run_with_runtime(
    cfg: ReceiverConfig,
    mut control_rx: mpsc::Receiver<InboundFrame>,
    mut data_rx: mpsc::Receiver<InboundFrame>,
    processors: ProcessorHandle,
    runtime_sender: Option<mpsc::Sender<LosslessRuntimeMessage>>,
) -> Result<(), String> {
    let mut receiver = SessionReceiver::new(cfg, processors);
    receiver
        .run(&mut control_rx, &mut data_rx, runtime_sender)
        .await
}

/// Stateful receiver loop shared by plain and FEC transfer modes.
struct SessionReceiver {
    shared: ReceiverShared,
    mode: Option<ReceiverMode>,
    lifecycle: ReceiverLifecycle,
    passive_complete_deadline: Option<Instant>,
    pending_control_frames: VecDeque<InboundFrame>,
    invalid_frames: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReceiverLifecycle {
    Active,
    PassiveComplete,
    SessionFinished,
}

/// Receiver state that is truly common across plain and FEC modes.
pub(super) struct ReceiverShared {
    pub(super) session_id: SessionId,
    pub(super) route: TransportRoute,
    pub(super) local_node_id: usize,
    pub(super) cfg: ReceiverConfig,
    pub(super) processors: ProcessorHandle,
    pub(super) manifest: Option<LosslessSessionManifest>,
    pub(super) plan: Option<BlockPlan>,
    pub(super) complete_blocks: BTreeSet<u64>,
}

/// Concrete receiver mode selected after the manifest is installed.
enum ReceiverMode {
    Plain(PlainReceiver),
    Cloudcast(CloudcastReceiver),
    Fec(FecReceiver),
}

impl SessionReceiver {
    /// Build receiver state for one lossless session.
    fn new(cfg: ReceiverConfig, processors: ProcessorHandle) -> Self {
        Self {
            shared: ReceiverShared {
                session_id: cfg.session_id,
                route: cfg.route,
                local_node_id: cfg.local_node_id,
                cfg,
                processors,
                manifest: None,
                plan: None,
                complete_blocks: BTreeSet::new(),
            },
            mode: None,
            lifecycle: ReceiverLifecycle::Active,
            passive_complete_deadline: None,
            pending_control_frames: VecDeque::new(),
            invalid_frames: 0,
        }
    }

    /// Execute the receiver loop until the object is complete.
    async fn run(
        &mut self,
        control_rx: &mut mpsc::Receiver<InboundFrame>,
        data_rx: &mut mpsc::Receiver<InboundFrame>,
        runtime_sender: Option<mpsc::Sender<LosslessRuntimeMessage>>,
    ) -> Result<(), String> {
        info!(
            session_id = self.shared.session_id,
            "Lossless receiver started"
        );

        loop {
            let Some(frame) = self.next_frame(control_rx, data_rx).await else {
                break;
            };

            self.handle_frame(frame).await?;

            if self.reported_complete() {
                self.enter_passive_complete();
            }
        }

        if self.reported_complete() {
            self.shared.log_payload_phase_throughput();
            self.register_completed_replay(runtime_sender).await;
        }

        debug!(
            session_id = self.shared.session_id,
            complete = self.reported_complete(),
            lifecycle = ?self.lifecycle,
            invalid_frames = self.invalid_frames,
            "Lossless receiver finished"
        );
        Ok(())
    }

    async fn next_frame(
        &mut self,
        control_rx: &mut mpsc::Receiver<InboundFrame>,
        data_rx: &mut mpsc::Receiver<InboundFrame>,
    ) -> Option<InboundFrame> {
        if let Some(frame) = self.pending_control_frames.pop_front() {
            return Some(
                self.defer_source_done_behind_ready_data(frame, data_rx)
                    .await,
            );
        }

        if let Ok(frame) = control_rx.try_recv() {
            let frame = self.coalesce_control_frame(frame, control_rx);
            return Some(
                self.defer_source_done_behind_ready_data(frame, data_rx)
                    .await,
            );
        }

        let maybe_frame = if self.is_passive_complete() {
            let passive_deadline = self.passive_complete_deadline();
            if passive_deadline <= Instant::now() {
                self.finish_session("session_finish_timeout");
                return None;
            }
            tokio::select! {
                biased;
                maybe_frame = control_rx.recv() => maybe_frame
                    .map(|frame| self.coalesce_control_frame(frame, control_rx)),
                maybe_frame = data_rx.recv() => maybe_frame,
                _ = tokio::time::sleep_until(passive_deadline) => {
                    self.finish_session("session_finish_timeout");
                    return None;
                }
            }
        } else {
            tokio::select! {
                biased;
                maybe_frame = control_rx.recv() => maybe_frame
                    .map(|frame| self.coalesce_control_frame(frame, control_rx)),
                maybe_frame = data_rx.recv() => maybe_frame,
            }
        };

        if maybe_frame.is_none() {
            self.finish_session("receiver_channel_closed");
        }
        Some(
            self.defer_source_done_behind_ready_data(maybe_frame?, data_rx)
                .await,
        )
    }

    fn coalesce_control_frame(
        &mut self,
        mut frame: InboundFrame,
        control_rx: &mut mpsc::Receiver<InboundFrame>,
    ) -> InboundFrame {
        let mut newest_round = source_done_round(&frame);
        while let Ok(next) = control_rx.try_recv() {
            match (newest_round, source_done_round(&next)) {
                (Some(current_round), Some(next_round)) => {
                    if next_round >= current_round {
                        frame = next;
                        newest_round = Some(next_round);
                    }
                }
                _ => self.pending_control_frames.push_back(next),
            }
        }
        frame
    }

    async fn defer_source_done_behind_ready_data(
        &mut self,
        frame: InboundFrame,
        data_rx: &mut mpsc::Receiver<InboundFrame>,
    ) -> InboundFrame {
        if source_done_round(&frame).is_none() {
            return frame;
        }

        if let Ok(data_frame) = data_rx.try_recv() {
            self.pending_control_frames.push_front(frame);
            return data_frame;
        }
        frame
    }

    fn reported_complete(&self) -> bool {
        match self.mode.as_ref() {
            Some(ReceiverMode::Plain(mode)) => mode.is_complete(),
            Some(ReceiverMode::Cloudcast(mode)) => mode.is_complete(),
            Some(ReceiverMode::Fec(mode)) => mode.is_complete(),
            None => false,
        }
    }

    #[cfg(test)]
    fn is_complete(&self) -> bool {
        self.reported_complete()
    }

    fn object_complete(&self) -> bool {
        self.shared.has_all_blocks()
    }

    fn is_passive_complete(&self) -> bool {
        self.lifecycle == ReceiverLifecycle::PassiveComplete
    }

    fn finish_session(&mut self, reason: &'static str) {
        self.lifecycle = ReceiverLifecycle::SessionFinished;
        self.passive_complete_deadline = None;
        debug!(
            session_id = self.shared.session_id,
            reason,
            object_complete = self.object_complete(),
            "Lossless receiver entered session-finished state"
        );
    }

    fn enter_passive_complete(&mut self) {
        if self.lifecycle == ReceiverLifecycle::PassiveComplete {
            return;
        }
        self.shared.mark_object_complete();
        self.lifecycle = ReceiverLifecycle::PassiveComplete;
        self.passive_complete_deadline = Some(self.compute_passive_complete_deadline());
        debug!(
            session_id = self.shared.session_id,
            object_complete = self.object_complete(),
            "Lossless receiver entered passive-complete state"
        );
    }

    fn passive_complete_deadline(&mut self) -> Instant {
        if let Some(deadline) = self.passive_complete_deadline {
            return deadline;
        }
        let deadline = self.compute_passive_complete_deadline();
        self.passive_complete_deadline = Some(deadline);
        deadline
    }

    fn compute_passive_complete_deadline(&self) -> Instant {
        Instant::now()
            + timing::session_finish_timeout_for(tokio::time::Duration::from_millis(
                self.shared.cfg.peer_report_timeout_ms,
            ))
    }

    async fn handle_frame(&mut self, frame: InboundFrame) -> Result<(), String> {
        let Some(frame) = frame.validate(self.shared.manifest.as_ref()) else {
            self.invalid_frames = self.invalid_frames.saturating_add(1);
            return Ok(());
        };
        match frame {
            ValidatedFrame::Control(LosslessSessionControl::Manifest { manifest }) => {
                self.install_manifest(manifest).await?;
            }
            ValidatedFrame::Control(LosslessSessionControl::SourceDone { round_id }) => {
                match &mut self.mode {
                    Some(ReceiverMode::Plain(mode)) => {
                        mode.handle_source_done(&self.shared, round_id).await
                    }
                    Some(ReceiverMode::Cloudcast(mode)) => {
                        mode.handle_source_done(&self.shared, round_id).await
                    }
                    Some(ReceiverMode::Fec(mode)) => {
                        mode.handle_source_done(&self.shared, round_id).await
                    }
                    None => {}
                }
            }
            ValidatedFrame::Control(_) => {}
            ValidatedFrame::Data(block_id, payload) => {
                if self.shared.complete_blocks.contains(&block_id) {
                    return Ok(());
                }
                self.shared.mark_first_payload_unit();
                self.shared.write_block(block_id, payload).await?;
                if let Some(ReceiverMode::Cloudcast(mode)) = &mut self.mode
                    && self.shared.has_all_blocks()
                    && let Some(round_id) = mode.last_source_done_round_id()
                {
                    mode.report_complete(&self.shared, round_id).await;
                }
            }
            ValidatedFrame::Symbol(symbol, payload) => {
                if let Some(ReceiverMode::Fec(mode)) = &mut self.mode {
                    mode.handle_symbol(&mut self.shared, symbol, payload)
                        .await?;
                }
            }
        }
        Ok(())
    }

    /// Install the first valid manifest and send READY.
    async fn install_manifest(&mut self, manifest: LosslessSessionManifest) -> Result<(), String> {
        if let Some(existing) = &self.shared.manifest {
            if existing == &manifest {
                self.shared.send_ready().await;
            } else {
                warn!(
                    session_id = self.shared.session_id,
                    installed_total_bytes = existing.total_bytes,
                    installed_block_size = existing.block_size,
                    received_total_bytes = manifest.total_bytes,
                    received_block_size = manifest.block_size,
                    "Lossless receiver ignored conflicting manifest after install"
                );
            }
            return Ok(());
        }

        if manifest.mode.is_fec() && !self.shared.cfg.fec_enabled {
            warn!(
                session_id = self.shared.session_id,
                "Lossless receiver rejected FEC manifest because local runtime disabled FEC"
            );
            return Ok(());
        }

        let Ok(block_size) = usize::try_from(manifest.block_size) else {
            return Ok(());
        };
        let Ok(plan) = BlockPlan::new(manifest.total_bytes, block_size) else {
            return Ok(());
        };
        let mode = match &manifest.mode {
            LosslessSessionMode::Plain => {
                if let Some(cloudcast) = self.shared.cfg.cloudcast.as_ref() {
                    ReceiverMode::Cloudcast(CloudcastReceiver::new(cloudcast.tree_ids()))
                } else {
                    ReceiverMode::Plain(PlainReceiver::default())
                }
            }
            LosslessSessionMode::Fec(fec) => {
                let Some(geometry) = plan.symbol_geometry(fec.symbols_per_block).ok() else {
                    return Ok(());
                };
                ReceiverMode::Fec(FecReceiver::new(geometry))
            }
        };

        let Some(object_len) = plan.total_bytes_usize() else {
            warn!(
                session_id = self.shared.session_id,
                manifest_total_bytes = manifest.total_bytes,
                "Lossless receiver rejected manifest that did not fit local address space"
            );
            return Ok(());
        };
        self.shared.prepare_sinks(object_len).await?;
        self.shared.plan = Some(plan);
        self.shared.manifest = Some(manifest);
        self.mode = Some(mode);
        info!(
            session_id = self.shared.session_id,
            local_node_id = self.shared.local_node_id,
            total_bytes = self
                .shared
                .manifest
                .as_ref()
                .map(|manifest| manifest.total_bytes)
                .unwrap_or_default(),
            total_blocks = self
                .shared
                .manifest
                .as_ref()
                .map(|manifest| manifest.total_blocks)
                .unwrap_or_default(),
            fec = self
                .shared
                .manifest
                .as_ref()
                .is_some_and(|manifest| manifest.mode.is_fec()),
            "Lossless receiver installed manifest"
        );
        self.shared.send_ready().await;
        Ok(())
    }

    async fn register_completed_replay(
        &self,
        runtime_sender: Option<mpsc::Sender<LosslessRuntimeMessage>>,
    ) {
        let Some(runtime_sender) = runtime_sender else {
            return;
        };
        let Some(replay) = self.completed_replay() else {
            return;
        };

        let (ack_tx, ack_rx) = oneshot::channel();
        if runtime_sender
            .send(LosslessRuntimeMessage::ReceiverCompleted {
                session_id: self.shared.session_id,
                replay,
                ack: ack_tx,
            })
            .await
            .is_ok()
        {
            let _ = ack_rx.await;
        }
    }

    fn completed_replay(&self) -> Option<CompletedReceiverReplay> {
        match self.mode.as_ref() {
            Some(ReceiverMode::Plain(mode)) if self.reported_complete() => {
                let round_id = mode.last_source_done_round_id()?;
                Some(CompletedReceiverReplay::Plain {
                    round_id,
                    route: self.shared.route,
                    report: NeedReport::Complete,
                })
            }
            Some(ReceiverMode::Cloudcast(mode)) if self.reported_complete() => {
                let round_id = mode.last_source_done_round_id()?;
                Some(CompletedReceiverReplay::Plain {
                    round_id,
                    route: self.shared.route,
                    report: NeedReport::Complete,
                })
            }
            Some(ReceiverMode::Fec(mode)) if self.reported_complete() => {
                let round_id = mode.last_source_done_round_id()?;
                Some(CompletedReceiverReplay::Fec {
                    round_id,
                    route: self.shared.route,
                    report: NeedReport::Complete,
                })
            }
            _ => None,
        }
    }
}

fn source_done_round(frame: &InboundFrame) -> Option<u32> {
    let (_, control) = lossless_session::decode_control(&frame.bytes)?;
    match control {
        LosslessSessionControl::SourceDone { round_id } => Some(round_id),
        _ => None,
    }
}

/// Grow `buf` to `len` zero bytes, returning false if the allocation fails.
///
/// An empty buffer (the normal case) is replaced by a zeroed allocation, which the allocator
/// serves with lazily zeroed pages instead of memsetting the whole object up front. A fresh
/// `try_reserve_exact` + `resize` would touch every page, so the fallible allocation is done
/// with `alloc_zeroed` directly so an allocation error can be reported to the caller.
fn try_grow_sink_buffer(buf: &mut Vec<u8>, len: usize) -> bool {
    if !buf.is_empty() {
        if buf.try_reserve_exact(len - buf.len()).is_err() {
            return false;
        }
        buf.resize(len, 0);
        return true;
    }
    if len == 0 {
        return true;
    }
    let Ok(layout) = std::alloc::Layout::array::<u8>(len) else {
        return false;
    };
    // SAFETY: `layout` has non-zero size; a non-null result is a `len`-byte allocation from the
    // global allocator with u8 alignment, fully initialized to zero, which is exactly what
    // `Vec<u8>::from_raw_parts(ptr, len, len)` requires.
    unsafe {
        let ptr = std::alloc::alloc_zeroed(layout);
        if ptr.is_null() {
            return false;
        }
        *buf = Vec::from_raw_parts(ptr, len, len);
    }
    true
}

impl ReceiverShared {
    /// Return whether the receiver has completed every planned block.
    fn has_all_blocks(&self) -> bool {
        let Some(plan) = self.plan else {
            return false;
        };
        self.complete_blocks.len() as u64 == plan.total_blocks()
    }

    /// Record when the first payload unit arrives for this receiver session.
    pub(super) fn mark_first_payload_unit(&self) {
        if let Some(progress) = &self.cfg.progress {
            progress.mark_first_payload_unit();
        }
    }

    /// Record when this receiver first completed the local object.
    fn mark_object_complete(&self) {
        if let Some(progress) = &self.cfg.progress {
            progress.mark_object_complete();
        }
    }

    /// Log payload-phase receiver throughput when first-payload timing is available.
    fn log_payload_phase_throughput(&self) {
        let Some(progress) = &self.cfg.progress else {
            return;
        };
        let Some(first_payload_at) = progress.first_payload_unit_at() else {
            return;
        };
        let Some(object_complete_at) = progress.object_complete_at() else {
            return;
        };
        let Some(manifest) = &self.manifest else {
            return;
        };
        let payload_phase = object_complete_at.saturating_duration_since(first_payload_at);
        if payload_phase.is_zero() {
            return;
        }
        let receiver_mbps =
            manifest.total_bytes as f64 * 8.0 / payload_phase.as_secs_f64() / 1_000_000.0;
        info!(
            session_id = self.session_id,
            local_node_id = self.local_node_id,
            total_bytes = manifest.total_bytes,
            payload_phase_ms = payload_phase.as_millis() as u64,
            receiver_mbps,
            "Lossless receiver payload-phase throughput"
        );
    }

    /// A block can be acknowledged only after every configured sink accepted its bytes.
    async fn write_block(&mut self, block_id: u64, payload: &[u8]) -> Result<(), String> {
        let plan = self.plan.ok_or("missing receiver block plan")?;
        let span = plan
            .block_span(block_id)
            .ok_or("invalid receiver block index")?;
        if payload.len() != span.len() {
            return Err(format!("decoded block {block_id} has the wrong length"));
        }
        // Synthetic integration runs can be larger than RAM. Verify in place, including
        // out-of-order blocks and the short tail, before marking any block complete.
        #[cfg(feature = "python-extension")]
        if self
            .cfg
            .progress
            .as_ref()
            .is_some_and(|p| p.expected_synthetic_bytes.is_some())
            && let Some(index) = payload.iter().enumerate().position(|(index, byte)| {
                *byte != super::sender::synthetic_payload_byte(span.offset() + index as u64)
            })
        {
            return Err(format!(
                "synthetic payload mismatch at offset {}",
                span.offset() + index as u64
            ));
        }

        if let Some(sink) = &self.cfg.sink_buffer {
            let mut buffer = sink.lock().await;
            let object_len = plan
                .total_bytes_usize()
                .ok_or("object is too large for the sink buffer")?;
            if buffer.len() < object_len && !try_grow_sink_buffer(&mut buffer, object_len) {
                return Err(format!(
                    "failed to grow sink buffer to {object_len} bytes for block {block_id}"
                ));
            }
            let start = span.offset() as usize;
            buffer[start..start + span.len()].copy_from_slice(payload);
        }

        if let Some(sink) = &self.cfg.sink_file {
            sink.lock()
                .await
                .write_all_at(payload, span.offset())
                .map_err(|err| {
                    format!(
                        "failed to write block {block_id} to sink file at offset {}: {err}",
                        span.offset()
                    )
                })?;
        }

        self.complete_blocks.insert(block_id);
        if self.has_all_blocks() {
            self.mark_object_complete();
        }
        Ok(())
    }

    async fn prepare_sinks(&self, object_len: usize) -> Result<(), String> {
        #[cfg(feature = "python-extension")]
        if let Some(expected) = self
            .cfg
            .progress
            .as_ref()
            .and_then(|p| p.expected_synthetic_bytes)
            && expected != object_len as u64
        {
            return Err(format!(
                "expected {expected} synthetic bytes, got {object_len}"
            ));
        }
        if let Some(sink) = &self.cfg.sink_buffer {
            let mut guard = sink.lock().await;
            if guard.len() < object_len && !try_grow_sink_buffer(&mut guard, object_len) {
                return Err(format!(
                    "failed to allocate {object_len} bytes for sink buffer"
                ));
            }
        }

        if let Some(sink) = &self.cfg.sink_file {
            sink.lock()
                .await
                .set_len(object_len as u64)
                .map_err(|err| format!("failed to size sink file to {object_len} bytes: {err}"))?;
        }
        Ok(())
    }

    /// Send a READY control frame back to the sender.
    async fn send_ready(&self) {
        control::send_control(
            &self.processors,
            control::FrameRoute {
                session_id: self.session_id,
                tree_id: None,
                src_ip: self.route.src_ip,
                src_port: self.route.src_port,
                dst_ip: self.route.dst_ip,
                dst_port: self.route.dst_port,
            },
            &LosslessSessionControl::Ready,
        )
        .await;
    }

    async fn send_fec_need(&self, round_id: u32, report: &NeedReport) {
        control::send_control(
            &self.processors,
            control::FrameRoute {
                session_id: self.session_id,
                tree_id: None,
                src_ip: self.route.src_ip,
                src_port: self.route.src_port,
                dst_ip: self.route.dst_ip,
                dst_port: self.route.dst_port,
            },
            &LosslessSessionControl::Need {
                round_id,
                report: report.clone(),
            },
        )
        .await;
    }

    fn plain_need(&self) -> Option<NeedReport> {
        let total_blocks = self.plan?.total_blocks();
        if total_blocks == 0 {
            return Some(NeedReport::Complete);
        }
        if self.complete_blocks.len() as u64 == total_blocks {
            return Some(NeedReport::Complete);
        }

        let mut ranges = Vec::new();
        let mut next_missing = 0u64;
        // Recompute from completed blocks next round so any remaining gaps are reported then.
        while next_missing < total_blocks && ranges.len() < lossless_session::MAX_NEED_RANGES {
            if self.complete_blocks.contains(&next_missing) {
                next_missing += 1;
                continue;
            }

            let start_block_id = next_missing;
            let end_block_id = self
                .complete_blocks
                .range((Excluded(start_block_id), Unbounded))
                .next()
                .copied()
                .unwrap_or(total_blocks);
            ranges.push(MissingBlockRange {
                start_block_id,
                end_block_id,
            });
            next_missing = end_block_id;
        }

        Some(NeedReport::Plain { ranges })
    }

    async fn send_plain_need(&self, round_id: u32, report: &NeedReport) {
        control::send_control(
            &self.processors,
            control::FrameRoute {
                session_id: self.session_id,
                tree_id: None,
                src_ip: self.route.src_ip,
                src_port: self.route.src_port,
                dst_ip: self.route.dst_ip,
                dst_port: self.route.dst_port,
            },
            &LosslessSessionControl::Need {
                round_id,
                report: report.clone(),
            },
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn grows_empty_sink_buffer_with_zeroes() {
        let mut buf = Vec::new();
        assert!(super::try_grow_sink_buffer(&mut buf, 4096));
        assert_eq!(buf.len(), 4096);
        assert!(buf.iter().all(|byte| *byte == 0));
    }

    #[test]
    fn grows_populated_sink_buffer_preserving_contents() {
        let mut buf = vec![1, 2, 3];
        assert!(super::try_grow_sink_buffer(&mut buf, 6));
        assert_eq!(buf, vec![1, 2, 3, 0, 0, 0]);
    }

    #[test]
    fn rejects_impossible_sink_buffer_size() {
        let mut buf = Vec::new();
        assert!(!super::try_grow_sink_buffer(&mut buf, usize::MAX));
        assert!(buf.is_empty());
    }

    use std::collections::{BTreeMap, BTreeSet};
    use std::net::Ipv4Addr;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::sync::mpsc;
    use tokio::time::timeout;

    use nextmini_messages::lossless_session::NeedBlock;
    use nextmini_messages::{RouteForwardingMode, RoutingTableEntry};

    use super::*;
    use crate::node::NodeIdExt;
    use crate::node::config::LocalConfig;
    use crate::node::packet::Packet;
    use crate::node::processor::ProcessorHandle;
    use crate::node::session::receiver::fec::{FecBlockState, FecReceiver};

    const SOURCE_NODE_ID: usize = 51;
    const RECEIVER_NODE_ID: usize = 52;

    #[tokio::test]
    async fn fec_receiver_replays_cached_need_after_late_symbols_for_same_round() {
        let (mut receiver, mut packet_rx) = fec_test_receiver(
            8,
            BTreeSet::new(),
            BTreeMap::from([(0, BTreeMap::from([(0, vec![1, 2])]))]),
        )
        .await;

        let source_done = InboundFrame {
            bytes: lossless_session::encode_control(
                receiver.shared.session_id,
                &LosslessSessionControl::SourceDone { round_id: 0 },
            )
            .into(),
            peer_id: Some(SOURCE_NODE_ID),
        };
        let expected = NeedReport::Fec {
            blocks: vec![NeedBlock {
                block_id: 0,
                deficit_symbols: 3,
            }],
        };

        receiver.handle_frame(source_done.clone()).await.unwrap();
        assert_eq!(recv_fec_need(&mut packet_rx).await, expected.clone());
        assert!(!receiver.is_complete());

        receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_block_symbol(
                    receiver.shared.session_id,
                    0,
                    1,
                    0,
                    &[3, 4],
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap();

        receiver.handle_frame(source_done).await.unwrap();
        assert_eq!(recv_fec_need(&mut packet_rx).await, expected);
        assert!(!receiver.is_complete());
    }

    #[tokio::test]
    async fn block_deficit_requests_missing_source_symbols_first() {
        let shared = ReceiverShared {
            session_id: 7,
            route: crate::node::session::runtime::TransportRoute {
                src_ip: std::net::Ipv4Addr::new(10, 0, 0, 1),
                dst_ip: std::net::Ipv4Addr::new(10, 0, 0, 2),
                src_port: 1,
                dst_port: 2,
            },
            local_node_id: 1,
            cfg: ReceiverConfig {
                session_id: 7,
                route: crate::node::session::runtime::TransportRoute {
                    src_ip: std::net::Ipv4Addr::new(10, 0, 0, 1),
                    dst_ip: std::net::Ipv4Addr::new(10, 0, 0, 2),
                    src_port: 1,
                    dst_port: 2,
                },
                local_node_id: 1,
                sink_buffer: None,
                sink_file: None,
                progress: None,
                peer_report_timeout_ms: 200,
                fec_enabled: true,
                cloudcast: None,
            },
            processors: crate::node::processor::ProcessorHandle::new(Default::default()),
            manifest: Some(LosslessSessionManifest {
                block_size: 8,
                total_bytes: 16,
                total_blocks: 2,
                mode: LosslessSessionMode::Fec(
                    nextmini_messages::lossless_session::LosslessSessionFecMode::new_raptorq(
                        4,
                        vec![0, 1],
                    ),
                ),
            }),
            plan: BlockPlan::new(16, 8).ok(),
            complete_blocks: BTreeSet::new(),
        };
        let mut receiver = FecReceiver::new(
            BlockPlan::new(16, 8)
                .ok()
                .and_then(|plan| plan.symbol_geometry(4).ok())
                .expect("valid geometry"),
        );
        receiver.blocks = BTreeMap::from([(
            0,
            FecBlockState {
                symbols: BTreeMap::from([(0, vec![1, 2])]),
            },
        )]);
        receiver.last_source_done_round_id = Some(0);
        receiver.last_round_need = Some(NeedReport::Fec {
            blocks: vec![NeedBlock {
                block_id: 0,
                deficit_symbols: 3,
            }],
        });

        assert_eq!(receiver.block_deficit(&shared, 0), 3);
    }

    #[tokio::test]
    async fn fec_status_windows_large_missing_block_sets_to_the_packet_ceiling() {
        const TOTAL_BLOCKS: u64 = 300_000;
        const MAX_REPORTED_BLOCKS: usize = 6545;

        let plan = BlockPlan::new(TOTAL_BLOCKS, 1).expect("plan");
        let geometry = plan.symbol_geometry(4).expect("geometry");
        let mut shared = ReceiverShared {
            session_id: 9,
            route: crate::node::session::runtime::TransportRoute {
                src_ip: std::net::Ipv4Addr::new(10, 0, 0, 1),
                dst_ip: std::net::Ipv4Addr::new(10, 0, 0, 2),
                src_port: 1,
                dst_port: 2,
            },
            local_node_id: 1,
            cfg: ReceiverConfig {
                session_id: 9,
                route: crate::node::session::runtime::TransportRoute {
                    src_ip: std::net::Ipv4Addr::new(10, 0, 0, 1),
                    dst_ip: std::net::Ipv4Addr::new(10, 0, 0, 2),
                    src_port: 1,
                    dst_port: 2,
                },
                local_node_id: 1,
                sink_buffer: None,
                sink_file: None,
                progress: None,
                peer_report_timeout_ms: 200,
                fec_enabled: true,
                cloudcast: None,
            },
            processors: crate::node::processor::ProcessorHandle::new(Default::default()),
            manifest: Some(LosslessSessionManifest {
                block_size: 1,
                total_bytes: TOTAL_BLOCKS,
                total_blocks: TOTAL_BLOCKS,
                mode: LosslessSessionMode::Fec(
                    nextmini_messages::lossless_session::LosslessSessionFecMode::new_raptorq(
                        4,
                        vec![0, 1],
                    ),
                ),
            }),
            plan: Some(plan),
            complete_blocks: BTreeSet::new(),
        };
        let receiver = FecReceiver::new(geometry);

        let NeedReport::Fec { blocks } = receiver.need_report(&shared).expect("status") else {
            panic!("expected missing-block status");
        };

        assert_eq!(blocks.len(), MAX_REPORTED_BLOCKS);
        assert_eq!(blocks.first().map(|b| b.block_id), Some(0));
        assert_eq!(
            blocks.last().map(|b| b.block_id),
            Some(MAX_REPORTED_BLOCKS as u64 - 1)
        );

        shared.complete_blocks.extend(0..MAX_REPORTED_BLOCKS as u64);
        let NeedReport::Fec { blocks } = receiver.need_report(&shared).expect("next status") else {
            panic!("expected next missing-block status");
        };

        assert_eq!(blocks.len(), MAX_REPORTED_BLOCKS);
        assert_eq!(
            blocks.first().map(|b| b.block_id),
            Some(MAX_REPORTED_BLOCKS as u64)
        );
        assert_eq!(
            blocks.last().map(|b| b.block_id),
            Some((MAX_REPORTED_BLOCKS * 2) as u64 - 1)
        );
    }

    #[tokio::test]
    async fn plain_receiver_only_completes_after_reporting_complete_on_source_done() {
        let receiver = SessionReceiver {
            shared: ReceiverShared {
                session_id: 8,
                route: crate::node::session::runtime::TransportRoute {
                    src_ip: std::net::Ipv4Addr::new(10, 0, 0, 1),
                    dst_ip: std::net::Ipv4Addr::new(10, 0, 0, 2),
                    src_port: 1,
                    dst_port: 2,
                },
                local_node_id: 1,
                cfg: ReceiverConfig {
                    session_id: 8,
                    route: crate::node::session::runtime::TransportRoute {
                        src_ip: std::net::Ipv4Addr::new(10, 0, 0, 1),
                        dst_ip: std::net::Ipv4Addr::new(10, 0, 0, 2),
                        src_port: 1,
                        dst_port: 2,
                    },
                    local_node_id: 1,
                    sink_buffer: None,
                    sink_file: None,
                    progress: None,
                    peer_report_timeout_ms: 200,
                    fec_enabled: false,
                    cloudcast: None,
                },
                processors: crate::node::processor::ProcessorHandle::new(Default::default()),
                manifest: Some(LosslessSessionManifest {
                    block_size: 8,
                    total_bytes: 16,
                    total_blocks: 2,
                    mode: LosslessSessionMode::Plain,
                }),
                plan: BlockPlan::new(16, 8).ok(),
                complete_blocks: BTreeSet::from([0, 1]),
            },
            mode: Some(ReceiverMode::Plain(PlainReceiver::default())),
            lifecycle: ReceiverLifecycle::Active,
            passive_complete_deadline: None,
            pending_control_frames: VecDeque::new(),
            invalid_frames: 0,
        };

        assert!(!receiver.is_complete());
    }

    #[tokio::test]
    async fn fec_receiver_processes_source_done_without_waiting_for_late_data() {
        let (mut receiver, _packet_rx) =
            fec_test_receiver(8, BTreeSet::new(), BTreeMap::new()).await;
        let geometry = receiver
            .shared
            .plan
            .expect("test receiver has a plan")
            .symbol_geometry(4)
            .expect("valid geometry");
        receiver.shared.manifest = Some(LosslessSessionManifest {
            block_size: 8,
            total_bytes: 8,
            total_blocks: 1,
            mode: LosslessSessionMode::Fec(
                nextmini_messages::lossless_session::LosslessSessionFecMode::new_raptorq(
                    4,
                    vec![0, 1],
                ),
            ),
        });
        receiver.mode = Some(ReceiverMode::Fec(FecReceiver::new(geometry)));

        let (control_tx, mut control_rx) = mpsc::channel(8);
        let (data_tx, mut data_rx) = mpsc::channel(8);
        let session_id = receiver.shared.session_id;
        control_tx
            .send(InboundFrame {
                bytes: lossless_session::encode_control(
                    session_id,
                    &LosslessSessionControl::SourceDone { round_id: 0 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .expect("SourceDone should reach receiver");

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let payload = vec![7; geometry.symbol_size()];
            data_tx
                .send(InboundFrame {
                    bytes: lossless_session::encode_block_symbol(session_id, 0, 0, 0, &payload)
                        .into(),
                    peer_id: Some(SOURCE_NODE_ID),
                })
                .await
                .expect("late data should reach receiver");
        });

        let first = timeout(
            Duration::from_secs(1),
            receiver.next_frame(&mut control_rx, &mut data_rx),
        )
        .await
        .expect("timed out waiting for SourceDone")
        .expect("receiver should return SourceDone before late data");
        assert_eq!(source_done_round(&first), Some(0));
        assert_eq!(receiver.pending_control_frames.len(), 0);

        let second = timeout(
            Duration::from_secs(1),
            receiver.next_frame(&mut control_rx, &mut data_rx),
        )
        .await
        .expect("timed out waiting for late data")
        .expect("receiver should return late data after SourceDone");
        assert!(
            lossless_session::decode_block_symbol(&second.bytes).is_some(),
            "FEC SourceDone must not wait behind late data before feedback"
        );
    }

    #[tokio::test]
    async fn buffer_sink_failure_does_not_count_a_block() {
        let (mut receiver, _packets) = plain_test_receiver(1, BTreeSet::new()).await;
        // A capacity overflow fails deterministically without allocating any pages.
        let plan = BlockPlan::new(usize::MAX as u64, 8).unwrap();
        let manifest = receiver.shared.manifest.as_mut().unwrap();
        manifest.total_bytes = usize::MAX as u64;
        manifest.total_blocks = plan.total_blocks();
        receiver.shared.plan = Some(plan);
        receiver.shared.cfg.sink_buffer = Some(Arc::new(tokio::sync::Mutex::new(Vec::new())));
        let error = receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_block_data(8, 0, b"abcdefgh").into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap_err();
        assert!(
            error.contains("sink buffer") && error.contains("block 0"),
            "{error}"
        );
        assert!(receiver.shared.complete_blocks.is_empty());
    }

    #[tokio::test]
    async fn invalid_frames_cannot_install_unframeable_manifest_or_change_progress() {
        let (mut receiver, _packets) = plain_test_receiver(1, BTreeSet::new()).await;
        receiver.shared.plan = None;
        receiver.shared.manifest = None;
        receiver.mode = None;
        let manifest_frame = |block_size| InboundFrame {
            bytes: lossless_session::encode_control(
                8,
                &LosslessSessionControl::Manifest {
                    manifest: LosslessSessionManifest {
                        block_size,
                        total_bytes: 8,
                        total_blocks: 1,
                        mode: LosslessSessionMode::Plain,
                    },
                },
            )
            .into(),
            peer_id: Some(SOURCE_NODE_ID),
        };
        receiver.handle_frame(manifest_frame(65_452)).await.unwrap();
        assert!(receiver.shared.manifest.is_none());
        receiver.handle_frame(manifest_frame(8)).await.unwrap();
        assert!(receiver.shared.manifest.is_some());
        for (id, size) in [(0, 7), (0, 9), (1, 8), (u64::MAX, 8)] {
            receiver
                .handle_frame(InboundFrame {
                    bytes: lossless_session::encode_block_data(8, id, &vec![0; size]).into(),
                    peer_id: Some(SOURCE_NODE_ID),
                })
                .await
                .unwrap();
        }
        assert!(receiver.shared.complete_blocks.is_empty());
        assert_eq!(receiver.invalid_frames, 5);
    }

    #[tokio::test]
    async fn fec_receiver_drops_out_of_range_symbol_before_decode() {
        let (mut receiver, _packets) = fec_test_receiver(8, BTreeSet::new(), BTreeMap::new()).await;
        let sink = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        receiver.shared.cfg.sink_buffer = Some(sink.clone());
        let symbol = |block_id, symbol_id, tree_id, payload: &[u8]| InboundFrame {
            bytes: lossless_session::encode_block_symbol(10, block_id, symbol_id, tree_id, payload)
                .into(),
            peer_id: Some(SOURCE_NODE_ID),
        };
        for frame in [
            symbol(u64::MAX, 3, 0, &[9; 2]),
            symbol(1, 3, 0, &[9; 2]),
            symbol(0, 3, u16::MAX, &[9; 2]),
            symbol(0, 3, 0, &[9; 1]),
            symbol(0, 3, 0, &[9; 3]),
        ] {
            receiver.handle_frame(frame).await.unwrap();
        }
        assert!(sink.lock().await.is_empty());
        assert_eq!(receiver.invalid_frames, 5);
        for id in [0, 1, 2, 1 << 24, u32::MAX, 3] {
            receiver
                .handle_frame(symbol(0, id, 0, &[id as u8; 2]))
                .await
                .unwrap();
        }
        assert!(receiver.object_complete());
        assert_eq!(&*sink.lock().await, &[0, 0, 1, 1, 2, 2, 3, 3]);
        assert_eq!(receiver.invalid_frames, 7);
    }

    #[tokio::test]
    async fn fec_receiver_rejects_malformed_symbol_payload_length() {
        let (mut receiver, _packet_rx) =
            fec_test_receiver(8, BTreeSet::new(), BTreeMap::new()).await;

        receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_block_symbol(
                    receiver.shared.session_id,
                    0,
                    0,
                    0,
                    &[1],
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap();

        assert!(
            receiver
                .mode
                .as_ref()
                .and_then(|mode| match mode {
                    ReceiverMode::Fec(fec) => fec.blocks.get(&0),
                    ReceiverMode::Plain(_) | ReceiverMode::Cloudcast(_) => None,
                })
                .is_none(),
            "malformed FEC symbol payloads must be dropped before insertion"
        );
    }

    #[tokio::test]
    async fn plain_receiver_reports_complete_on_source_done() {
        let (mut receiver, mut packet_rx) = plain_test_receiver(2, BTreeSet::from([0, 1])).await;

        receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_control(
                    receiver.shared.session_id,
                    &LosslessSessionControl::SourceDone { round_id: 0 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap();

        assert_eq!(recv_plain_need(&mut packet_rx).await, NeedReport::Complete);
        assert!(receiver.is_complete());
        assert_eq!(receiver.shared.plain_need(), Some(NeedReport::Complete));
    }

    #[tokio::test]
    async fn plain_receiver_reports_sparse_missing_ranges() {
        let (receiver, _packet_rx) = plain_test_receiver(4, BTreeSet::from([0, 2])).await;

        assert_eq!(
            receiver.shared.plain_need(),
            Some(NeedReport::Plain {
                ranges: vec![
                    MissingBlockRange {
                        start_block_id: 1,
                        end_block_id: 2,
                    },
                    MissingBlockRange {
                        start_block_id: 3,
                        end_block_id: 4,
                    },
                ],
            })
        );
    }

    #[tokio::test]
    async fn plain_receiver_reports_scattered_losses_over_multiple_rounds() {
        let limit = lossless_session::MAX_NEED_RANGES as u64;
        let total = 2 * (limit + 1);
        let (mut receiver, mut packets) =
            plain_test_receiver(total, (0..total).step_by(2).collect()).await;
        for (round_id, missing) in [(0, 1..2 * limit), (1, 2 * limit + 1..total), (2, 0..0)] {
            receiver
                .handle_frame(InboundFrame {
                    bytes: lossless_session::encode_control(
                        8,
                        &LosslessSessionControl::SourceDone { round_id },
                    )
                    .into(),
                    peer_id: Some(SOURCE_NODE_ID),
                })
                .await
                .unwrap();
            let report = recv_plain_need(&mut packets).await;
            if missing.is_empty() {
                assert_eq!(report, NeedReport::Complete);
                assert!(receiver.is_complete());
                break;
            }
            let ranges = missing
                .step_by(2)
                .map(|id| MissingBlockRange {
                    start_block_id: id,
                    end_block_id: id + 1,
                })
                .collect::<Vec<_>>();
            assert_eq!(
                report,
                NeedReport::Plain {
                    ranges: ranges.clone()
                }
            );
            assert!(!receiver.is_complete());
            for range in ranges {
                receiver
                    .handle_frame(InboundFrame {
                        bytes: lossless_session::encode_block_data(
                            8,
                            range.start_block_id,
                            &[1; 8],
                        )
                        .into(),
                        peer_id: Some(SOURCE_NODE_ID),
                    })
                    .await
                    .unwrap();
            }
        }
    }

    #[tokio::test]
    async fn plain_receiver_emits_sparse_missing_ranges_on_source_done() {
        let (mut receiver, mut packet_rx) = plain_test_receiver(4, BTreeSet::from([0, 2])).await;
        let expected = NeedReport::Plain {
            ranges: vec![
                MissingBlockRange {
                    start_block_id: 1,
                    end_block_id: 2,
                },
                MissingBlockRange {
                    start_block_id: 3,
                    end_block_id: 4,
                },
            ],
        };

        receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_control(
                    receiver.shared.session_id,
                    &LosslessSessionControl::SourceDone { round_id: 0 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap();

        assert_eq!(recv_plain_need(&mut packet_rx).await, expected);
        assert!(!receiver.is_complete());
    }

    #[tokio::test]
    async fn plain_receiver_keeps_missing_status_stable_across_repeated_source_done() {
        let (mut receiver, mut packet_rx) = plain_test_receiver(2, BTreeSet::from([0])).await;

        let source_done = InboundFrame {
            bytes: lossless_session::encode_control(
                receiver.shared.session_id,
                &LosslessSessionControl::SourceDone { round_id: 0 },
            )
            .into(),
            peer_id: Some(SOURCE_NODE_ID),
        };
        let expected = NeedReport::Plain {
            ranges: vec![MissingBlockRange {
                start_block_id: 1,
                end_block_id: 2,
            }],
        };

        receiver.handle_frame(source_done.clone()).await.unwrap();
        assert_eq!(recv_plain_need(&mut packet_rx).await, expected.clone());
        assert!(!receiver.is_complete());
        assert_eq!(receiver.shared.plain_need(), Some(expected.clone()));

        receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_block_data(
                    receiver.shared.session_id,
                    1,
                    b"ijklmnop",
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap();

        receiver.handle_frame(source_done).await.unwrap();
        assert_eq!(recv_plain_need(&mut packet_rx).await, expected.clone());
        assert!(!receiver.is_complete());
    }

    #[tokio::test]
    async fn cloudcast_receiver_reports_need_on_source_done() {
        let (mut receiver, mut packet_rx) = plain_test_receiver(1, BTreeSet::from([0])).await;
        receiver.shared.cfg.cloudcast = Some(
            crate::node::session::runtime::CloudcastRuntimeConfig::new(vec![0, 1], vec![0, 1]),
        );
        receiver.mode = Some(ReceiverMode::Cloudcast(CloudcastReceiver::new(&[0, 1])));

        receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_control(
                    receiver.shared.session_id,
                    &LosslessSessionControl::SourceDone { round_id: 0 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap();

        assert_eq!(recv_plain_need(&mut packet_rx).await, NeedReport::Complete);
        assert!(receiver.is_complete());
    }

    #[tokio::test]
    async fn cloudcast_receiver_waits_for_in_flight_blocks_after_source_done() {
        let (mut receiver, mut packet_rx) = plain_test_receiver(2, BTreeSet::from([0])).await;
        receiver.shared.cfg.cloudcast = Some(
            crate::node::session::runtime::CloudcastRuntimeConfig::new(vec![0, 1], vec![0, 1]),
        );
        receiver.mode = Some(ReceiverMode::Cloudcast(CloudcastReceiver::new(&[0, 1])));

        receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_control(
                    receiver.shared.session_id,
                    &LosslessSessionControl::SourceDone { round_id: 0 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap();

        assert!(
            timeout(Duration::from_millis(100), packet_rx.recv())
                .await
                .is_err(),
            "Cloudcast SourceDone must not trigger a missing-block Need while tree data is still in flight"
        );

        receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_block_data(
                    receiver.shared.session_id,
                    1,
                    b"abcdefgh",
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap();

        assert_eq!(recv_plain_need(&mut packet_rx).await, NeedReport::Complete);
        assert!(receiver.is_complete());
    }

    #[tokio::test]
    async fn plain_receiver_drops_stale_source_done() {
        let (mut receiver, mut packet_rx) = plain_test_receiver(2, BTreeSet::from([0])).await;

        receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_control(
                    receiver.shared.session_id,
                    &LosslessSessionControl::SourceDone { round_id: 1 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap();
        assert_eq!(
            recv_plain_need(&mut packet_rx).await,
            NeedReport::Plain {
                ranges: vec![MissingBlockRange {
                    start_block_id: 1,
                    end_block_id: 2,
                }],
            }
        );

        receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_control(
                    receiver.shared.session_id,
                    &LosslessSessionControl::SourceDone { round_id: 0 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap();
        assert!(
            timeout(Duration::from_millis(100), packet_rx.recv())
                .await
                .is_err(),
            "stale SourceDone must be dropped"
        );
    }

    #[tokio::test]
    async fn fec_receiver_drops_stale_source_done() {
        let (mut receiver, mut packet_rx) = fec_test_receiver(
            8,
            BTreeSet::new(),
            BTreeMap::from([(0, BTreeMap::from([(0, vec![1, 2])]))]),
        )
        .await;

        receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_control(
                    receiver.shared.session_id,
                    &LosslessSessionControl::SourceDone { round_id: 1 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap();
        assert_eq!(
            recv_fec_need(&mut packet_rx).await,
            NeedReport::Fec {
                blocks: vec![NeedBlock {
                    block_id: 0,
                    deficit_symbols: 3,
                }],
            }
        );

        receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_control(
                    receiver.shared.session_id,
                    &LosslessSessionControl::SourceDone { round_id: 0 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap();
        assert!(
            timeout(Duration::from_millis(100), packet_rx.recv())
                .await
                .is_err(),
            "stale SourceDone must be dropped"
        );
    }

    #[tokio::test]
    async fn plain_receiver_ignores_duplicate_data_before_source_done() {
        let (mut receiver, mut packet_rx) = plain_test_receiver(2, BTreeSet::from([0])).await;
        let frame = InboundFrame {
            bytes: lossless_session::encode_block_data(receiver.shared.session_id, 0, b"abcdefgh")
                .into(),
            peer_id: Some(SOURCE_NODE_ID),
        };

        receiver.handle_frame(frame.clone()).await.unwrap();
        receiver.handle_frame(frame).await.unwrap();

        assert!(
            timeout(Duration::from_millis(100), packet_rx.recv())
                .await
                .is_err(),
            "plain receiver should not emit per-block feedback before SourceDone"
        );
        assert!(!receiver.is_complete());
        assert_eq!(
            receiver.shared.plain_need(),
            Some(NeedReport::Plain {
                ranges: vec![MissingBlockRange {
                    start_block_id: 1,
                    end_block_id: 2,
                }],
            })
        );
    }

    #[tokio::test]
    async fn plain_receiver_reports_complete_for_zero_byte_object_on_source_done() {
        let (mut receiver, mut packet_rx) = plain_test_receiver(0, BTreeSet::new()).await;

        receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_control(
                    receiver.shared.session_id,
                    &LosslessSessionControl::SourceDone { round_id: 0 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap();

        assert_eq!(recv_plain_need(&mut packet_rx).await, NeedReport::Complete);
        assert!(receiver.is_complete());
    }

    #[tokio::test]
    async fn fec_receiver_reports_complete_for_zero_byte_object_on_source_done() {
        let (mut receiver, mut packet_rx) =
            fec_test_receiver(0, BTreeSet::new(), BTreeMap::new()).await;

        receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_control(
                    receiver.shared.session_id,
                    &LosslessSessionControl::SourceDone { round_id: 0 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap();

        assert_eq!(recv_fec_need(&mut packet_rx).await, NeedReport::Complete);
        assert!(receiver.is_complete());
    }

    #[tokio::test]
    async fn mark_first_payload_unit_records_progress() {
        let progress = Arc::new(crate::node::session::runtime::ReceiverProgress::default());
        let shared = ReceiverShared {
            session_id: 9,
            route: crate::node::session::runtime::TransportRoute {
                src_ip: std::net::Ipv4Addr::new(10, 0, 0, 1),
                dst_ip: std::net::Ipv4Addr::new(10, 0, 0, 2),
                src_port: 1,
                dst_port: 2,
            },
            local_node_id: 1,
            cfg: ReceiverConfig {
                session_id: 9,
                route: crate::node::session::runtime::TransportRoute {
                    src_ip: std::net::Ipv4Addr::new(10, 0, 0, 1),
                    dst_ip: std::net::Ipv4Addr::new(10, 0, 0, 2),
                    src_port: 1,
                    dst_port: 2,
                },
                local_node_id: 1,
                sink_buffer: None,
                sink_file: None,
                progress: Some(progress.clone()),
                peer_report_timeout_ms: 200,
                fec_enabled: false,
                cloudcast: None,
            },
            processors: crate::node::processor::ProcessorHandle::new(Default::default()),
            manifest: Some(LosslessSessionManifest {
                block_size: 8,
                total_bytes: 8,
                total_blocks: 1,
                mode: LosslessSessionMode::Plain,
            }),
            plan: BlockPlan::new(8, 8).ok(),
            complete_blocks: BTreeSet::new(),
        };

        shared.mark_first_payload_unit();

        assert!(progress.first_payload_unit_at().is_some());
    }

    #[tokio::test]
    async fn mark_object_complete_records_progress() {
        let progress = Arc::new(crate::node::session::runtime::ReceiverProgress::default());
        let shared = ReceiverShared {
            session_id: 9,
            route: crate::node::session::runtime::TransportRoute {
                src_ip: std::net::Ipv4Addr::new(10, 0, 0, 1),
                dst_ip: std::net::Ipv4Addr::new(10, 0, 0, 2),
                src_port: 1,
                dst_port: 2,
            },
            local_node_id: 1,
            cfg: ReceiverConfig {
                session_id: 9,
                route: crate::node::session::runtime::TransportRoute {
                    src_ip: std::net::Ipv4Addr::new(10, 0, 0, 1),
                    dst_ip: std::net::Ipv4Addr::new(10, 0, 0, 2),
                    src_port: 1,
                    dst_port: 2,
                },
                local_node_id: 1,
                sink_buffer: None,
                sink_file: None,
                progress: Some(progress.clone()),
                peer_report_timeout_ms: 200,
                fec_enabled: false,
                cloudcast: None,
            },
            processors: crate::node::processor::ProcessorHandle::new(Default::default()),
            manifest: Some(LosslessSessionManifest {
                block_size: 8,
                total_bytes: 8,
                total_blocks: 1,
                mode: LosslessSessionMode::Plain,
            }),
            plan: BlockPlan::new(8, 8).ok(),
            complete_blocks: BTreeSet::new(),
        };

        shared.mark_object_complete();

        assert!(progress.object_complete_at().is_some());
    }

    #[tokio::test]
    async fn completed_fec_receiver_registers_complete_replay_before_teardown() {
        let cfg = LocalConfig {
            node_id: RECEIVER_NODE_ID,
            n_nodes: SOURCE_NODE_ID.max(RECEIVER_NODE_ID) + 1,
            num_packet_processors: 1,
            channel_capacity: 2048,
            user_space_base_addr: Ipv4Addr::new(10, 0, 0, 0),
            local_netmask: Ipv4Addr::new(255, 255, 255, 0),
            ..Default::default()
        };
        let processors = ProcessorHandle::new(cfg.clone());
        processors
            .update_routing_table(vec![RoutingTableEntry {
                route_id: 1,
                next_hops: vec![cfg.node_id],
                src_node_id: cfg.node_id,
                dst_node_id: SOURCE_NODE_ID,
                forward_mode: RouteForwardingMode::Unicast,
            }])
            .await;

        let route = crate::node::session::runtime::TransportRoute {
            src_ip: RECEIVER_NODE_ID.ip_addr(cfg.user_space_base_addr, cfg.local_netmask),
            dst_ip: SOURCE_NODE_ID.ip_addr(cfg.user_space_base_addr, cfg.local_netmask),
            src_port: 4751,
            dst_port: 5751,
        };
        let flow_id =
            Packet::flow_id_from_parts(route.src_ip, route.src_port, route.dst_ip, route.dst_port);
        let (packet_tx, mut packet_rx) = mpsc::channel(8);
        processors.connect_user_space_sender(flow_id, packet_tx);
        processors.sync_workers().await;

        let geometry = BlockPlan::new(8, 8)
            .ok()
            .and_then(|plan| plan.symbol_geometry(4).ok())
            .expect("valid geometry");
        let mut receiver = SessionReceiver {
            shared: ReceiverShared {
                session_id: 9,
                route,
                local_node_id: RECEIVER_NODE_ID,
                cfg: ReceiverConfig {
                    session_id: 9,
                    route,
                    local_node_id: RECEIVER_NODE_ID,
                    sink_buffer: None,
                    sink_file: None,
                    progress: None,
                    peer_report_timeout_ms: 200,
                    fec_enabled: true,
                    cloudcast: None,
                },
                processors,
                manifest: Some(LosslessSessionManifest {
                    block_size: 8,
                    total_bytes: 8,
                    total_blocks: 1,
                    mode: LosslessSessionMode::Fec(
                        nextmini_messages::lossless_session::LosslessSessionFecMode::new_raptorq(
                            4,
                            vec![0, 1],
                        ),
                    ),
                }),
                plan: BlockPlan::new(8, 8).ok(),
                complete_blocks: BTreeSet::from([0]),
            },
            mode: Some(ReceiverMode::Fec(FecReceiver::new(geometry))),
            lifecycle: ReceiverLifecycle::Active,
            passive_complete_deadline: None,
            pending_control_frames: VecDeque::new(),
            invalid_frames: 0,
        };

        receiver
            .handle_frame(InboundFrame {
                bytes: lossless_session::encode_control(
                    receiver.shared.session_id,
                    &LosslessSessionControl::SourceDone { round_id: 0 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .unwrap();
        assert_eq!(
            recv_fec_need(&mut packet_rx).await,
            NeedReport::Complete,
            "completed FEC receivers should report complete at the round boundary"
        );
        assert!(receiver.is_complete());

        let (runtime_tx, mut runtime_rx) = mpsc::channel(8);
        let register_task = tokio::spawn(async move {
            receiver.register_completed_replay(Some(runtime_tx)).await;
        });

        let LosslessRuntimeMessage::ReceiverCompleted {
            session_id,
            replay,
            ack,
        } = timeout(Duration::from_secs(2), runtime_rx.recv())
            .await
            .expect("timed out waiting for replay registration")
            .expect("runtime channel closed unexpectedly")
        else {
            panic!("unexpected runtime message");
        };
        assert_eq!(session_id, 9);
        assert_eq!(
            replay,
            CompletedReceiverReplay::Fec {
                round_id: 0,
                route,
                report: NeedReport::Complete,
            }
        );
        ack.send(())
            .expect("replay registration should still await ack");

        register_task
            .await
            .expect("replay registration task should exit cleanly");
    }

    #[tokio::test]
    async fn passive_complete_receiver_defers_replay_registration_until_session_finish() {
        let cfg = LocalConfig {
            node_id: RECEIVER_NODE_ID,
            n_nodes: SOURCE_NODE_ID.max(RECEIVER_NODE_ID) + 1,
            num_packet_processors: 1,
            channel_capacity: 2048,
            user_space_base_addr: Ipv4Addr::new(10, 0, 0, 0),
            local_netmask: Ipv4Addr::new(255, 255, 255, 0),
            ..Default::default()
        };
        let processors = ProcessorHandle::new(cfg.clone());
        processors
            .update_routing_table(vec![RoutingTableEntry {
                route_id: 1,
                next_hops: vec![cfg.node_id],
                src_node_id: cfg.node_id,
                dst_node_id: SOURCE_NODE_ID,
                forward_mode: RouteForwardingMode::Unicast,
            }])
            .await;

        let route = crate::node::session::runtime::TransportRoute {
            src_ip: RECEIVER_NODE_ID.ip_addr(cfg.user_space_base_addr, cfg.local_netmask),
            dst_ip: SOURCE_NODE_ID.ip_addr(cfg.user_space_base_addr, cfg.local_netmask),
            src_port: 4753,
            dst_port: 5753,
        };
        let flow_id =
            Packet::flow_id_from_parts(route.src_ip, route.src_port, route.dst_ip, route.dst_port);
        let (packet_tx, mut packet_rx) = mpsc::channel(8);
        processors.connect_user_space_sender(flow_id, packet_tx);
        processors.sync_workers().await;

        let (runtime_tx, mut runtime_rx) = mpsc::channel(8);
        let (control_tx, control_rx) = mpsc::channel(8);
        let (data_tx, data_rx) = mpsc::channel(8);
        let receiver_task = tokio::spawn(run_with_runtime(
            ReceiverConfig {
                session_id: 11,
                route,
                local_node_id: RECEIVER_NODE_ID,
                sink_buffer: None,
                sink_file: None,
                progress: None,
                peer_report_timeout_ms: 200,
                fec_enabled: false,
                cloudcast: None,
            },
            control_rx,
            data_rx,
            processors.clone(),
            Some(runtime_tx),
        ));

        control_tx
            .send(InboundFrame {
                bytes: lossless_session::encode_control(
                    11,
                    &LosslessSessionControl::Manifest {
                        manifest: LosslessSessionManifest {
                            block_size: 8,
                            total_bytes: 8,
                            total_blocks: 1,
                            mode: LosslessSessionMode::Plain,
                        },
                    },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .expect("manifest should reach receiver");

        let _ready = timeout(Duration::from_secs(2), packet_rx.recv())
            .await
            .expect("timed out waiting for Ready")
            .expect("packet capture closed unexpectedly");

        data_tx
            .send(InboundFrame {
                bytes: lossless_session::encode_block_data(11, 0, b"abcdefgh").into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .expect("block data should reach receiver");
        control_tx
            .send(InboundFrame {
                bytes: lossless_session::encode_control(
                    11,
                    &LosslessSessionControl::SourceDone { round_id: 0 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .expect("first SourceDone should reach receiver");

        assert_eq!(recv_plain_need(&mut packet_rx).await, NeedReport::Complete);
        assert!(
            timeout(Duration::from_millis(20), runtime_rx.recv())
                .await
                .is_err(),
            "runtime handoff must not start while the passive-complete receiver can still answer later rounds"
        );

        control_tx
            .send(InboundFrame {
                bytes: lossless_session::encode_control(
                    11,
                    &LosslessSessionControl::SourceDone { round_id: 1 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .expect("second SourceDone should reach receiver");

        assert_eq!(recv_plain_need(&mut packet_rx).await, NeedReport::Complete);
        assert!(
            timeout(Duration::from_millis(20), runtime_rx.recv())
                .await
                .is_err(),
            "runtime handoff must still wait while the live passive-complete receiver owns future-round replies"
        );

        drop(control_tx);
        drop(data_tx);

        let LosslessRuntimeMessage::ReceiverCompleted {
            session_id,
            replay,
            ack,
        } = timeout(Duration::from_secs(2), runtime_rx.recv())
            .await
            .expect("timed out waiting for replay handoff")
            .expect("runtime channel closed unexpectedly")
        else {
            panic!("unexpected runtime message");
        };
        assert_eq!(session_id, 11);
        assert_eq!(
            replay,
            CompletedReceiverReplay::Plain {
                round_id: 1,
                route,
                report: NeedReport::Complete,
            }
        );
        ack.send(()).expect("replay handoff should still await ack");

        receiver_task
            .await
            .expect("receiver task should exit cleanly after handoff")
            .expect("receiver should not fail");
    }

    #[tokio::test]
    async fn passive_complete_receiver_survives_past_peer_report_timeout_to_answer_later_round() {
        let cfg = LocalConfig {
            node_id: RECEIVER_NODE_ID,
            n_nodes: SOURCE_NODE_ID.max(RECEIVER_NODE_ID) + 1,
            num_packet_processors: 1,
            channel_capacity: 2048,
            user_space_base_addr: Ipv4Addr::new(10, 0, 0, 0),
            local_netmask: Ipv4Addr::new(255, 255, 255, 0),
            ..Default::default()
        };
        let processors = ProcessorHandle::new(cfg.clone());
        processors
            .update_routing_table(vec![RoutingTableEntry {
                route_id: 1,
                next_hops: vec![cfg.node_id],
                src_node_id: cfg.node_id,
                dst_node_id: SOURCE_NODE_ID,
                forward_mode: RouteForwardingMode::Unicast,
            }])
            .await;

        let route = crate::node::session::runtime::TransportRoute {
            src_ip: RECEIVER_NODE_ID.ip_addr(cfg.user_space_base_addr, cfg.local_netmask),
            dst_ip: SOURCE_NODE_ID.ip_addr(cfg.user_space_base_addr, cfg.local_netmask),
            src_port: 4754,
            dst_port: 5754,
        };
        let flow_id =
            Packet::flow_id_from_parts(route.src_ip, route.src_port, route.dst_ip, route.dst_port);
        let (packet_tx, mut packet_rx) = mpsc::channel(8);
        processors.connect_user_space_sender(flow_id, packet_tx);
        processors.sync_workers().await;

        let (runtime_tx, mut runtime_rx) = mpsc::channel(8);
        let (control_tx, control_rx) = mpsc::channel(8);
        let (data_tx, data_rx) = mpsc::channel(8);
        let receiver_task = tokio::spawn(run_with_runtime(
            ReceiverConfig {
                session_id: 12,
                route,
                local_node_id: RECEIVER_NODE_ID,
                sink_buffer: None,
                sink_file: None,
                progress: None,
                peer_report_timeout_ms: 200,
                fec_enabled: false,
                cloudcast: None,
            },
            control_rx,
            data_rx,
            processors.clone(),
            Some(runtime_tx),
        ));

        control_tx
            .send(InboundFrame {
                bytes: lossless_session::encode_control(
                    12,
                    &LosslessSessionControl::Manifest {
                        manifest: LosslessSessionManifest {
                            block_size: 8,
                            total_bytes: 8,
                            total_blocks: 1,
                            mode: LosslessSessionMode::Plain,
                        },
                    },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .expect("manifest should reach receiver");

        let _ready = timeout(Duration::from_secs(2), packet_rx.recv())
            .await
            .expect("timed out waiting for Ready")
            .expect("packet capture closed unexpectedly");

        data_tx
            .send(InboundFrame {
                bytes: lossless_session::encode_block_data(12, 0, b"abcdefgh").into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .expect("block data should reach receiver");
        control_tx
            .send(InboundFrame {
                bytes: lossless_session::encode_control(
                    12,
                    &LosslessSessionControl::SourceDone { round_id: 0 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .expect("first SourceDone should reach receiver");

        assert_eq!(recv_plain_need(&mut packet_rx).await, NeedReport::Complete);
        tokio::time::sleep(
            crate::node::session::timing::peer_report_timeout() + Duration::from_millis(25),
        )
        .await;
        assert!(
            matches!(
                runtime_rx.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ),
            "receiver should remain live past the sender peer-report timeout budget"
        );

        control_tx
            .send(InboundFrame {
                bytes: lossless_session::encode_control(
                    12,
                    &LosslessSessionControl::SourceDone { round_id: 1 },
                )
                .into(),
                peer_id: Some(SOURCE_NODE_ID),
            })
            .await
            .expect("second SourceDone should reach receiver");
        assert_eq!(recv_plain_need(&mut packet_rx).await, NeedReport::Complete);

        drop(control_tx);
        drop(data_tx);

        let LosslessRuntimeMessage::ReceiverCompleted {
            session_id,
            replay,
            ack,
        } = timeout(Duration::from_secs(2), runtime_rx.recv())
            .await
            .expect("timed out waiting for replay handoff")
            .expect("runtime channel closed unexpectedly")
        else {
            panic!("unexpected runtime message");
        };
        assert_eq!(session_id, 12);
        assert_eq!(
            replay,
            CompletedReceiverReplay::Plain {
                round_id: 1,
                route,
                report: NeedReport::Complete,
            }
        );
        ack.send(()).expect("replay handoff should still await ack");

        receiver_task
            .await
            .expect("receiver task should exit cleanly after handoff")
            .expect("receiver should not fail");
    }

    async fn plain_test_receiver(
        total_blocks: u64,
        complete_blocks: BTreeSet<u64>,
    ) -> (SessionReceiver, mpsc::Receiver<Packet>) {
        let cfg = LocalConfig {
            node_id: RECEIVER_NODE_ID,
            n_nodes: SOURCE_NODE_ID.max(RECEIVER_NODE_ID) + 1,
            num_packet_processors: 1,
            channel_capacity: 2048,
            user_space_base_addr: Ipv4Addr::new(10, 0, 0, 0),
            local_netmask: Ipv4Addr::new(255, 255, 255, 0),
            ..Default::default()
        };
        let processors = ProcessorHandle::new(cfg.clone());
        processors
            .update_routing_table(vec![RoutingTableEntry {
                route_id: 1,
                next_hops: vec![cfg.node_id],
                src_node_id: cfg.node_id,
                dst_node_id: SOURCE_NODE_ID,
                forward_mode: RouteForwardingMode::Unicast,
            }])
            .await;

        let route = crate::node::session::runtime::TransportRoute {
            src_ip: RECEIVER_NODE_ID.ip_addr(cfg.user_space_base_addr, cfg.local_netmask),
            dst_ip: SOURCE_NODE_ID.ip_addr(cfg.user_space_base_addr, cfg.local_netmask),
            src_port: 4750,
            dst_port: 5750,
        };
        let flow_id =
            Packet::flow_id_from_parts(route.src_ip, route.src_port, route.dst_ip, route.dst_port);
        let (packet_tx, packet_rx) = mpsc::channel(8);
        processors.connect_user_space_sender(flow_id, packet_tx);
        processors.sync_workers().await;

        (
            SessionReceiver {
                shared: ReceiverShared {
                    session_id: 8,
                    route,
                    local_node_id: RECEIVER_NODE_ID,
                    cfg: ReceiverConfig {
                        session_id: 8,
                        route,
                        local_node_id: RECEIVER_NODE_ID,
                        sink_buffer: None,
                        sink_file: None,
                        progress: None,
                        peer_report_timeout_ms: 200,
                        fec_enabled: false,
                        cloudcast: None,
                    },
                    processors,
                    manifest: Some(LosslessSessionManifest {
                        block_size: 8,
                        total_bytes: total_blocks * 8,
                        total_blocks,
                        mode: LosslessSessionMode::Plain,
                    }),
                    plan: BlockPlan::new(total_blocks * 8, 8).ok(),
                    complete_blocks,
                },
                mode: Some(ReceiverMode::Plain(PlainReceiver::default())),
                lifecycle: ReceiverLifecycle::Active,
                passive_complete_deadline: None,
                pending_control_frames: VecDeque::new(),
                invalid_frames: 0,
            },
            packet_rx,
        )
    }

    async fn fec_test_receiver(
        total_bytes: u64,
        complete_blocks: BTreeSet<u64>,
        blocks: BTreeMap<u64, BTreeMap<u32, Vec<u8>>>,
    ) -> (SessionReceiver, mpsc::Receiver<Packet>) {
        let cfg = LocalConfig {
            node_id: RECEIVER_NODE_ID,
            n_nodes: SOURCE_NODE_ID.max(RECEIVER_NODE_ID) + 1,
            num_packet_processors: 1,
            channel_capacity: 2048,
            user_space_base_addr: Ipv4Addr::new(10, 0, 0, 0),
            local_netmask: Ipv4Addr::new(255, 255, 255, 0),
            ..Default::default()
        };
        let processors = ProcessorHandle::new(cfg.clone());
        processors
            .update_routing_table(vec![RoutingTableEntry {
                route_id: 1,
                next_hops: vec![cfg.node_id],
                src_node_id: cfg.node_id,
                dst_node_id: SOURCE_NODE_ID,
                forward_mode: RouteForwardingMode::Unicast,
            }])
            .await;

        let route = crate::node::session::runtime::TransportRoute {
            src_ip: RECEIVER_NODE_ID.ip_addr(cfg.user_space_base_addr, cfg.local_netmask),
            dst_ip: SOURCE_NODE_ID.ip_addr(cfg.user_space_base_addr, cfg.local_netmask),
            src_port: 4752,
            dst_port: 5752,
        };
        let flow_id =
            Packet::flow_id_from_parts(route.src_ip, route.src_port, route.dst_ip, route.dst_port);
        let (packet_tx, packet_rx) = mpsc::channel(8);
        processors.connect_user_space_sender(flow_id, packet_tx);
        processors.sync_workers().await;

        let plan = BlockPlan::new(total_bytes, 8).expect("valid plan");
        let geometry = plan.symbol_geometry(4).expect("valid geometry");

        let mut fec = FecReceiver::new(geometry);
        fec.blocks = blocks
            .into_iter()
            .map(|(block_id, symbols)| (block_id, FecBlockState { symbols }))
            .collect();

        (
            SessionReceiver {
                shared: ReceiverShared {
                    session_id: 10,
                    route,
                    local_node_id: RECEIVER_NODE_ID,
                    cfg: ReceiverConfig {
                        session_id: 10,
                        route,
                        local_node_id: RECEIVER_NODE_ID,
                        sink_buffer: None,
                        sink_file: None,
                        progress: None,
                        peer_report_timeout_ms: 200,
                        fec_enabled: true,
                        cloudcast: None,
                    },
                    processors,
                    manifest: Some(LosslessSessionManifest {
                        block_size: 8,
                        total_bytes,
                        total_blocks: plan.total_blocks(),
                        mode: LosslessSessionMode::Fec(
                            nextmini_messages::lossless_session::LosslessSessionFecMode::new_raptorq(
                                4,
                                vec![0, 1],
                            ),
                        ),
                    }),
                    plan: Some(plan),
                    complete_blocks,
                },
                mode: Some(ReceiverMode::Fec(fec)),
                lifecycle: ReceiverLifecycle::Active,
                passive_complete_deadline: None,
                pending_control_frames: VecDeque::new(),
            invalid_frames: 0,
            },
            packet_rx,
        )
    }

    async fn recv_plain_need(packet_rx: &mut mpsc::Receiver<Packet>) -> NeedReport {
        let packet = timeout(Duration::from_secs(2), packet_rx.recv())
            .await
            .expect("timed out waiting for plain need")
            .expect("packet capture closed unexpectedly");
        let payload = packet
            .tcp_payload()
            .expect("plain need packet should include payload");
        let (_, control) =
            lossless_session::decode_control(payload).expect("plain need should decode");
        let LosslessSessionControl::Need { report, .. } = control else {
            panic!("unexpected control frame: {control:?}");
        };
        report
    }

    async fn recv_fec_need(packet_rx: &mut mpsc::Receiver<Packet>) -> NeedReport {
        let packet = timeout(Duration::from_secs(2), packet_rx.recv())
            .await
            .expect("timed out waiting for fec need")
            .expect("packet capture closed unexpectedly");
        let payload = packet
            .tcp_payload()
            .expect("fec need packet should include payload");
        let (_, control) =
            lossless_session::decode_control(payload).expect("fec need should decode");
        let LosslessSessionControl::Need { report, .. } = control else {
            panic!("unexpected control frame: {control:?}");
        };
        report
    }
}
