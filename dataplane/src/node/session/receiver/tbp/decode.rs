//! `SessionDecodeWorker`: one task per TBP receiver session consuming `decode_tx` in FIFO order.
//!
//! Symbols are copied into the compact per-block arena of the shared [`FecBlockAssembler`] and
//! the network frame is dropped right after the copy (`pinned_rx_bytes` falls back), blocks are
//! decoded once `K` distinct ESIs are present, written to the sinks or verified against the
//! synthetic generator, and published in `complete_blocks_bitset`.
//! `EvaluateSourceDone` is answered strictly after every symbol queued before it was applied.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use nextmini_messages::lossless_session::{
    LosslessSessionControl, NeedBlock, NeedReport, max_fec_need_blocks,
};

use crate::node::NodeId;
use crate::node::packet::{LOSSLESS_TRANSPORT_OVERHEAD, MAX_FRAMED_PACKET_SIZE};
use crate::node::session::fast_path::{
    DecodeWorkItem, RawBlockSymbol, SessionFastPath, TbpControlSender, TbpFaultReason,
};
use crate::node::session::plan::{BlockPlan, SymbolGeometry};
use crate::node::session::receiver::fec_assembler::{FecBlockAssembler, SymbolInsert};
use crate::node::session::synthetic::first_synthetic_mismatch;

use super::{RoundTracker, TbpReceiverSinks, TbpSessionStats};

pub(super) struct DecodeWorkerContext {
    pub(super) fast_path: Arc<SessionFastPath>,
    pub(super) plan: BlockPlan,
    pub(super) geometry: SymbolGeometry,
    pub(super) sinks: TbpReceiverSinks,
    pub(super) control: Arc<dyn TbpControlSender>,
    pub(super) source_node: NodeId,
    pub(super) stats: Arc<TbpSessionStats>,
    pub(super) rounds: Arc<RoundTracker>,
    pub(super) decode_delay: Option<Duration>,
}

pub(super) async fn run_decode_worker(
    ctx: DecodeWorkerContext,
    mut decode_rx: mpsc::UnboundedReceiver<DecodeWorkItem>,
    shutdown: CancellationToken,
) {
    let mut worker = SessionDecodeWorker::new(ctx);
    loop {
        let item = tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            item = decode_rx.recv() => item,
        };
        let Some(item) = item else {
            break;
        };
        match item {
            DecodeWorkItem::Symbol(symbol) => worker.apply_symbol(symbol).await,
            DecodeWorkItem::EvaluateSourceDone { round_id } => {
                worker.evaluate_source_done(round_id)
            }
        }
    }
    // Release every symbol still queued so the gauges return to 0. `close()` makes further
    // sends fail (the producer then subtracts its own gauges), and `recv()` after `close()`
    // yields every message whose send already reserved a slot before returning `None`, so a
    // producer racing the shutdown is never missed (`try_recv` could see `Empty` before such
    // a message is pushed).
    decode_rx.close();
    while let Some(item) = decode_rx.recv().await {
        if let DecodeWorkItem::Symbol(symbol) = item {
            worker.release_frame(symbol.payload, symbol.frame_len);
        }
    }
    debug!(
        session_id = worker.ctx.fast_path.session_id,
        completed_blocks = worker.completed_blocks,
        peak_queued_decode_bytes = worker.peak_queued_decode_bytes,
        peak_pinned_rx_bytes = worker.peak_pinned_rx_bytes,
        assembler = ?worker.assembler.stats(),
        "TBP decode worker stopped"
    );
}

struct SessionDecodeWorker {
    ctx: DecodeWorkerContext,
    assembler: FecBlockAssembler,
    completed_blocks: u64,
    first_payload_marked: bool,
    /// Peaks of the decode memory gauges (the producer only adds, this worker only subtracts,
    /// so each peak is observed right before one of this worker's subtractions).
    peak_queued_decode_bytes: u64,
    peak_pinned_rx_bytes: u64,
}

impl SessionDecodeWorker {
    fn new(ctx: DecodeWorkerContext) -> Self {
        let assembler = FecBlockAssembler::new(ctx.geometry);
        Self {
            ctx,
            assembler,
            completed_blocks: 0,
            first_payload_marked: false,
            peak_queued_decode_bytes: 0,
            peak_pinned_rx_bytes: 0,
        }
    }

    /// Releases the symbol's network frame and updates the decode memory gauges and peaks.
    fn release_frame(&mut self, payload: Bytes, frame_len: usize) {
        let fast_path = &self.ctx.fast_path;
        let queued = fast_path
            .queued_decode_bytes
            .fetch_sub(payload.len() as u64, Ordering::Relaxed);
        drop(payload);
        let pinned = fast_path
            .pinned_rx_bytes
            .fetch_sub(frame_len as u64, Ordering::Relaxed);
        if queued > self.peak_queued_decode_bytes {
            self.peak_queued_decode_bytes = queued;
            self.ctx
                .stats
                .peak_queued_decode_bytes
                .fetch_max(queued, Ordering::Relaxed);
        }
        if pinned > self.peak_pinned_rx_bytes {
            self.peak_pinned_rx_bytes = pinned;
            self.ctx
                .stats
                .peak_pinned_rx_bytes
                .fetch_max(pinned, Ordering::Relaxed);
        }
    }

    async fn apply_symbol(&mut self, symbol: RawBlockSymbol) {
        let fast_path = Arc::clone(&self.ctx.fast_path);
        let RawBlockSymbol {
            block_id,
            symbol_id,
            payload,
            frame_len,
        } = symbol;
        let inserted = (!fast_path.is_block_complete(block_id))
            .then(|| self.assembler.insert_symbol(block_id, symbol_id, &payload));
        // copied into the block arena (or not needed): the network frame goes now
        self.release_frame(payload, frame_len);
        match inserted {
            Some(SymbolInsert::Accepted) => {}
            Some(SymbolInsert::AllocationFailed) => {
                // the block can never complete: fail now instead of stalling until the watchdog
                if !fast_path.is_faulted() {
                    error!(
                        session_id = fast_path.session_id,
                        block_id,
                        allocation_failures = self.assembler.stats().allocation_failures,
                        "TBP receiver could not allocate a block arena; faulting the session"
                    );
                }
                fast_path.fault(TbpFaultReason::AllocationFailed);
                return;
            }
            Some(SymbolInsert::Duplicate | SymbolInsert::WrongSize) | None => return,
        }
        if !self.first_payload_marked {
            self.first_payload_marked = true;
            if let Some(progress) = &self.ctx.sinks.progress {
                progress.mark_first_payload_unit();
            }
        }
        if self.assembler.present_symbols(block_id) < self.ctx.geometry.source_symbols() {
            return;
        }
        let Some(block_len) = self.ctx.plan.block_len(block_id) else {
            return;
        };
        if let Some(delay) = self.ctx.decode_delay {
            tokio::time::sleep(delay).await;
        }
        let Some(block) = self
            .assembler
            .try_decode(fast_path.session_id, block_id, block_len)
        else {
            return;
        };
        self.commit_block(block_id, block).await;
    }

    async fn commit_block(&mut self, block_id: u64, block: Vec<u8>) {
        let fast_path = Arc::clone(&self.ctx.fast_path);
        let session_id = fast_path.session_id;
        self.assembler.remove_block(block_id);
        if self.ctx.sinks.verify_synthetic {
            let offset = self.ctx.plan.block_offset(block_id).unwrap_or_default();
            match first_synthetic_mismatch(offset, &block) {
                None => {
                    self.ctx
                        .stats
                        .synthetic_verified_blocks
                        .fetch_add(1, Ordering::Relaxed);
                }
                Some(index) => {
                    self.ctx
                        .stats
                        .synthetic_mismatch_blocks
                        .fetch_add(1, Ordering::Relaxed);
                    if let Some(progress) = &self.ctx.sinks.progress {
                        progress.record_synthetic_mismatch();
                    }
                    error!(
                        session_id,
                        block_id,
                        object_offset = offset + index as u64,
                        "TBP receiver decoded block does not match the synthetic payload"
                    );
                }
            }
        }
        if (self.ctx.sinks.sink_buffer.is_some() || self.ctx.sinks.sink_file.is_some())
            && !super::super::write_block_to_sinks(
                session_id,
                self.ctx.plan,
                self.ctx.sinks.sink_buffer.as_ref(),
                self.ctx.sinks.sink_file.as_ref(),
                block_id,
                &block,
            )
            .await
        {
            // never mark the block (or the object) complete: `object_complete` and
            // `Need(Complete)` promise that every block reached the sinks
            error!(
                session_id,
                block_id, "TBP receiver could not write a decoded block to its sink; faulting"
            );
            fast_path.fault(TbpFaultReason::SinkWriteFailed);
            return;
        }
        if !fast_path.mark_block_complete(block_id) {
            return;
        }
        self.ctx
            .stats
            .decoded_blocks
            .fetch_add(1, Ordering::Relaxed);
        self.completed_blocks += 1;
        if self.completed_blocks == fast_path.total_blocks {
            fast_path.all_blocks_decoded.store(true, Ordering::SeqCst);
            if let Some(progress) = &self.ctx.sinks.progress {
                progress.mark_object_complete();
            }
            fast_path.report_wakeup.notify_one();
            if fast_path.barrier_pending.load(Ordering::SeqCst) {
                fast_path.barrier_wakeup.notify_one();
            }
            info!(
                session_id,
                total_blocks = fast_path.total_blocks,
                "TBP receiver decoded the whole object"
            );
        }
    }

    fn need_report(&self) -> NeedReport {
        let fast_path = &self.ctx.fast_path;
        if fast_path.all_blocks_decoded.load(Ordering::Acquire)
            || self.completed_blocks >= fast_path.total_blocks
        {
            return NeedReport::Complete;
        }
        let max_blocks = max_fec_need_blocks(MAX_FRAMED_PACKET_SIZE, LOSSLESS_TRANSPORT_OVERHEAD)
            .expect("lossless transport must fit a FEC Need frame");
        let mut blocks = Vec::new();
        for block_id in 0..fast_path.total_blocks {
            if fast_path.is_block_complete(block_id) {
                continue;
            }
            blocks.push(NeedBlock {
                block_id,
                deficit_symbols: self.assembler.block_deficit(block_id),
            });
            if blocks.len() == max_blocks {
                break;
            }
        }
        NeedReport::Fec { blocks }
    }

    fn evaluate_source_done(&self, round_id: u32) {
        let session_id = self.ctx.fast_path.session_id;
        if self.ctx.rounds.is_stale(round_id) {
            debug!(
                session_id,
                round_id, "TBP decode worker skipped stale SourceDone evaluation"
            );
            return;
        }
        let report = self.need_report();
        debug!(session_id, round_id, report = ?report, "TBP receiver answering SourceDone");
        let need = LosslessSessionControl::Need { round_id, report };
        match self
            .ctx
            .control
            .send_control(session_id, self.ctx.source_node, &need)
        {
            Ok(()) => {
                self.ctx.stats.needs_sent.fetch_add(1, Ordering::Relaxed);
            }
            Err(err) => {
                self.ctx
                    .stats
                    .control_send_errors
                    .fetch_add(1, Ordering::Relaxed);
                warn!(session_id, round_id, error = %err, "TBP receiver failed to send Need");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::session::fast_path::SymbolOutcome;
    use crate::node::session::tbp_test_support::{
        ManifestSpec, RecordingControl, SOURCE_NODE, TestEdges, framed_symbol,
        synthetic_source_symbols,
    };

    const SESSION_ID: u64 = 0xDEC0_0001;
    const RECEIVER_NODE: NodeId = 2;
    const BLOCK_SIZE: u32 = 256;
    const SYMBOLS_PER_BLOCK: u32 = 4;
    const BLOCKS: u64 = 6;

    struct Fixture {
        ctx: DecodeWorkerContext,
        decode_rx: mpsc::UnboundedReceiver<DecodeWorkItem>,
        edges: Arc<TestEdges>,
    }

    fn fixture() -> Fixture {
        let total_bytes = BLOCKS * u64::from(BLOCK_SIZE);
        let manifest = ManifestSpec::family(total_bytes, BLOCK_SIZE, SYMBOLS_PER_BLOCK).build();
        let (decode_tx, decode_rx) = mpsc::unbounded_channel();
        let fast_path = SessionFastPath::from_manifest(
            SESSION_ID,
            RECEIVER_NODE,
            true,
            &manifest,
            1 << 40,
            Some(decode_tx),
        )
        .expect("fast path")
        .with_source_node(SOURCE_NODE);
        let plan = BlockPlan::new(total_bytes, BLOCK_SIZE as usize).expect("plan");
        let geometry = plan.symbol_geometry(SYMBOLS_PER_BLOCK).expect("geometry");
        let (control, _sent_rx) = RecordingControl::new();
        Fixture {
            ctx: DecodeWorkerContext {
                fast_path: Arc::new(fast_path),
                plan,
                geometry,
                sinks: TbpReceiverSinks::default(),
                control,
                source_node: SOURCE_NODE,
                stats: Arc::new(TbpSessionStats::default()),
                rounds: Arc::new(RoundTracker::default()),
                decode_delay: None,
            },
            decode_rx,
            edges: TestEdges::new(&[3, 4]),
        }
    }

    /// Feeds every systematic symbol through the fast path (which counts them in the gauges).
    fn feed_all(fast_path: &SessionFastPath, edges: &TestEdges) -> usize {
        let symbols = synthetic_source_symbols(
            BLOCKS * u64::from(BLOCK_SIZE),
            BLOCK_SIZE as usize,
            SYMBOLS_PER_BLOCK as usize,
        );
        for (block_id, esi, payload) in &symbols {
            let symbol = framed_symbol(SESSION_ID, *block_id, *esi, 0, 0, payload);
            let outcome = fast_path.handle_block_symbol(
                &symbol.framed,
                symbol.payload_range,
                &symbol.symbol,
                edges,
                None,
            );
            assert!(
                matches!(outcome, SymbolOutcome::Forwarded { .. }),
                "{outcome:?}"
            );
        }
        symbols.len()
    }

    /// A worker stopped while symbols are still queued releases every one of them: both
    /// decode memory gauges return to exactly 0.
    #[tokio::test]
    async fn shutdown_with_queued_symbols_releases_every_frame() {
        let Fixture {
            ctx,
            decode_rx,
            edges,
        } = fixture();
        let fast_path = Arc::clone(&ctx.fast_path);
        let fed = feed_all(&fast_path, &edges);
        assert!(fed > 0);
        assert!(fast_path.queued_decode_bytes.load(Ordering::Relaxed) > 0);
        assert!(fast_path.pinned_rx_bytes.load(Ordering::Relaxed) > 0);

        let shutdown = CancellationToken::new();
        shutdown.cancel();
        tokio::time::timeout(
            Duration::from_secs(5),
            run_decode_worker(ctx, decode_rx, shutdown),
        )
        .await
        .expect("worker stops");

        assert_eq!(fast_path.queued_decode_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(fast_path.pinned_rx_bytes.load(Ordering::Relaxed), 0);
        assert!(
            !fast_path.all_blocks_decoded.load(Ordering::Acquire),
            "a cancelled worker only releases queued symbols"
        );
        // late producers see a closed channel and undo their own accounting
        let symbol = framed_symbol(SESSION_ID, 0, 0, 0, 0, &[0u8; 64]);
        fast_path.handle_block_symbol(
            &symbol.framed,
            symbol.payload_range,
            &symbol.symbol,
            edges.as_ref(),
            None,
        );
        assert_eq!(fast_path.queued_decode_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(fast_path.pinned_rx_bytes.load(Ordering::Relaxed), 0);
    }

    /// An arena allocation failure faults the session at once (its block could never complete).
    #[tokio::test]
    async fn arena_allocation_failure_faults_the_session() {
        let Fixture {
            ctx,
            mut decode_rx,
            edges,
        } = fixture();
        let fast_path = Arc::clone(&ctx.fast_path);
        let mut worker = SessionDecodeWorker::new(ctx);
        worker.assembler.fail_allocations = true;
        let symbol = framed_symbol(SESSION_ID, 1, 0, 0, 0, &[7u8; 64]);
        fast_path.handle_block_symbol(
            &symbol.framed,
            symbol.payload_range,
            &symbol.symbol,
            edges.as_ref(),
            None,
        );
        let Ok(DecodeWorkItem::Symbol(queued)) = decode_rx.try_recv() else {
            panic!("the fast path queues the symbol for decode");
        };
        assert!(!fast_path.is_faulted());
        worker.apply_symbol(queued).await;
        assert!(fast_path.is_faulted());
        assert_eq!(
            fast_path.fault_reason(),
            Some(TbpFaultReason::AllocationFailed)
        );
        assert_eq!(worker.assembler.stats().allocation_failures, 1);
        assert_eq!(worker.completed_blocks, 0);
        assert_eq!(fast_path.queued_decode_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(fast_path.pinned_rx_bytes.load(Ordering::Relaxed), 0);
    }
}
