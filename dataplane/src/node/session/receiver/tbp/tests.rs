use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use nextmini_messages::lossless_session::{
    LosslessSessionControl, LosslessSessionManifest, NeedBlock, NeedReport, TbpTreeMode,
};

use super::reporter::{TbpReporter, run_reporter};
use super::*;
use crate::node::session::fast_path::{
    LosslessFastPathRegistry, SessionFastPath, SymbolOutcome, TbpFaultReason,
};
use crate::node::session::fec::{BlockParams, Encoder, block_seed};
use crate::node::session::runtime::ReceiverProgress;
use crate::node::session::tbp_test_support::{
    ManifestSpec, RecordingControl, SOURCE_NODE, SentControl, TestEdges, XorShift, control_frame,
    framed_symbol, next_control, next_non_report, synthetic_source_symbols, test_services,
};

const RECEIVER_NODE: NodeId = 2;
const RELAY_NODE: NodeId = 5;

fn quiet_params() -> LosslessTbpParams {
    // Periodic and m-triggered reports effectively off so tests see only explicit frames.
    LosslessTbpParams {
        report_period_s: 3600.0,
        report_m: 1 << 40,
        ..LosslessTbpParams::default()
    }
}

struct Harness {
    session_id: SessionId,
    control_tx: mpsc::Sender<InboundFrame>,
    control: Arc<RecordingControl>,
    sent_rx: mpsc::UnboundedReceiver<SentControl>,
    registry: Arc<LosslessFastPathRegistry>,
    edges: Arc<TestEdges>,
    stats: Arc<TbpSessionStats>,
    task: JoinHandle<SessionOutcome>,
}

struct HarnessSpec {
    session_id: SessionId,
    local_node_id: NodeId,
    role: TbpSessionRole,
    params: LosslessTbpParams,
    peer_report_timeout: Duration,
    decode_delay: Option<Duration>,
    live_edges: Vec<NodeId>,
}

impl HarnessSpec {
    fn receiver(session_id: SessionId, sinks: TbpReceiverSinks) -> Self {
        Self {
            session_id,
            local_node_id: RECEIVER_NODE,
            role: TbpSessionRole::Receiver(sinks),
            params: quiet_params(),
            peer_report_timeout: Duration::from_secs(60),
            decode_delay: None,
            live_edges: vec![1, 3, 4, 5],
        }
    }
}

fn spawn_session(spec: HarnessSpec) -> Harness {
    let (control, sent_rx) = RecordingControl::new();
    let edges = TestEdges::new(&spec.live_edges);
    let services = test_services(spec.local_node_id, Arc::clone(&control), Arc::clone(&edges));
    let registry = Arc::clone(&services.registry);
    let stats = Arc::new(TbpSessionStats::default());
    let (control_tx, control_rx) = mpsc::channel(64);
    let task = tokio::spawn(run_tbp_session(
        TbpSessionConfig {
            session_id: spec.session_id,
            local_node_id: spec.local_node_id,
            role: spec.role,
            params: spec.params,
            peer_report_timeout: spec.peer_report_timeout,
            max_rtt: Duration::ZERO,
            services,
            stats: Arc::clone(&stats),
            decode_delay: spec.decode_delay,
            cancel: CancellationToken::new(),
        },
        control_rx,
    ));
    Harness {
        session_id: spec.session_id,
        control_tx,
        control,
        sent_rx,
        registry,
        edges,
        stats,
        task,
    }
}

impl Harness {
    async fn send(&self, control: LosslessSessionControl) {
        self.control_tx
            .send(control_frame(self.session_id, &control))
            .await
            .expect("session inbox open");
    }

    async fn install(&mut self, manifest: &LosslessSessionManifest) -> Arc<SessionFastPath> {
        self.send(LosslessSessionControl::Manifest {
            manifest: manifest.clone(),
        })
        .await;
        // No separate Ready; the first report (`receiver: true`) acknowledges the manifest
        let report = next_control(&mut self.sent_rx).await;
        assert_eq!(report.dst_node, SOURCE_NODE);
        assert_eq!(report.session_id, self.session_id);
        assert!(
            matches!(
                report.control,
                LosslessSessionControl::TbpReport {
                    report_seq: 1,
                    receiver: true,
                    ..
                }
            ),
            "the first control frame is the receiver's TbpReport: {report:?}"
        );
        self.registry
            .get(self.session_id)
            .expect("fast path registered before the first report")
    }

    fn feed(&self, fast_path: &SessionFastPath, block_id: u64, esi: u32, payload: &[u8]) {
        let symbol = framed_symbol(self.session_id, block_id, esi, 0, 0, payload);
        let outcome = fast_path.handle_block_symbol(
            &symbol.framed,
            symbol.payload_range,
            &symbol.symbol,
            self.edges.as_ref(),
            None,
        );
        assert!(
            matches!(outcome, SymbolOutcome::Forwarded { .. }),
            "{outcome:?}"
        );
    }

    async fn finish(self) -> SessionOutcome {
        tokio::time::timeout(Duration::from_secs(5), self.task)
            .await
            .expect("session finished")
            .expect("session task")
    }
}

async fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// A SourceDone barrier for `S_0 = 1003` (not a multiple of `report_m`) releases as soon
/// as the 1003rd symbol is counted, and the Need is computed only after the decode worker
/// applied all 1003 symbols (exact deficits, no false Need).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h1_h2_barrier_releases_promptly_without_false_deficits() {
    const K: u32 = 11;
    const SYMBOL: usize = 16;
    const SENT: u64 = 1003; // 91 full blocks + 2 symbols of block 91
    const BLOCKS: u64 = 100;
    let mut rng = XorShift(0x9E37_79B9_7F4A_7C15);
    let mut spec =
        ManifestSpec::family(BLOCKS * u64::from(K) * SYMBOL as u64, K * SYMBOL as u32, K);
    spec.family_trees = vec![(0, vec![(1, 2), (2, 3)])];
    let manifest = spec.build();
    let expected = NeedReport::Fec {
        blocks: std::iter::once(NeedBlock {
            block_id: 91,
            deficit_symbols: 9,
        })
        .chain((92..BLOCKS).map(|block_id| NeedBlock {
            block_id,
            deficit_symbols: K as u16,
        }))
        .collect(),
    };

    for iteration in 0..40u64 {
        let session_id = 0xB1_0000 + iteration;
        let mut harness = spawn_session(HarnessSpec::receiver(
            session_id,
            TbpReceiverSinks::default(),
        ));
        let fast_path = harness.install(&manifest).await;
        let source_done_at = rng.below(SENT + 1);
        let jitter_seed = rng.next();
        let control_tx = harness.control_tx.clone();
        let edges = Arc::clone(&harness.edges);
        let producer_fast_path = Arc::clone(&fast_path);
        let producer = std::thread::spawn(move || {
            let mut jitter = XorShift(jitter_seed | 1);
            let source_done = control_frame(
                session_id,
                &LosslessSessionControl::SourceDone {
                    round_id: 0,
                    per_tree_sent: vec![(0, SENT)],
                },
            );
            let mut source_done = Some(source_done);
            let mut last_counted_at = None;
            for index in 0..SENT {
                if index == source_done_at {
                    control_tx
                        .blocking_send(source_done.take().expect("sent once"))
                        .expect("inbox open");
                }
                let block_id = index / u64::from(K);
                let esi = (index % u64::from(K)) as u32;
                let symbol = framed_symbol(session_id, block_id, esi, 0, 0, &[esi as u8; SYMBOL]);
                producer_fast_path.handle_block_symbol(
                    &symbol.framed,
                    symbol.payload_range,
                    &symbol.symbol,
                    edges.as_ref(),
                    None,
                );
                last_counted_at = Some(std::time::Instant::now());
                match jitter.below(8) {
                    0 => std::thread::yield_now(),
                    1 => std::thread::sleep(Duration::from_micros(jitter.below(50))),
                    _ => {}
                }
            }
            if let Some(frame) = source_done {
                control_tx.blocking_send(frame).expect("inbox open");
            }
            last_counted_at.expect("symbols sent")
        });

        let need = next_non_report(&mut harness.sent_rx).await;
        let need_at = std::time::Instant::now();
        let last_counted_at = producer.join().expect("producer thread");
        assert_eq!(
            need.control,
            LosslessSessionControl::Need {
                round_id: 0,
                report: expected.clone()
            },
            "iteration {iteration}: Need must reflect all {SENT} symbols"
        );
        let release_latency = need_at.saturating_duration_since(last_counted_at);
        assert!(
            release_latency < Duration::from_millis(500),
            "iteration {iteration}: barrier released after {release_latency:?} (watchdog is 2 s)"
        );
        assert!(!fast_path.barrier_pending.load(Ordering::SeqCst));
        assert_eq!(fast_path.rx_tree_count(0), SENT);
        assert_eq!(harness.stats.decoded_blocks.load(Ordering::Relaxed), 91);
        assert_eq!(
            harness.edges.pushed(3),
            SENT,
            "receiver relays every symbol"
        );
        harness
            .send(LosslessSessionControl::SessionEnd {
                ctrl_seq: 1,
                flags: 0,
            })
            .await;
        assert_eq!(harness.finish().await, SessionOutcome::Aborted);
    }
}

/// A decode worker that needs 50 ms per block never slows the fast path; the decode
/// backlog gauge rises, then drains to zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_decode_never_blocks_fast_path_forwarding() {
    const BLOCKS: u64 = 10;
    let mut spec = HarnessSpec::receiver(
        0xB2_0001,
        TbpReceiverSinks {
            progress: Some(Arc::new(ReceiverProgress::for_synthetic_payload(
                BLOCKS * 256,
            ))),
            ..TbpReceiverSinks::default()
        },
    );
    spec.decode_delay = Some(Duration::from_millis(50));
    let mut harness = spawn_session(spec);
    let manifest = ManifestSpec::family(BLOCKS * 256, 256, 4).build();
    let fast_path = harness.install(&manifest).await;
    let symbols = synthetic_source_symbols(BLOCKS * 256, 256, 4);

    let started = std::time::Instant::now();
    for (block_id, esi, payload) in &symbols {
        harness.feed(&fast_path, *block_id, *esi, payload);
    }
    let forward_elapsed = started.elapsed();
    let backlog = fast_path.queued_decode_bytes.load(Ordering::Relaxed);
    let pinned = fast_path.pinned_rx_bytes.load(Ordering::Relaxed);

    assert!(
        forward_elapsed < Duration::from_millis(50),
        "fast path took {forward_elapsed:?} for {} symbols while decode needs {} ms",
        symbols.len(),
        BLOCKS * 50
    );
    assert_eq!(harness.edges.pushed(3), symbols.len() as u64);
    assert_eq!(harness.edges.pushed(4), symbols.len() as u64);
    assert!(
        backlog >= 36 * 64,
        "decode backlog gauge must reflect queued symbols, got {backlog}"
    );
    assert!(
        pinned > backlog,
        "queued symbols pin their whole frames: pinned {pinned}, payload backlog {backlog}"
    );
    assert!(!fast_path.all_blocks_decoded.load(Ordering::Acquire));

    wait_until("all blocks decoded", || {
        fast_path.all_blocks_decoded.load(Ordering::Acquire)
    })
    .await;
    assert!(
        started.elapsed() >= Duration::from_millis(BLOCKS * 50 - 10),
        "decode hook must have slowed the worker"
    );
    assert_eq!(fast_path.queued_decode_bytes.load(Ordering::Relaxed), 0);
    assert_eq!(
        fast_path.pinned_rx_bytes.load(Ordering::Relaxed),
        0,
        "decoded symbols release their frames"
    );
    let peak_queued = harness
        .stats
        .peak_queued_decode_bytes
        .load(Ordering::Relaxed);
    let peak_pinned = harness.stats.peak_pinned_rx_bytes.load(Ordering::Relaxed);
    assert!(
        peak_queued >= backlog && peak_pinned >= pinned && peak_pinned > peak_queued,
        "peaks: queued {peak_queued} (>= {backlog}), pinned {peak_pinned} (>= {pinned})"
    );
    harness
        .send(LosslessSessionControl::SessionEnd {
            ctrl_seq: 1,
            flags: 0,
        })
        .await;
    assert_eq!(harness.finish().await, SessionOutcome::Completed);
}

/// An `Abort` that tears the session down while the (slowed) decode worker
/// still has a backlog releases every queued symbol, so both decode gauges end at exactly 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mid_stream_teardown_releases_queued_decode_symbols() {
    const BLOCKS: u64 = 10;
    let mut spec = HarnessSpec::receiver(0xB2_0002, TbpReceiverSinks::default());
    spec.decode_delay = Some(Duration::from_millis(40));
    let mut harness = spawn_session(spec);
    let manifest = ManifestSpec::family(BLOCKS * 256, 256, 4).build();
    let fast_path = harness.install(&manifest).await;
    for (block_id, esi, payload) in &synthetic_source_symbols(BLOCKS * 256, 256, 4) {
        harness.feed(&fast_path, *block_id, *esi, payload);
    }
    assert!(fast_path.queued_decode_bytes.load(Ordering::Relaxed) > 0);
    assert!(fast_path.pinned_rx_bytes.load(Ordering::Relaxed) > 0);

    harness
        .send(LosslessSessionControl::Abort { reason: 77 })
        .await;
    assert_eq!(harness.finish().await, SessionOutcome::Aborted);
    assert!(
        !fast_path.all_blocks_decoded.load(Ordering::Acquire),
        "torn down mid-stream"
    );
    assert_eq!(fast_path.queued_decode_bytes.load(Ordering::Relaxed), 0);
    assert_eq!(fast_path.pinned_rx_bytes.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn duplicate_manifest_resends_the_report_without_resetting_counters() {
    let mut harness = spawn_session(HarnessSpec::receiver(
        0xB3_0001,
        TbpReceiverSinks::default(),
    ));
    let manifest = ManifestSpec::family(4 * 64, 64, 4).build();
    let fast_path = harness.install(&manifest).await;
    for esi in 0..3 {
        harness.feed(&fast_path, 0, esi, &[0; 16]);
    }
    harness.feed(&fast_path, 1, 0, &[0; 16]);
    harness.feed(&fast_path, 1, 1, &[0; 16]);

    for expected_seq in [2u64, 3] {
        harness
            .send(LosslessSessionControl::Manifest {
                manifest: manifest.clone(),
            })
            .await;
        match next_control(&mut harness.sent_rx).await.control {
            LosslessSessionControl::TbpReport {
                report_seq, trees, ..
            } => {
                assert_eq!(report_seq, expected_seq);
                assert_eq!(trees, vec![(0, 5)], "counters survive duplicate manifests");
            }
            other => panic!("expected TbpReport, got {other:?}"),
        }
        let current = harness
            .registry
            .get(harness.session_id)
            .expect("registered");
        assert!(
            Arc::ptr_eq(&current, &fast_path),
            "fast path never recreated"
        );
        assert_eq!(current.rx_tree_count(0), 5);
    }

    let mut conflicting = manifest.clone();
    conflicting.total_bytes -= 1;
    harness
        .send(LosslessSessionControl::Manifest {
            manifest: conflicting,
        })
        .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(50), harness.sent_rx.recv())
            .await
            .is_err(),
        "a conflicting manifest is ignored without re-acknowledging"
    );
    harness
        .send(LosslessSessionControl::SessionEnd {
            ctrl_seq: 1,
            flags: 0,
        })
        .await;
    assert_eq!(
        harness.finish().await,
        SessionOutcome::Aborted,
        "SessionEnd before local completion reports Aborted"
    );
}

#[tokio::test]
async fn manifest_without_tbp_extension_is_ignored() {
    let mut harness = spawn_session(HarnessSpec::receiver(
        0xB4_0001,
        TbpReceiverSinks::default(),
    ));
    let mut manifest = ManifestSpec::family(256, 64, 4).build();
    manifest.tbp = None;
    harness
        .send(LosslessSessionControl::Manifest { manifest })
        .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), harness.sent_rx.recv())
            .await
            .is_err(),
        "no Ready for a non-TBP manifest"
    );
    assert!(harness.registry.is_empty());
    drop(harness.control_tx);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), harness.task)
            .await
            .expect("finished")
            .expect("task"),
        SessionOutcome::Aborted
    );
}

#[tokio::test]
async fn invalid_symbol_faults_session_and_reports_abort_to_source() {
    let mut harness = spawn_session(HarnessSpec::receiver(
        0xB5_0001,
        TbpReceiverSinks::default(),
    ));
    let manifest = ManifestSpec::family(256, 64, 4).build();
    let fast_path = harness.install(&manifest).await;

    let bad = framed_symbol(harness.session_id, 0, 0, 0, 3, &[0; 16]);
    assert_eq!(
        fast_path.handle_block_symbol(
            &bad.framed,
            bad.payload_range,
            &bad.symbol,
            harness.edges.as_ref(),
            None
        ),
        SymbolOutcome::Rejected(TbpFaultReason::GenerationMismatch)
    );
    let short = framed_symbol(harness.session_id, 0, 1, 0, 0, &[0; 15]);
    assert_eq!(
        fast_path.handle_block_symbol(
            &short.framed,
            short.payload_range,
            &short.symbol,
            harness.edges.as_ref(),
            None
        ),
        SymbolOutcome::Rejected(TbpFaultReason::PayloadLengthMismatch)
    );
    let abort = next_non_report(&mut harness.sent_rx).await;
    assert_eq!(abort.dst_node, SOURCE_NODE);
    assert_eq!(
        abort.control,
        LosslessSessionControl::Abort {
            reason: TbpFaultReason::GenerationMismatch.code()
        },
        "first fault reason is reported once"
    );
    assert_eq!(fast_path.rx_rejected_frames.load(Ordering::Relaxed), 2);
    assert!(fast_path.is_faulted());

    harness
        .send(LosslessSessionControl::Abort { reason: 9 })
        .await;
    let session_id = harness.session_id;
    let registry = Arc::clone(&harness.registry);
    assert_eq!(harness.finish().await, SessionOutcome::Aborted);
    assert!(registry.get(session_id).is_none());
    assert!(registry.is_tombstoned(session_id));
}

/// Local completion keeps the fast path (and relay duty) until `SessionEnd`.
#[tokio::test]
async fn local_completion_keeps_fast_path_until_session_end() {
    let progress = Arc::new(ReceiverProgress::default());
    let mut harness = spawn_session(HarnessSpec::receiver(
        0xB6_0001,
        TbpReceiverSinks {
            progress: Some(Arc::clone(&progress)),
            ..TbpReceiverSinks::default()
        },
    ));
    let total_bytes = 3 * 64 + 10;
    let manifest = ManifestSpec::family(total_bytes, 64, 4).build();
    let fast_path = harness.install(&manifest).await;
    for (block_id, esi, payload) in synthetic_source_symbols(total_bytes, 64, 4) {
        harness.feed(&fast_path, block_id, esi, &payload);
    }
    // The completion flip triggers an immediate report even with periodic reports off.
    loop {
        match next_control(&mut harness.sent_rx).await.control {
            LosslessSessionControl::TbpReport {
                object_complete: true,
                trees,
                ..
            } => {
                assert_eq!(trees, vec![(0, 16)]);
                break;
            }
            LosslessSessionControl::TbpReport { .. } => {}
            other => panic!("unexpected control {other:?}"),
        }
    }
    assert!(progress.object_complete_at().is_some());
    assert!(progress.first_payload_unit_at().is_some());

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !harness.task.is_finished(),
        "local completion must not end the session"
    );
    let still = harness
        .registry
        .get(harness.session_id)
        .expect("still registered");
    assert!(Arc::ptr_eq(&still, &fast_path));
    harness.feed(&fast_path, 1, 5, &[0; 16]);
    assert_eq!(
        harness.edges.pushed(3),
        17,
        "late repair symbols are still relayed"
    );

    harness
        .send(LosslessSessionControl::SourceDone {
            round_id: 0,
            per_tree_sent: vec![(0, 17)],
        })
        .await;
    assert_eq!(
        next_non_report(&mut harness.sent_rx).await.control,
        LosslessSessionControl::Need {
            round_id: 0,
            report: NeedReport::Complete
        }
    );

    harness
        .send(LosslessSessionControl::SessionEnd {
            ctrl_seq: 7,
            flags: 0,
        })
        .await;
    let session_id = harness.session_id;
    let registry = Arc::clone(&harness.registry);
    assert_eq!(harness.finish().await, SessionOutcome::Completed);
    assert!(registry.get(session_id).is_none());
    assert!(registry.is_tombstoned(session_id));
    assert!(fast_path.is_closed());
}

/// A block that differs from the generated pattern faults the session like a failed sink write.
#[tokio::test]
async fn synthetic_verification_rejects_a_corrupted_block() {
    let progress = Arc::new(ReceiverProgress::for_synthetic_payload(2 * 64));
    let mut harness = spawn_session(HarnessSpec::receiver(
        0xB7_0001,
        TbpReceiverSinks {
            progress: Some(Arc::clone(&progress)),
            ..TbpReceiverSinks::default()
        },
    ));
    let manifest = ManifestSpec::family(2 * 64, 64, 4).build();
    let fast_path = harness.install(&manifest).await;
    for (block_id, esi, mut payload) in synthetic_source_symbols(2 * 64, 64, 4) {
        if block_id == 1 && esi == 2 {
            payload[5] ^= 0x5A;
        }
        harness.feed(&fast_path, block_id, esi, &payload);
    }
    wait_until("the corrupted block is rejected", || fast_path.is_faulted()).await;
    assert_eq!(harness.stats.decoded_blocks.load(Ordering::Relaxed), 1);
    assert!(progress.object_complete_at().is_none());
    let cause = harness.stats.failure.get().expect("cause");
    assert_eq!(cause, "synthetic payload mismatch at offset 101");
    harness
        .send(LosslessSessionControl::Abort { reason: 0x103 })
        .await;
    assert_eq!(harness.finish().await, SessionOutcome::Aborted);
}

#[tokio::test]
async fn buffer_sink_receives_object_decoded_from_repair_symbols() {
    let sink = Arc::new(Mutex::new(Vec::new()));
    let mut harness = spawn_session(HarnessSpec::receiver(
        0xB8_0001,
        TbpReceiverSinks {
            sink_buffer: Some(Arc::clone(&sink)),
            ..TbpReceiverSinks::default()
        },
    ));
    let total_bytes = 2 * 64 + 20;
    let object: Vec<u8> = (0..total_bytes as usize)
        .map(|i| (i * 7 % 251) as u8)
        .collect();
    let manifest = ManifestSpec::family(total_bytes, 64, 4).build();
    let fast_path = harness.install(&manifest).await;
    assert_eq!(
        sink.lock().await.len(),
        total_bytes as usize,
        "sink sized at install"
    );

    for block_id in 0..3u64 {
        let start = block_id as usize * 64;
        let mut padded = vec![0u8; 64];
        let end = (start + 64).min(object.len());
        padded[..end - start].copy_from_slice(&object[start..end]);
        let encoder = Encoder::from_block(
            BlockParams::new(4, 16, block_seed(harness.session_id, block_id)),
            &padded,
        )
        .expect("encoder");
        // Two systematic symbols plus two repair symbols force the RaptorQ path.
        harness.feed(&fast_path, block_id, 1, &padded[16..32]);
        harness.feed(&fast_path, block_id, 3, &padded[48..64]);
        for esi in [4u32, 6] {
            harness.feed(
                &fast_path,
                block_id,
                esi,
                &encoder.coded_symbol(esi).expect("repair"),
            );
        }
    }
    wait_until("object decoded", || {
        fast_path.all_blocks_decoded.load(Ordering::Acquire)
    })
    .await;
    assert_eq!(*sink.lock().await, object);
    harness
        .send(LosslessSessionControl::SessionEnd {
            ctrl_seq: 1,
            flags: 0,
        })
        .await;
    assert_eq!(harness.finish().await, SessionOutcome::Completed);
}

#[tokio::test]
async fn source_done_rounds_ignore_stale_and_reevaluate_duplicates() {
    let mut harness = spawn_session(HarnessSpec::receiver(
        0xB9_0001,
        TbpReceiverSinks::default(),
    ));
    let manifest = ManifestSpec::family(2 * 64, 64, 4).build();
    let fast_path = harness.install(&manifest).await;
    let symbols = synthetic_source_symbols(2 * 64, 64, 4);
    for (block_id, esi, payload) in &symbols[..5] {
        harness.feed(&fast_path, *block_id, *esi, payload);
    }
    let partial = NeedReport::Fec {
        blocks: vec![NeedBlock {
            block_id: 1,
            deficit_symbols: 3,
        }],
    };

    harness
        .send(LosslessSessionControl::SourceDone {
            round_id: 1,
            per_tree_sent: vec![(0, 5)],
        })
        .await;
    assert_eq!(
        next_non_report(&mut harness.sent_rx).await.control,
        LosslessSessionControl::Need {
            round_id: 1,
            report: partial.clone()
        }
    );

    harness
        .send(LosslessSessionControl::SourceDone {
            round_id: 0,
            per_tree_sent: vec![(0, 5)],
        })
        .await;
    harness
        .send(LosslessSessionControl::SourceDone {
            round_id: 1,
            per_tree_sent: vec![(0, 5)],
        })
        .await;
    assert_eq!(
        next_non_report(&mut harness.sent_rx).await.control,
        LosslessSessionControl::Need {
            round_id: 1,
            report: partial
        },
        "stale round 0 ignored; duplicate round 1 re-evaluated"
    );

    // Round 2 waits for S_0 = 8 and answers Complete once the rest arrives.
    harness
        .send(LosslessSessionControl::SourceDone {
            round_id: 2,
            per_tree_sent: vec![(0, 8)],
        })
        .await;
    assert!(
        tokio::time::timeout(
            Duration::from_millis(50),
            next_non_report(&mut harness.sent_rx)
        )
        .await
        .is_err(),
        "barrier holds until S_0 is reached"
    );
    for (block_id, esi, payload) in &symbols[5..] {
        harness.feed(&fast_path, *block_id, *esi, payload);
    }
    assert_eq!(
        next_non_report(&mut harness.sent_rx).await.control,
        LosslessSessionControl::Need {
            round_id: 2,
            report: NeedReport::Complete
        }
    );
    assert_eq!(harness.stats.needs_sent.load(Ordering::Relaxed), 3);
    harness
        .send(LosslessSessionControl::SessionEnd {
            ctrl_seq: 1,
            flags: 0,
        })
        .await;
    assert_eq!(harness.finish().await, SessionOutcome::Completed);
}

#[tokio::test]
async fn relay_session_reports_edges_only_and_tears_down_on_session_end() {
    let mut spec = HarnessSpec::receiver(0xBA_0001, TbpReceiverSinks::default());
    spec.local_node_id = RELAY_NODE;
    spec.role = TbpSessionRole::Relay;
    spec.live_edges = vec![2, 3];
    let mut harness = spawn_session(spec);
    harness.edges.set_queue(3, 4);
    let manifest = ManifestSpec::family(256, 64, 4).build();
    harness
        .send(LosslessSessionControl::Manifest {
            manifest: manifest.clone(),
        })
        .await;
    let first = next_control(&mut harness.sent_rx).await;
    assert_eq!(first.dst_node, SOURCE_NODE);
    let LosslessSessionControl::TbpReport {
        report_seq,
        receiver,
        object_complete,
        edges,
        trees,
        ..
    } = first.control
    else {
        panic!("RelayReady must be a TbpReport (no Ready): {first:?}");
    };
    assert_eq!(report_seq, 1);
    assert!(!receiver && !object_complete);
    assert_eq!(edges, vec![(3, 4)], "permitted out-edge 5 -> 3 only");
    assert!(trees.is_empty(), "relays report no tree counts");
    let fast_path = harness
        .registry
        .get(harness.session_id)
        .expect("relay fast path");
    assert!(!fast_path.is_receiver);

    harness
        .send(LosslessSessionControl::SourceDone {
            round_id: 0,
            per_tree_sent: vec![(0, 1)],
        })
        .await;
    harness
        .send(LosslessSessionControl::SessionEnd {
            ctrl_seq: 1,
            flags: 0,
        })
        .await;
    let session_id = harness.session_id;
    let registry = Arc::clone(&harness.registry);
    let mut sent_rx = std::mem::replace(&mut harness.sent_rx, mpsc::unbounded_channel().1);
    assert_eq!(harness.finish().await, SessionOutcome::Completed);
    assert!(registry.is_tombstoned(session_id));
    while let Ok(sent) = sent_rx.try_recv() {
        assert!(
            matches!(sent.control, LosslessSessionControl::TbpReport { .. }),
            "relays never answer SourceDone: {sent:?}"
        );
    }
}

/// A decoded receiver whose `SessionEnd` never arrives (lost on a reset control edge, or the
/// source exited while a stale route remains) completes on its own once it saw no control frame
/// and no symbol for the GC timeout; symbols still arriving (it may forward for others) keep it.
#[tokio::test]
async fn decoded_receiver_without_session_end_completes_after_the_idle_timeout() {
    let mut spec = HarnessSpec::receiver(0xBB_0001, TbpReceiverSinks::default());
    spec.peer_report_timeout = Duration::from_millis(20);
    let mut harness = spawn_session(spec);
    let manifest = ManifestSpec::family(64, 64, 4).build();
    let fast_path = harness.install(&manifest).await;
    for (block_id, esi, payload) in synthetic_source_symbols(64, 64, 4) {
        harness.feed(&fast_path, block_id, esi, &payload);
    }
    wait_until("object decoded", || {
        fast_path.all_blocks_decoded.load(Ordering::Acquire)
    })
    .await;
    // 3x the 40 ms GC timeout, but a symbol every 10 ms: still serving the tree
    for esi in 4..16 {
        harness.feed(&fast_path, 0, esi, &[0; 16]);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !harness.task.is_finished(),
        "a decoded receiver that still receives symbols keeps its fast path"
    );
    // idle (the control route is still alive): completes on its own
    let session_id = harness.session_id;
    let registry = Arc::clone(&harness.registry);
    assert_eq!(harness.finish().await, SessionOutcome::Completed);
    assert!(registry.is_tombstoned(session_id));
    assert!(fast_path.is_closed());
}

/// A decoded block that cannot reach the sink faults the session (`SinkWriteFailed`) and
/// is never marked complete, so `object_complete` / `Need(Complete)` imply durable sinks.
#[tokio::test]
async fn failed_sink_write_faults_the_session_instead_of_completing() {
    let path = std::env::temp_dir().join(format!(
        "nextmini-ro-sink-{}-{:x}",
        std::process::id(),
        0xBC_0001
    ));
    std::fs::write(&path, b"").expect("create the sink file");
    let sink = Arc::new(Mutex::new(
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("open the sink file"),
    ));
    let mut harness = spawn_session(HarnessSpec::receiver(
        0xBC_0001,
        TbpReceiverSinks {
            sink_file: Some(Arc::clone(&sink)),
            ..TbpReceiverSinks::default()
        },
    ));
    let manifest = ManifestSpec::family(64, 64, 4).build();
    let fast_path = harness.install(&manifest).await;
    // the manifest sized the file; from now on every write_all_at fails (read-only handle)
    *sink.lock().await = std::fs::File::open(&path).expect("reopen read-only");
    for (block_id, esi, payload) in synthetic_source_symbols(64, 64, 4) {
        harness.feed(&fast_path, block_id, esi, &payload);
    }
    let abort = loop {
        let sent = next_control(&mut harness.sent_rx).await;
        match sent.control {
            LosslessSessionControl::TbpReport {
                object_complete, ..
            } => assert!(!object_complete, "never complete without the sink write"),
            _ => break sent,
        }
    };
    assert_eq!(abort.dst_node, SOURCE_NODE);
    assert_eq!(
        abort.control,
        LosslessSessionControl::Abort {
            reason: TbpFaultReason::SinkWriteFailed.code()
        }
    );
    assert!(fast_path.is_faulted());
    assert!(!fast_path.all_blocks_decoded.load(Ordering::Acquire));
    assert!(!fast_path.is_block_complete(0));
    harness
        .send(LosslessSessionControl::Abort { reason: 0x103 })
        .await;
    assert_eq!(harness.finish().await, SessionOutcome::Aborted);
    let _ = std::fs::remove_file(&path);
}

/// A receiver that cannot make room for the object tells the source and ends with the cause.
#[tokio::test]
async fn an_unusable_sink_aborts_at_the_manifest() {
    let path = std::env::temp_dir().join(format!("nextmini-ro-sink-{}", std::process::id()));
    std::fs::write(&path, b"").expect("create the sink file");
    let read_only = std::fs::File::open(&path).expect("open read-only");
    let mut harness = spawn_session(HarnessSpec::receiver(
        0xBC_0002,
        TbpReceiverSinks {
            sink_file: Some(Arc::new(Mutex::new(read_only))),
            ..TbpReceiverSinks::default()
        },
    ));
    harness
        .send(LosslessSessionControl::Manifest {
            manifest: ManifestSpec::family(64, 64, 4).build(),
        })
        .await;
    assert_eq!(
        next_control(&mut harness.sent_rx).await.control,
        LosslessSessionControl::Abort {
            reason: TbpFaultReason::SinkWriteFailed.code()
        }
    );
    let stats = Arc::clone(&harness.stats);
    assert_eq!(harness.finish().await, SessionOutcome::Aborted);
    let cause = stats.failure.get().expect("cause");
    assert!(cause.starts_with("failed to size sink file to 64 bytes"));
    let _ = std::fs::remove_file(&path);
}

/// After the startup quorum the source sends relays nothing until `SessionEnd`, so a relay
/// whose trees carry no symbols must outlive the GC timeout while the source is reachable.
#[tokio::test]
async fn idle_relay_survives_gc_timeout_while_control_route_is_alive() {
    let mut spec = HarnessSpec::receiver(0xBB_0002, TbpReceiverSinks::default());
    spec.local_node_id = RELAY_NODE;
    spec.role = TbpSessionRole::Relay;
    spec.peer_report_timeout = Duration::from_millis(20);
    let mut harness = spawn_session(spec);
    harness
        .send(LosslessSessionControl::Manifest {
            manifest: ManifestSpec::family(256, 64, 4).build(),
        })
        .await;
    assert!(matches!(
        next_control(&mut harness.sent_rx).await.control,
        LosslessSessionControl::TbpReport { .. }
    ));
    let fast_path = harness
        .registry
        .get(harness.session_id)
        .expect("relay fast path");

    // 6x the 40 ms GC timeout with no control frame and no symbol
    tokio::time::sleep(Duration::from_millis(240)).await;
    assert!(
        !harness.task.is_finished(),
        "an idle relay with a live route to the source must keep its fast path"
    );
    assert!(!fast_path.is_closed());

    // a brief route loss shorter than the timeout does not end it either
    harness.control.set_route_alive(false);
    tokio::time::sleep(Duration::from_millis(10)).await;
    harness.control.set_route_alive(true);
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !harness.task.is_finished(),
        "route loss must last the whole timeout"
    );

    // losing every control route towards the source for the whole timeout orphans it
    harness.control.set_route_alive(false);
    let session_id = harness.session_id;
    let registry = Arc::clone(&harness.registry);
    assert_eq!(harness.finish().await, SessionOutcome::Completed);
    assert!(registry.is_tombstoned(session_id));
    assert!(fast_path.is_closed());
}

/// A relay whose data edge to a tree child is replaced (queued symbols dropped)
/// faults and reports `Abort` to the source.
#[tokio::test]
async fn replaced_child_edge_faults_the_session_and_aborts_to_the_source() {
    let mut harness = spawn_session(HarnessSpec::receiver(
        0xBB_0005,
        TbpReceiverSinks::default(),
    ));
    let manifest = ManifestSpec::family(256, 64, 4).build();
    let fast_path = harness.install(&manifest).await;
    // node 5 is not a tree child of node 2: its edge does not matter
    harness.edges.replace_edge(5);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(!fast_path.is_faulted());

    harness.edges.replace_edge(3);
    let abort = next_non_report(&mut harness.sent_rx).await;
    assert_eq!(abort.dst_node, SOURCE_NODE);
    assert_eq!(
        abort.control,
        LosslessSessionControl::Abort {
            reason: TbpFaultReason::MissingChildEdge.code()
        }
    );
    assert_eq!(
        fast_path.fault_reason(),
        Some(TbpFaultReason::MissingChildEdge)
    );
    harness
        .send(LosslessSessionControl::Abort { reason: 0x10A })
        .await;
    assert_eq!(harness.finish().await, SessionOutcome::Aborted);
}

/// Family trees must be rooted at the node the manifest came from.
#[tokio::test]
async fn manifest_with_family_trees_not_rooted_at_the_source_is_ignored() {
    let mut harness = spawn_session(HarnessSpec::receiver(
        0xBB_0003,
        TbpReceiverSinks::default(),
    ));
    let manifest = ManifestSpec::family(256, 64, 4).build();
    harness
        .control_tx
        .send(InboundFrame {
            bytes: lossless_session::encode_control(
                harness.session_id,
                &LosslessSessionControl::Manifest { manifest },
            )
            .into(),
            // the family trees are rooted at node 1, but the manifest arrives from node 4
            peer_id: Some(4),
        })
        .await
        .expect("inbox open");
    assert!(
        tokio::time::timeout(Duration::from_millis(100), harness.sent_rx.recv())
            .await
            .is_err(),
        "no Ready/TbpReport for a manifest whose trees are not rooted at its source"
    );
    assert!(harness.registry.get(harness.session_id).is_none());
}

#[test]
fn fast_path_rejects_tree_ids_beyond_the_slot_limit() {
    let mut spec = ManifestSpec::family(256, 64, 4);
    spec.tree_mode = TbpTreeMode::Generated;
    spec.family_trees.clear();
    spec.tree_ids = vec![
        0,
        crate::node::session::fast_path::MAX_TBP_TREE_SLOTS as u16,
    ];
    let manifest = spec.build();
    assert_eq!(
        SessionFastPath::from_manifest(0xBB_0004, RECEIVER_NODE, true, &manifest, 8, None)
            .expect_err("too many tree slots"),
        crate::node::session::fast_path::FastPathBuildError::TooManyTreeSlots
    );
}

#[tokio::test]
async fn reporter_object_complete_is_monotone() {
    let (reporter, fast_path, _edges, mut sent_rx) = reporter_fixture(&quiet_params());
    fast_path.all_blocks_decoded.store(true, Ordering::SeqCst);
    reporter.send_now();
    // a stale sample can never take completion back
    fast_path.all_blocks_decoded.store(false, Ordering::SeqCst);
    reporter.send_now();
    let reports = drain_reports(&mut sent_rx);
    assert_eq!(reports.len(), 2);
    assert!(reports.iter().all(|report| report.complete));
    assert!(reports[1].mono_ns >= reports[0].mono_ns);
}

#[test]
fn oversized_reports_are_truncated_to_one_control_frame() {
    let mut edges: Vec<(u32, u32)> = (0..20_000).map(|dst| (dst, 1)).collect();
    let mut trees: Vec<(u16, u64)> = (0..4096).map(|tree| (tree, 1)).collect();
    let mut in_edges: Vec<(u32, u32)> = (0..64).map(|src| (src, 1)).collect();
    super::reporter::fit_report_lists(&mut edges, &mut trees, &mut in_edges);
    assert_eq!(trees.len(), 4096, "tree counts keep priority");
    assert!(!edges.is_empty() && edges.len() < 20_000);
    assert!(in_edges.is_empty(), "inbound backlogs are dropped first");
    let report = LosslessSessionControl::TbpReport {
        report_seq: 1,
        node_mono_ns: 1,
        receiver: true,
        object_complete: false,
        edges,
        trees,
        in_edges,
    };
    report
        .validate()
        .expect("truncated report fits one control frame");
}

fn reporter_fixture(
    params: &LosslessTbpParams,
) -> (
    Arc<TbpReporter>,
    Arc<SessionFastPath>,
    Arc<TestEdges>,
    mpsc::UnboundedReceiver<SentControl>,
) {
    let mut spec = ManifestSpec::family(16 * 64, 64, 4);
    // Out-edges of node 2: 3, 5, 6. Node 4 only sends to 2.
    spec.overlay = vec![1, 2, 3, 4, 5, 6, 7];
    spec.directed_edges = vec![(1, 2), (2, 3), (2, 5), (4, 2), (2, 6), (7, 3)];
    let manifest = spec.build();
    let fast_path = Arc::new(
        SessionFastPath::from_manifest(
            0xBC_0001,
            RECEIVER_NODE,
            true,
            &manifest,
            params.report_threshold(),
            None,
        )
        .expect("fast path"),
    );
    let (control, sent_rx) = RecordingControl::new();
    let edges = TestEdges::new(&[3, 4, 6, 7]);
    edges.set_queue(3, 0);
    edges.set_queue(6, 7);
    edges.set_queue(4, 99);
    let reporter = Arc::new(TbpReporter::new(
        Arc::clone(&fast_path),
        control,
        Arc::clone(&edges) as Arc<dyn crate::node::session::fast_path::TbpEdgeLoad>,
        SOURCE_NODE,
        permitted_out_edges(manifest.tbp.as_ref().expect("ext"), RECEIVER_NODE),
        permitted_in_edges(manifest.tbp.as_ref().expect("ext"), RECEIVER_NODE),
        4 + 56 + 20 + 16 + 16,
        params,
        Arc::new(TbpSessionStats::default()),
    ));
    (reporter, fast_path, edges, sent_rx)
}

/// Let woken tasks run without advancing paused time.
async fn settle() {
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
}

struct ReportView {
    seq: u64,
    mono_ns: u64,
    complete: bool,
    edges: Vec<(u32, u32)>,
    trees: Vec<(u16, u64)>,
    in_edges: Vec<(u32, u32)>,
}

fn drain_reports(rx: &mut mpsc::UnboundedReceiver<SentControl>) -> Vec<ReportView> {
    let mut out = Vec::new();
    while let Ok(sent) = rx.try_recv() {
        assert_eq!(sent.dst_node, SOURCE_NODE);
        let LosslessSessionControl::TbpReport {
            report_seq,
            node_mono_ns,
            receiver,
            object_complete,
            edges,
            trees,
            in_edges,
        } = sent.control
        else {
            panic!("reporter sent a non-report frame");
        };
        assert!(receiver);
        out.push(ReportView {
            seq: report_seq,
            mono_ns: node_mono_ns,
            complete: object_complete,
            edges,
            trees,
            in_edges,
        });
    }
    out
}

fn feed_tree0(fast_path: &SessionFastPath, edges: &TestEdges, count: u64, first_block: u64) {
    for index in 0..count {
        let symbol = framed_symbol(
            fast_path.session_id,
            first_block + index / 4,
            (index % 4) as u32,
            0,
            0,
            &[0; 16],
        );
        fast_path.handle_block_symbol(
            &symbol.framed,
            symbol.payload_range,
            &symbol.symbol,
            edges,
            None,
        );
    }
}

/// Reporter cadence under paused time: 5 ms periodic reports, `report_m`-triggered early
/// reports gated by `report_min`, zero-queue and permitted-edge filtering, strictly
/// increasing `report_seq`, and an immediate report when `object_complete` flips.
#[tokio::test(start_paused = true)]
async fn reporter_cadence_periodic_early_and_filtered() {
    let params = LosslessTbpParams::default();
    let (reporter, fast_path, edges, mut sent_rx) = reporter_fixture(&params);
    assert_eq!(reporter.send_now(), 1);
    let token = CancellationToken::new();
    let task = tokio::spawn(run_reporter(Arc::clone(&reporter), token.clone()));

    tokio::time::sleep(Duration::from_millis(52)).await;
    let periodic = drain_reports(&mut sent_rx);
    assert_eq!(periodic.len(), 11, "seq 1 plus one report every 5 ms");
    for (index, report) in periodic.iter().enumerate() {
        assert_eq!(
            report.seq,
            index as u64 + 1,
            "report_seq strictly increasing from 1"
        );
        assert_eq!(
            report.edges,
            vec![(3, 0), (6, 7)],
            "permitted live out-edges only, zero queues included"
        );
        assert!(report.trees.is_empty());
        assert!(!report.complete);
    }
    for pair in periodic.windows(2) {
        assert_eq!(pair[1].mono_ns - pair[0].mono_ns, 5_000_000);
    }
    let last_mono = periodic.last().expect("reports").mono_ns;

    // t = 52 ms: 8 symbols on tree 0 (2 ms after the last report) -> immediate early report.
    feed_tree0(&fast_path, edges.as_ref(), 8, 0);
    settle().await;
    let early = drain_reports(&mut sent_rx);
    assert_eq!(early.len(), 1, "m-triggered report");
    assert_eq!(early[0].seq, 12);
    assert_eq!(early[0].trees, vec![(0, 8)]);
    assert_eq!(early[0].edges, vec![(3, 0), (6, 7)]);
    assert_eq!(early[0].mono_ns - last_mono, 2_000_000);

    // Same instant: another 8 symbols; the 1 ms minimum gap defers the report to t = 53 ms.
    feed_tree0(&fast_path, edges.as_ref(), 8, 2);
    settle().await;
    assert!(
        drain_reports(&mut sent_rx).is_empty(),
        "report_min gap honoured"
    );
    tokio::time::sleep(Duration::from_millis(2)).await;
    let gated = drain_reports(&mut sent_rx);
    assert_eq!(gated.len(), 1);
    assert_eq!(gated[0].seq, 13);
    assert_eq!(gated[0].trees, vec![(0, 16)]);
    assert_eq!(gated[0].mono_ns - early[0].mono_ns, 1_000_000);

    // t = 54 ms: one more early report, then a completion flip at the same instant reports
    // immediately despite the minimum gap.
    feed_tree0(&fast_path, edges.as_ref(), 8, 4);
    settle().await;
    let before_flip = drain_reports(&mut sent_rx);
    assert_eq!(before_flip.len(), 1);
    assert_eq!(before_flip[0].seq, 14);
    fast_path.all_blocks_decoded.store(true, Ordering::SeqCst);
    fast_path.report_wakeup.notify_one();
    settle().await;
    let completed = drain_reports(&mut sent_rx);
    assert_eq!(
        completed.len(),
        1,
        "object_complete flip bypasses report_min"
    );
    assert!(completed[0].complete);
    assert_eq!(completed[0].seq, 15);
    assert_eq!(completed[0].mono_ns, before_flip[0].mono_ns);

    // Queue movement without symbols is picked up by the next periodic report (t = 59 ms).
    edges.set_queue(6, 30);
    tokio::time::sleep(Duration::from_millis(6)).await;
    let moved = drain_reports(&mut sent_rx);
    assert_eq!(moved.len(), 1);
    assert_eq!(moved[0].seq, 16);
    assert_eq!(moved[0].edges, vec![(3, 0), (6, 30)]);
    assert_eq!(moved[0].mono_ns - completed[0].mono_ns, 5_000_000);

    token.cancel();
    task.await.expect("reporter task");
}

/// With `inbound_backlog` every report lists the unread backlog of each live in-neighbor of the
/// session (zeros included), and its movement drives the cadence rule like an edge queue's;
/// without it the list stays empty.
#[tokio::test(start_paused = true)]
async fn reports_list_the_unread_backlog_of_live_in_neighbors() {
    let params = LosslessTbpParams {
        inbound_backlog: true,
        ..LosslessTbpParams::default()
    };
    let (reporter, _fast_path, edges, mut sent_rx) = reporter_fixture(&params);
    // in-neighbors of node 2: 1 (no live edge) and 4
    edges.set_inbound(4, 37);
    reporter.send_now();
    let first = drain_reports(&mut sent_rx);
    assert_eq!(first[0].in_edges, vec![(4, 37)]);
    assert_eq!(first[0].edges, vec![(3, 0), (6, 7)], "out-edges unchanged");

    let step = u32::try_from(params.report_m).expect("small report_m");
    edges.set_inbound(4, 37 + step);
    tokio::time::sleep(Duration::from_millis(2)).await;
    reporter.tick();
    let moved = drain_reports(&mut sent_rx);
    assert_eq!(moved.len(), 1, "inbound movement triggers an early report");
    assert_eq!(moved[0].in_edges, vec![(4, 37 + step)]);

    edges.set_inbound(4, 38 + step);
    tokio::time::sleep(Duration::from_millis(2)).await;
    reporter.tick();
    assert!(drain_reports(&mut sent_rx).is_empty(), "below report_m");

    let off = LosslessTbpParams::default();
    assert!(!off.inbound_backlog, "off by default");
    let (reporter, _fast_path, edges, mut sent_rx) = reporter_fixture(&off);
    edges.set_inbound(4, 37);
    reporter.send_now();
    assert!(drain_reports(&mut sent_rx)[0].in_edges.is_empty());
}

#[test]
fn barrier_watchdog_has_a_two_second_floor() {
    assert_eq!(
        barrier_watchdog(Duration::ZERO),
        Duration::from_millis(2000)
    );
    assert_eq!(
        barrier_watchdog(Duration::from_millis(400)),
        Duration::from_millis(2000)
    );
    assert_eq!(
        barrier_watchdog(Duration::from_millis(900)),
        Duration::from_millis(3600)
    );
}

#[test]
fn generated_manifest_fast_path_starts_without_plans() {
    let mut spec = ManifestSpec::family(256, 64, 4);
    spec.tree_mode = TbpTreeMode::Generated;
    spec.tree_ids = (0..64).collect();
    spec.family_trees.clear();
    let fast_path =
        SessionFastPath::from_manifest(1, RECEIVER_NODE, true, &spec.build(), 8, None).expect("fp");
    assert_eq!(fast_path.tree_slot_count(), 64);
    assert!((0..64).all(|tree| fast_path.tree_plan(tree).is_none()));
}

#[tokio::test]
async fn receiver_session_on_relay_only_node_serves_as_relay_and_ends_aborted() {
    let mut spec = HarnessSpec::receiver(0xBD_0001, TbpReceiverSinks::default());
    spec.local_node_id = RELAY_NODE;
    let mut harness = spawn_session(spec);
    harness
        .send(LosslessSessionControl::Manifest {
            manifest: ManifestSpec::family(256, 64, 4).build(),
        })
        .await;
    let first = next_control(&mut harness.sent_rx).await;
    assert!(
        matches!(
            first.control,
            LosslessSessionControl::TbpReport {
                report_seq: 1,
                receiver: false,
                ..
            }
        ),
        "demoted receiver sends RelayReady, not Ready: {first:?}"
    );
    assert!(
        !harness
            .registry
            .get(harness.session_id)
            .expect("fast path")
            .is_receiver
    );
    harness
        .send(LosslessSessionControl::SessionEnd {
            ctrl_seq: 1,
            flags: 0,
        })
        .await;
    assert_eq!(harness.finish().await, SessionOutcome::Aborted);
}
