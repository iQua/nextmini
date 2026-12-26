//! End-to-end TBP data and control plane over real loopback TCP edges.
//!
//! Topology (sockets): S-A, A-B, S-H, H-B (no S-B link). Family trees: `0: S -> A -> B` and
//! `1: S -> H -> B -> A`; receivers A and B; H is a relay-only overlay node. The only unicast
//! route is the forward route S -> B via H (as the controller's routes provide); B has no route
//! back to S and replies through the reverse hop it learned from S's frames (B -> H -> S), so
//! control is genuinely multi-hop through the helper in both directions.
//!
//! No source session exists yet, so a test "fake source" drives the protocol through the real
//! control plane and data edges of node S: Manifest to every overlay node, a strict quorum of
//! Ready + first TbpReport, BlockSymbol frames on S's first-hop data edges, SourceDone, and
//! SessionEnd. Every node runs a stub processor, so any frame taking the legacy processor path
//! would show up in its stub channel.

use std::collections::BTreeSet;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};

use nextmini_messages::RouteForwardingMode;
use nextmini_messages::lossless_session::{
    LosslessSessionFecMode, LosslessSessionManifest, LosslessSessionMode, LosslessSessionTbpExt,
    NeedReport, TbpTreeEdges, TbpTreeMode,
};

use super::*;
use crate::node::NodeIdExt;
use crate::node::controller::interface::ControllerInterfaceHandle;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::network::interface::NetworkInterfaceHandle;
use crate::node::network::scope::TransportScope;
use crate::node::network::tcp::TcpServer;
use crate::node::processor::ProcessorPacket;
use crate::node::session::api::SessionOutcome;
use crate::node::session::control::build_packet;
use crate::node::session::fec::{BlockParams, Encoder, block_seed};
use crate::node::session::runtime::{ReceiverProgress, ReceiverRequest, TransportRoute};

const S: NodeId = 1;
const A: NodeId = 2;
const B: NodeId = 3;
const H: NodeId = 4;
const SESSION: SessionId = 0x7B9_E2E0;
const BLOCKS: u64 = 8;
const K: usize = 4;
const SYMBOL_SIZE: usize = 1024;
const BLOCK_SIZE: usize = K * SYMBOL_SIZE;
/// Symbols per tree: two per block on each tree.
const PER_TREE: u64 = 2 * BLOCKS;
const STEP_TIMEOUT: Duration = Duration::from_secs(3);

struct TestNode {
    id: NodeId,
    config: LocalConfig,
    processors: ProcessorHandle,
    processor_rx: mpsc::Receiver<ProcessorPacket>,
    ctx: Arc<TbpNodeContext>,
    addr: String,
    server: JoinHandle<()>,
}

fn test_reporter() -> ControllerReporterHandle {
    let (controller, _northbridge) = ControllerInterfaceHandle::test_handle();
    ControllerReporterHandle::new(controller, 3600)
}

async fn spawn_node(id: NodeId) -> TestNode {
    spawn_node_with(id, |_| {}).await
}

async fn spawn_node_with(id: NodeId, tweak: impl FnOnce(&mut LocalConfig)) -> TestNode {
    let mut config = LocalConfig {
        node_id: id,
        num_packet_processors: 1,
        channel_capacity: 64,
        ..Default::default()
    };
    config.lossless_runtime_config.tbp.enabled = true;
    // keeps the test independent of the host's available congestion controls
    config.tcp_edge_tuning.congestion_control = None;
    tweak(&mut config);
    let (processors, processor_rx) = ProcessorHandle::new_sequential_stub_for_test(config.clone());
    let ctx = processors
        .transport_registry()
        .tbp()
        .cloned()
        .expect("TBP context");
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind node listener");
    let addr = listener.local_addr().expect("listener address").to_string();
    let server = TcpServer::new(config.clone(), processors.clone(), test_reporter());
    let server = tokio::spawn(async move { server.serve(listener).await });
    TestNode {
        id,
        config,
        processors,
        processor_rx,
        ctx,
        addr,
        server,
    }
}

/// `dialer` connects `Control` then `Default` to `acceptor` (the controller interface's order).
async fn link(dialer: &TestNode, acceptor: &TestNode) {
    for scope in [TransportScope::Control, TransportScope::Default] {
        NetworkInterfaceHandle::new_as_client(
            dialer.config.clone(),
            acceptor.id,
            acceptor.addr.clone(),
            scope,
            dialer.processors.clone(),
            test_reporter(),
        )
        .await
        .expect("dial neighbor");
    }
    let both_sides = [(dialer, acceptor.id), (acceptor, dialer.id)];
    timeout(STEP_TIMEOUT, async {
        while !both_sides.iter().all(|(node, remote)| {
            let edges = node.processors.transport_registry().edges();
            edges.data_edge(*remote).is_some() && edges.control_edge(*remote).is_some()
        }) {
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("data and control edges registered on both sides");
}

fn unicast(route_id: usize, src: NodeId, dst: NodeId, hop: NodeId) -> RoutingTableEntry {
    RoutingTableEntry {
        route_id,
        next_hops: vec![hop],
        src_node_id: src,
        dst_node_id: dst,
        forward_mode: RouteForwardingMode::Unicast,
    }
}

fn manifest() -> LosslessSessionManifest {
    let total_bytes = BLOCKS * BLOCK_SIZE as u64;
    let manifest = LosslessSessionManifest {
        block_size: BLOCK_SIZE as u32,
        total_bytes,
        total_blocks: LosslessSessionManifest::total_blocks_for(total_bytes, BLOCK_SIZE as u32)
            .expect("block geometry"),
        mode: LosslessSessionMode::Fec(LosslessSessionFecMode::new_raptorq(K as u32, vec![0, 1])),
        tbp: Some(LosslessSessionTbpExt {
            tree_mode: TbpTreeMode::Family,
            overlay_node_ids: vec![S as u32, A as u32, B as u32, H as u32],
            receiver_ids: vec![A as u32, B as u32],
            directed_edges: vec![(1, 2), (2, 3), (1, 4), (4, 3), (3, 2)],
            family_trees: vec![
                TbpTreeEdges {
                    tree_id: 0,
                    edges: vec![(1, 2), (2, 3)],
                },
                TbpTreeEdges {
                    tree_id: 1,
                    edges: vec![(1, 4), (4, 3), (3, 2)],
                },
            ],
        }),
    };
    manifest.validate().expect("test manifest validates");
    manifest
}

/// One captured `TbpReport`.
#[derive(Clone, Debug)]
struct Report {
    seq: u64,
    receiver: bool,
    complete: bool,
    edges: Vec<u32>,
    trees: Vec<(u16, u64)>,
}

/// Everything node S's runtime received over its control sockets.
#[derive(Default)]
struct SourceView {
    ready: BTreeSet<NodeId>,
    reports: AHashMap<NodeId, Vec<Report>>,
    needs: AHashMap<NodeId, Vec<(u32, NeedReport)>>,
    unexpected: Vec<(NodeId, LosslessSessionControl)>,
}

impl SourceView {
    fn absorb(&mut self, session: SessionId, frame: InboundFrame) {
        assert_eq!(session, SESSION);
        let (header, control) =
            lossless_session::decode_control(&frame.bytes).expect("control frame decodes");
        assert_eq!(header.session_id, SESSION);
        let peer = frame
            .peer_id
            .expect("peer id recovered from the control packet source address");
        match control {
            LosslessSessionControl::Ready => {
                self.ready.insert(peer);
            }
            LosslessSessionControl::TbpReport {
                report_seq,
                receiver,
                object_complete,
                edges,
                trees,
                ..
            } => {
                let reports = self.reports.entry(peer).or_default();
                if let Some(last) = reports.last() {
                    assert!(
                        report_seq > last.seq,
                        "node {peer}: report_seq {report_seq} after {}",
                        last.seq
                    );
                }
                reports.push(Report {
                    seq: report_seq,
                    receiver,
                    complete: object_complete,
                    edges: edges.iter().map(|(dst, _)| *dst).collect(),
                    trees,
                });
            }
            LosslessSessionControl::Need { round_id, report } => {
                self.needs.entry(peer).or_default().push((round_id, report));
            }
            other => self.unexpected.push((peer, other)),
        }
    }

    fn latest(&self, node: NodeId) -> Option<&Report> {
        self.reports.get(&node).and_then(|reports| reports.last())
    }
}

async fn pump_until(
    inbox: &mut mpsc::UnboundedReceiver<(SessionId, InboundFrame)>,
    view: &mut SourceView,
    what: &str,
    done: impl Fn(&SourceView) -> bool,
) {
    let deadline = Instant::now() + STEP_TIMEOUT;
    while !done(view) {
        match timeout(
            deadline.saturating_duration_since(Instant::now()),
            inbox.recv(),
        )
        .await
        {
            Ok(Some((session, frame))) => view.absorb(session, frame),
            Ok(None) => panic!("source inbox closed while waiting for {what}"),
            Err(_) => panic!("timed out waiting for {what}"),
        }
    }
}

async fn wait_until(what: &str, condition: impl Fn() -> bool) {
    timeout(STEP_TIMEOUT, async {
        while !condition() {
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

/// One pre-framed BlockSymbol packet as the TBP source emits it.
fn symbol_frame(block_id: u64, esi: u32, tree_id: u16, payload: &[u8]) -> Bytes {
    let config = LocalConfig::default();
    let frame = lossless_session::encode_block_symbol_with_generation(
        SESSION, block_id, esi, tree_id, 0, payload,
    );
    frame_packet(&build_packet(
        FrameRoute {
            session_id: SESSION,
            tree_id: Some(tree_id),
            src_ip: S.ip_addr(config.user_space_base_addr, config.local_netmask),
            src_port: 4100,
            dst_ip: Ipv4Addr::new(239, 1, 1, 1),
            dst_port: 5100,
        },
        &frame,
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tbp_family_transfer_over_real_edges_with_multi_hop_control() {
    let started = std::time::Instant::now();
    let mut s = spawn_node(S).await;
    let mut a = spawn_node(A).await;
    let mut b = spawn_node(B).await;
    let mut h = spawn_node(H).await;
    link(&s, &a).await;
    link(&s, &h).await;
    link(&a, &b).await;
    link(&b, &h).await;
    assert!(
        s.processors
            .transport_registry()
            .edges()
            .data_edge(B)
            .is_none()
    );

    s.ctx
        .control_plane()
        .install_unicast_routes(&[unicast(1, S, B, H)]);
    assert_eq!(s.ctx.control_plane().next_hop(B), Ok(H));
    assert_eq!(
        b.ctx.control_plane().next_hop(S),
        Err(ControlSendError::NoRoute { dst_node: S }),
        "no reverse route is installed"
    );

    // node S: a capture stands in for the source session's control inbox
    let (source_runtime, mut inbox) = LosslessRuntimeHandle::delivery_capture_for_test();
    s.ctx.connect_runtime(source_runtime);
    let mut runtimes = AHashMap::new();
    for node in [&a, &b, &h] {
        let runtime = LosslessRuntimeHandle::new(
            node.processors.clone(),
            node.config.lossless_runtime_config.clone(),
            Some(node.ctx.services()),
        );
        node.ctx.connect_runtime(runtime.clone());
        runtimes.insert(node.id, runtime);
    }

    // receivers A and B with buffer sinks; H runs a runtime-spawned relay session
    let mut receivers = Vec::new();
    for id in [A, B] {
        let sink = Arc::new(Mutex::new(Vec::new()));
        let progress = Arc::new(ReceiverProgress::default());
        let handle = runtimes[&id]
            .start_receiver(ReceiverRequest {
                session_id: SESSION,
                route: TransportRoute {
                    src_ip: Ipv4Addr::LOCALHOST,
                    dst_ip: Ipv4Addr::LOCALHOST,
                    src_port: 1,
                    dst_port: 2,
                },
                local_node_id: id,
                sink_buffer: Some(Arc::clone(&sink)),
                sink_file: None,
                progress: Some(Arc::clone(&progress)),
                verify_synthetic: false,
                use_tbp: None,
            })
            .await
            .expect("TBP receiver starts");
        receivers.push((id, sink, progress, handle));
    }

    // Manifest to every overlay node; B is reached via A
    let manifest = manifest();
    for node in [A, B, H] {
        s.ctx
            .control_plane()
            .send_control(
                SESSION,
                node,
                &LosslessSessionControl::Manifest {
                    manifest: manifest.clone(),
                },
            )
            .expect("manifest leaves node S");
    }

    // strict quorum: a first TbpReport from every overlay node (a receiver's report with
    // `receiver: true` is its manifest acknowledgement; no separate Ready)
    let mut view = SourceView::default();
    pump_until(&mut inbox, &mut view, "the startup quorum", |view| {
        [A, B, H].iter().all(|n| view.latest(*n).is_some())
    })
    .await;
    assert!(view.ready.is_empty(), "receivers no longer send Ready");
    for (node, receiver, out_edges) in [(A, true, vec![3]), (B, true, vec![2]), (H, false, vec![3])]
    {
        let first = &view.reports[&node][0];
        assert_eq!(first.seq, 1, "node {node}");
        assert_eq!(first.receiver, receiver, "node {node}");
        assert_eq!(
            first.edges, out_edges,
            "node {node}: directed live out-edges only"
        );
        assert!(first.trees.is_empty(), "node {node}: nothing received yet");
    }
    let fast_paths: AHashMap<NodeId, Arc<SessionFastPath>> = [&a, &b, &h]
        .into_iter()
        .map(|node| {
            let fast_path = node
                .ctx
                .registry()
                .get(SESSION)
                .expect("fast path registered before Ready / first report");
            (node.id, fast_path)
        })
        .collect();
    assert!(!fast_paths[&H].is_receiver);
    // B reached S without any reverse route: through the hop learned from S's manifest
    assert_eq!(b.ctx.control_plane().learned_reverse_hop(S), Some(H));
    assert_eq!(b.ctx.control_plane().next_hop(S), Ok(H));

    // data: per block ESIs 0,1 on tree 0 (first hop A) and ESI 2 plus ESI 3 (even blocks) or a
    // RaptorQ repair symbol (odd blocks) on tree 1 (first hop H)
    let object: Vec<u8> = (0..BLOCKS as usize * BLOCK_SIZE)
        .map(|i| (i * 7 % 251) as u8)
        .collect();
    let source_edges = s.ctx.data_edges();
    for block_id in 0..BLOCKS {
        let start = block_id as usize * BLOCK_SIZE;
        let block = &object[start..start + BLOCK_SIZE];
        let source = |esi: usize| &block[esi * SYMBOL_SIZE..(esi + 1) * SYMBOL_SIZE];
        let encoder = Encoder::from_block(
            BlockParams::new(K, SYMBOL_SIZE, block_seed(SESSION, block_id)),
            block,
        )
        .expect("encoder");
        let tree1_last = if block_id % 2 == 0 {
            (3, source(3).to_vec())
        } else {
            (5, encoder.coded_symbol(5).expect("repair symbol"))
        };
        let symbols = [
            (A, 0u16, 0u32, source(0).to_vec()),
            (A, 0, 1, source(1).to_vec()),
            (H, 1, 2, source(2).to_vec()),
            (H, 1, tree1_last.0, tree1_last.1),
        ];
        for (first_hop, tree_id, esi, payload) in symbols {
            let capped = ChildEdges::push_tbp_symbol(
                source_edges.as_ref(),
                first_hop,
                SESSION,
                symbol_frame(block_id, esi, tree_id, &payload),
            )
            .expect("first-hop data edge");
            assert!(!capped);
        }
    }

    // both receivers decode the exact object; relays forwarded through the data readers
    for (id, sink, progress, _) in &receivers {
        wait_until(&format!("node {id} decodes the object"), || {
            progress.object_complete_at().is_some()
        })
        .await;
        assert_eq!(*sink.lock().await, object, "node {id} sink");
        assert_eq!(progress.synthetic_mismatch_blocks(), 0);
    }
    for (node, tree0, tree1) in [
        (A, PER_TREE, PER_TREE),
        (B, PER_TREE, PER_TREE),
        (H, 0, PER_TREE),
    ] {
        let fast_path = &fast_paths[&node];
        wait_until(&format!("node {node} counts every symbol"), || {
            fast_path.rx_tree_count(0) == tree0 && fast_path.rx_tree_count(1) == tree1
        })
        .await;
        assert_eq!(fast_path.rx_rejected_frames.load(Ordering::Relaxed), 0);
        assert!(!fast_path.is_faulted(), "node {node}");
    }

    // SourceDone round 0 with the per-tree sent counts; both receivers answer Complete
    for node in [A, B] {
        s.ctx
            .control_plane()
            .send_control(
                SESSION,
                node,
                &LosslessSessionControl::SourceDone {
                    round_id: 0,
                    per_tree_sent: vec![(0, PER_TREE), (1, PER_TREE)],
                },
            )
            .expect("SourceDone leaves node S");
    }
    pump_until(
        &mut inbox,
        &mut view,
        "Complete from both receivers",
        |view| {
            [A, B].iter().all(|node| {
                view.needs
                    .get(node)
                    .is_some_and(|needs| needs.contains(&(0, NeedReport::Complete)))
            })
        },
    )
    .await;

    // reports carry cumulative per-tree counts and the directed out-edges
    pump_until(&mut inbox, &mut view, "final cumulative reports", |view| {
        [A, B].iter().all(|node| {
            view.latest(*node).is_some_and(|report| {
                report.complete && report.trees == vec![(0, PER_TREE), (1, PER_TREE)]
            })
        })
    })
    .await;
    let relay = view.latest(H).expect("relay reports");
    assert!(!relay.receiver && !relay.complete && relay.trees.is_empty());
    assert_eq!(relay.edges, vec![3]);
    assert_eq!(view.latest(A).expect("A").edges, vec![3]);
    assert_eq!(view.latest(B).expect("B").edges, vec![2]);
    assert!(view.unexpected.is_empty(), "{:?}", view.unexpected);

    // SessionEnd tears every node down and leaves a tombstone
    for node in [A, B, H] {
        s.ctx
            .control_plane()
            .send_control(
                SESSION,
                node,
                &LosslessSessionControl::SessionEnd {
                    ctrl_seq: 1,
                    flags: 0,
                },
            )
            .expect("SessionEnd leaves node S");
    }
    for (id, _, _, handle) in &mut receivers {
        let outcome = timeout(STEP_TIMEOUT, handle.wait())
            .await
            .unwrap_or_else(|_| panic!("node {id} session ends"));
        assert_eq!(outcome, SessionOutcome::Completed, "node {id}");
    }
    for node in [&a, &b, &h] {
        wait_until(&format!("node {} tombstones the session", node.id), || {
            node.ctx.registry().get(SESSION).is_none() && node.ctx.registry().is_tombstoned(SESSION)
        })
        .await;
        assert!(fast_paths[&node.id].is_closed());
    }

    // nothing took the legacy processor path, and the readers did the work
    for node in [&mut s, &mut a, &mut b, &mut h] {
        assert!(
            node.processor_rx.try_recv().is_err(),
            "node {}: a TBP frame reached the processor",
            node.id
        );
        let stats = node.ctx.stats();
        assert_eq!(stats.symbols_rejected.load(Ordering::Relaxed), 0);
        assert_eq!(stats.control_dropped.load(Ordering::Relaxed), 0);
        assert_eq!(stats.legacy_offloaded.load(Ordering::Relaxed), 0);
    }
    for (node, symbols) in [(A, 2 * PER_TREE), (B, 2 * PER_TREE), (H, PER_TREE)] {
        let ctx = &[&a, &b, &h]
            .into_iter()
            .find(|n| n.id == node)
            .expect("node")
            .ctx;
        assert_eq!(
            ctx.stats().symbols_accepted.load(Ordering::Relaxed),
            symbols
        );
    }
    // multi-hop control through the helper: S -> B (Manifest, SourceDone, SessionEnd) and
    // B -> S (Ready, reports, Need) all transit H
    assert!(h.ctx.stats().control_forwarded.load(Ordering::Relaxed) >= 6);
    assert_eq!(a.ctx.stats().control_forwarded.load(Ordering::Relaxed), 0);
    assert_eq!(b.ctx.stats().control_forwarded.load(Ordering::Relaxed), 0);

    for node in [&s, &a, &b, &h] {
        node.server.abort();
    }
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "end-to-end transfer took {:?}",
        started.elapsed()
    );
}

// ----- the real TBP sender: Family and Generated -----

mod real_sender {
    use super::*;
    use crate::node::config::{LosslessTbpParams, TbpTreeMode as ConfigTreeMode};
    use crate::node::session::runtime::{SenderRequest, SessionConfig, TbpSenderSpec};
    use crate::node::session::sender::tbp::TbpSenderStats;
    use crate::node::session::synthetic::fill_synthetic_payload;

    const BLOCKS: u64 = 64;
    const K: usize = 16;
    const BLOCK_SIZE: usize = K * SYMBOL_SIZE;
    const RUN_TIMEOUT: Duration = Duration::from_secs(10);

    /// One step of a bottleneck script, applied `at` after the sender starts: every data edge is
    /// paced at `base` (one frame per interval; `None` = full speed) except the listed edges,
    /// which are paced at `throttle` and carry `cross_traffic` simulated backlog symbols.
    struct Shift {
        at: Duration,
        edges: Vec<(NodeId, NodeId)>,
    }

    struct Options {
        payload: Payload,
        fifo_cap: Option<u64>,
        tree_mode: ConfigTreeMode,
        params: LosslessTbpParams,
        blocks: u64,
        base: Option<Duration>,
        throttle: Duration,
        cross_traffic: u64,
        shifts: Vec<Shift>,
        /// Re-dial the `Default` data socket `dialer -> acceptor` at this time (a reconnect that
        /// replaces both directions' edges and drops whatever they still queued); the session
        /// must then fault and abort instead of losing frames silently.
        replace_link: Option<(Duration, NodeId, NodeId)>,
    }

    impl Options {
        fn family(payload: Payload, fifo_cap: Option<u64>) -> Self {
            Self {
                payload,
                fifo_cap,
                tree_mode: ConfigTreeMode::Family,
                params: LosslessTbpParams::default(),
                blocks: BLOCKS,
                base: None,
                throttle: Duration::ZERO,
                cross_traffic: 0,
                shifts: Vec::new(),
                replace_link: None,
            }
        }

        fn generated(params: LosslessTbpParams) -> Self {
            Self {
                tree_mode: ConfigTreeMode::Generated,
                params,
                ..Self::family(Payload::Synthetic, None)
            }
        }

        fn object_bytes(&self) -> u64 {
            self.blocks * BLOCK_SIZE as u64
        }

        fn source_symbols(&self) -> u64 {
            self.blocks * K as u64
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Payload {
        /// No source buffer: the sender emits the synthetic pattern, receivers verify it.
        Synthetic,
        /// A real source buffer decoded into buffer sinks.
        Buffer,
    }

    struct RunSummary {
        elapsed: Duration,
        per_tree_sent: Vec<(u16, u64)>,
        extras: u64,
        /// End-game limit (in-flight count at the sweep) plus forced repairs from `Need`.
        extras_allowed: u64,
        source_done_rounds: usize,
        source_symbols: u64,
        stats: Arc<TbpSenderStats>,
        /// Highest tree-plan generation installed at any relay or receiver.
        max_plan_generation: u16,
        /// `TreeDescriptor` frames installed by the relays' and receivers' data readers.
        descriptors_installed: u64,
        /// Symbols the receivers missed because they arrived after a teardown.
        late_symbols: u64,
    }

    fn object(bytes: u64) -> Vec<u8> {
        (0..bytes as usize).map(|i| (i * 7 % 251) as u8).collect()
    }

    fn spec() -> TbpSenderSpec {
        TbpSenderSpec {
            directed_edges: vec![(S, A), (A, B), (S, H), (H, B), (B, A)],
            family_trees: vec![(0, vec![(S, A), (A, B)]), (1, vec![(S, H), (H, B), (B, A)])],
        }
    }

    /// TBP-Generated: every direction of every link; trees are generated over them.
    fn generated_spec() -> TbpSenderSpec {
        let links = [(S, A), (A, B), (S, H), (H, B)];
        TbpSenderSpec {
            directed_edges: links.iter().flat_map(|&(u, v)| [(u, v), (v, u)]).collect(),
            family_trees: vec![],
        }
    }

    fn data_edge(
        node: &TestNode,
        remote: NodeId,
    ) -> crate::node::network::edge::EdgeTransportHandle {
        node.processors
            .transport_registry()
            .edges()
            .data_edge(remote)
            .unwrap_or_else(|| panic!("data edge {} -> {remote}", node.id))
    }

    async fn wait_for_fast_path(node: &TestNode, session: SessionId) -> Arc<SessionFastPath> {
        timeout(STEP_TIMEOUT, async {
            loop {
                if let Some(fast_path) = node.ctx.registry().get(session) {
                    return fast_path;
                }
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("node {} installs the TBP manifest", node.id))
    }

    /// Last `SourceDone` seen in a node's tapped control frames, and whether `SessionEnd` came.
    fn source_done_and_end(
        tap: &mut mpsc::UnboundedReceiver<(SessionId, InboundFrame)>,
        expected_session: SessionId,
    ) -> (Vec<Vec<(u16, u64)>>, bool) {
        let mut rounds = Vec::new();
        let mut ended = false;
        while let Ok((session, frame)) = tap.try_recv() {
            assert_eq!(session, expected_session);
            match lossless_session::decode_control(&frame.bytes).map(|(_, control)| control) {
                Some(LosslessSessionControl::SourceDone { per_tree_sent, .. }) => {
                    rounds.push(per_tree_sent);
                }
                Some(LosslessSessionControl::SessionEnd { .. }) => ended = true,
                _ => {}
            }
        }
        (rounds, ended)
    }

    /// Runs a real TBP-Family session from S to receivers A and B (relay H) over real loopback
    /// edges and checks every end-to-end property; returns timings and counts.
    async fn run(session: SessionId, payload: Payload, fifo_cap: Option<u64>) -> RunSummary {
        run_with(session, Options::family(payload, fifo_cap)).await
    }

    /// Runs a real TBP session (Family or Generated) from S to receivers A and B (relay H) over
    /// real loopback edges, applying the bottleneck script, and checks every end-to-end property.
    async fn run_with(session: SessionId, options: Options) -> RunSummary {
        let fifo_cap = options.fifo_cap;
        let payload = options.payload;
        let tree_mode = options.tree_mode;
        let generated = tree_mode == ConfigTreeMode::Generated;
        let params = options.params.clone();
        let object_bytes = options.object_bytes();
        let source_symbols = options.source_symbols();
        let tweak = |config: &mut LocalConfig| {
            config.lossless_runtime_config.fec_default_symbols_per_block = K as u32;
            if let Some(cap) = fifo_cap {
                config.lossless_runtime_config.tbp.fifo_cap_symbols = cap;
            }
            config.lossless_runtime_config.tbp.tree_mode = tree_mode;
            config.lossless_runtime_config.tbp.params = params.clone();
        };
        let mut s = spawn_node_with(S, &tweak).await;
        let mut a = spawn_node_with(A, &tweak).await;
        let mut b = spawn_node_with(B, &tweak).await;
        let mut h = spawn_node_with(H, &tweak).await;
        link(&s, &a).await;
        link(&s, &h).await;
        link(&a, &b).await;
        link(&b, &h).await;
        // the controller's forward route; replies use learned reverse hops
        s.ctx
            .control_plane()
            .install_unicast_routes(&[unicast(1, S, B, H)]);

        let runtime = |node: &TestNode| {
            LosslessRuntimeHandle::new(
                node.processors.clone(),
                node.config.lossless_runtime_config.clone(),
                Some(node.ctx.services()),
            )
        };
        let source_runtime = runtime(&s);
        s.ctx.connect_runtime(source_runtime.clone());
        h.ctx.connect_runtime(runtime(&h));
        let mut taps = AHashMap::new();
        let mut receivers = Vec::new();
        for node in [&a, &b] {
            let inner = runtime(node);
            let (tee, tap) = LosslessRuntimeHandle::tee_for_test(inner.clone());
            node.ctx.connect_runtime(tee);
            taps.insert(node.id, tap);
            let sink = (payload == Payload::Buffer).then(|| Arc::new(Mutex::new(Vec::new())));
            let progress = Arc::new(ReceiverProgress::default());
            let handle = inner
                .start_receiver(ReceiverRequest {
                    session_id: session,
                    route: TransportRoute {
                        src_ip: Ipv4Addr::LOCALHOST,
                        dst_ip: Ipv4Addr::LOCALHOST,
                        src_port: 1,
                        dst_port: 2,
                    },
                    local_node_id: node.id,
                    sink_buffer: sink.clone(),
                    sink_file: None,
                    progress: Some(Arc::clone(&progress)),
                    verify_synthetic: payload == Payload::Synthetic,
                    use_tbp: None,
                })
                .await
                .expect("TBP receiver starts");
            receivers.push((node.id, sink, progress, handle));
        }

        let all_edges = [
            (&s, A),
            (&a, S),
            (&s, H),
            (&h, S),
            (&a, B),
            (&b, A),
            (&h, B),
            (&b, H),
        ];
        let apply_pacing = |paced: &[(NodeId, NodeId)]| {
            for (node, remote) in all_edges {
                let edge = data_edge(node, remote);
                let throttled = paced.contains(&(node.id, remote));
                edge.set_test_pacing(if throttled {
                    Some(options.throttle)
                } else {
                    options.base
                });
                edge.load().set_test_cross_traffic(if throttled {
                    options.cross_traffic
                } else {
                    0
                });
            }
        };
        apply_pacing(&[]);

        let started = std::time::Instant::now();
        source_runtime.set_controller_topology_ready(true).await;
        let config = LocalConfig::default();
        let mut sender = source_runtime
            .start_sender(SenderRequest {
                session: SessionConfig {
                    session_id: session,
                    block_size: BLOCK_SIZE,
                },
                route: TransportRoute {
                    src_ip: S.ip_addr(config.user_space_base_addr, config.local_netmask),
                    dst_ip: Ipv4Addr::new(239, 1, 1, 1),
                    src_port: 4100,
                    dst_port: 5100,
                },
                pacing: None,
                receiver_ids: vec![A, B],
                total_bytes: object_bytes,
                source_buffer: match payload {
                    Payload::Synthetic => Bytes::new(),
                    Payload::Buffer => Bytes::from(object(object_bytes)),
                },
                ready_grace_ms: 3_000,
                peer_report_timeout_ms: 5_000,
                tbp: Some(if generated { generated_spec() } else { spec() }),
                use_tbp: None,
                group_id: None,
            })
            .await
            .expect("TBP sender starts");
        let stats = crate::node::session::sender::tbp::test_stats::take(session)
            .expect("sender stats registered at start");

        let fast_paths: AHashMap<NodeId, Arc<SessionFastPath>> = [&a, &b, &h]
            .into_iter()
            .map(|node| async move { (node.id, wait_for_fast_path(node, session).await) })
            .collect::<futures_util::future::JoinAll<_>>()
            .await
            .into_iter()
            .collect();

        // the bottleneck script runs while the session does; plan generations are sampled
        let mut max_plan_generation = 0;
        let mut next_shift = 0;
        let mut replace_link = options.replace_link;
        let deadline = started + RUN_TIMEOUT;
        let outcome = loop {
            if let Ok(outcome) = timeout(Duration::from_millis(2), sender.wait()).await {
                break outcome;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the TBP sender finishes"
            );
            if next_shift < options.shifts.len()
                && started.elapsed() >= options.shifts[next_shift].at
            {
                apply_pacing(&options.shifts[next_shift].edges);
                next_shift += 1;
            }
            if let Some((at, dialer, acceptor)) = replace_link
                && started.elapsed() >= at
            {
                replace_link = None;
                let node = |id: NodeId| {
                    [&s, &a, &b, &h]
                        .into_iter()
                        .find(|node| node.id == id)
                        .expect("test node")
                };
                let (dialer, acceptor) = (node(dialer), node(acceptor));
                NetworkInterfaceHandle::new_as_client(
                    dialer.config.clone(),
                    acceptor.id,
                    acceptor.addr.clone(),
                    TransportScope::Default,
                    dialer.processors.clone(),
                    test_reporter(),
                )
                .await
                .expect("re-dial the data socket");
            }
            for fast_path in fast_paths.values() {
                for tree in 0..fast_path.tree_slot_count() as u16 {
                    if let Some(plan) = fast_path.tree_plan(tree) {
                        max_plan_generation = max_plan_generation.max(plan.generation);
                    }
                }
            }
        };
        let elapsed = started.elapsed();
        if options.replace_link.is_some() {
            // the replaced edges dropped queued frames: a node faulted and the source aborted
            assert_eq!(outcome, SessionOutcome::Aborted, "sender outcome");
            for (id, _, _, handle) in &mut receivers {
                let outcome = timeout(STEP_TIMEOUT, handle.wait())
                    .await
                    .unwrap_or_else(|_| panic!("node {id} session ends"));
                assert_eq!(outcome, SessionOutcome::Aborted, "node {id}");
            }
            let faults: Vec<(NodeId, Option<TbpFaultReason>)> = fast_paths
                .iter()
                .map(|(id, fast_path)| (*id, fast_path.fault_reason()))
                .collect();
            assert!(
                faults.iter().any(|(_, reason)| matches!(
                    reason,
                    Some(TbpFaultReason::MissingChildEdge | TbpFaultReason::InboundSocketMismatch)
                )),
                "the lost frames were detected: {faults:?}"
            );
            eprintln!("edge replacement detected after {elapsed:?}: {faults:?}");
            for node in [&s, &a, &b, &h] {
                node.server.abort();
            }
            return RunSummary {
                elapsed,
                per_tree_sent: Vec::new(),
                extras: 0,
                extras_allowed: 0,
                source_done_rounds: 0,
                source_symbols,
                stats,
                max_plan_generation,
                descriptors_installed: 0,
                late_symbols: 0,
            };
        }
        assert_eq!(outcome, SessionOutcome::Completed, "sender outcome");
        apply_pacing(&[]);
        for (node, remote) in all_edges {
            data_edge(node, remote).set_test_pacing(None);
        }

        // both receivers decoded the exact object and ended with SessionEnd
        let mut expected = vec![0u8; object_bytes as usize];
        fill_synthetic_payload(0, object_bytes, &mut expected);
        let expected = match payload {
            Payload::Synthetic => expected,
            Payload::Buffer => object(object_bytes),
        };
        for (id, sink, progress, handle) in &mut receivers {
            let outcome = timeout(STEP_TIMEOUT, handle.wait())
                .await
                .unwrap_or_else(|_| panic!("node {id} session ends"));
            assert_eq!(outcome, SessionOutcome::Completed, "node {id}");
            assert!(progress.object_complete_at().is_some(), "node {id}");
            assert_eq!(progress.synthetic_mismatch_blocks(), 0, "node {id}");
            if let Some(sink) = sink {
                assert!(*sink.lock().await == expected, "node {id} sink differs");
            }
        }

        // The sender's final per-tree S_k bound what each tree delivered. Equality is not
        // guaranteed: the session ends on the receivers' `object_complete` reports (with
        // no SourceDone round when nothing was lost), so SessionEnd may tear a receiver (or an
        // upstream relay) down before trailing symbols arrive; those are dropped as late frames
        // (checked below). Any SourceDone round that did happen carries the same S_k for every
        // receiver.
        let per_tree_sent = stats
            .per_tree_sent
            .lock()
            .expect("sender per-tree counts")
            .clone();
        assert!(!per_tree_sent.is_empty(), "the sender recorded its S_k");
        let mut source_done_rounds = None;
        let mut last_round_sent: Option<Vec<(u16, u64)>> = None;
        for id in [A, B] {
            let (rounds, ended) =
                source_done_and_end(taps.get_mut(&id).expect("receiver tap"), session);
            assert!(ended, "node {id} got SessionEnd");
            assert_eq!(
                *source_done_rounds.get_or_insert(rounds.len()),
                rounds.len(),
                "every receiver sees the same SourceDone rounds"
            );
            if let Some(last) = rounds.last() {
                assert_eq!(
                    last_round_sent.get_or_insert_with(|| last.clone()),
                    last,
                    "every receiver sees the same S_k"
                );
            }
            for &(tree, sent) in &per_tree_sent {
                assert!(
                    fast_paths[&id].rx_tree_count(tree) <= sent,
                    "node {id}: tree {tree} received more than S_k"
                );
            }
        }
        if generated {
            // the relay carried at most what each slot sent (only the trees through it)
            for &(tree, sent) in &per_tree_sent {
                assert!(
                    fast_paths[&H].rx_tree_count(tree) <= sent,
                    "relay H, slot {tree}"
                );
            }
        } else {
            let tree1 = per_tree_sent
                .iter()
                .find(|(tree, _)| *tree == 1)
                .map_or(0, |(_, sent)| *sent);
            assert_eq!(
                fast_paths[&H].rx_tree_count(1),
                tree1,
                "relay H forwarded tree 1"
            );
            assert_eq!(fast_paths[&H].rx_tree_count(0), 0);
        }
        let total_sent: u64 = per_tree_sent.iter().map(|(_, sent)| sent).sum();
        assert!(total_sent >= source_symbols, "{per_tree_sent:?}");
        let extras = total_sent - source_symbols;
        // the controller's own accounting matches the wire, and its extras obey the end game:
        // at most one extra per original still in flight at the sweep, plus forced repairs
        assert_eq!(stats.extras.load(Ordering::Relaxed), extras);
        let extras_allowed = stats.extra_limit.load(Ordering::Relaxed)
            + stats.extras_requested.load(Ordering::Relaxed);
        assert!(
            extras <= extras_allowed,
            "extras {extras} exceed the end-game limit {extras_allowed}"
        );

        // SessionEnd tore every node down; no TBP frame took the legacy processor path
        for node in [&a, &b, &h] {
            wait_until(&format!("node {} tombstones the session", node.id), || {
                node.ctx.registry().get(session).is_none()
                    && node.ctx.registry().is_tombstoned(session)
            })
            .await;
            assert!(fast_paths[&node.id].is_closed());
            assert_eq!(
                fast_paths[&node.id]
                    .rx_rejected_frames
                    .load(Ordering::Relaxed),
                0
            );
        }
        // every symbol a receiver misses was dropped as a late frame after a teardown: each
        // drop (at the receiver or upstream) costs at most every receiver one symbol
        let late_symbols: u64 = [A, B]
            .iter()
            .flat_map(|id| {
                per_tree_sent
                    .iter()
                    .map(|&(tree, sent)| sent - fast_paths[id].rx_tree_count(tree))
            })
            .sum();
        wait_until("every missing trailing symbol was dropped as late", || {
            let drops: u64 = [&a, &b, &h]
                .iter()
                .map(|node| node.ctx.registry().tombstone_drops())
                .sum();
            late_symbols <= 2 * drops
        })
        .await;
        let mut descriptors_installed = 0;
        for node in [&mut s, &mut a, &mut b, &mut h] {
            assert!(
                node.processor_rx.try_recv().is_err(),
                "node {}: a TBP frame reached the processor",
                node.id
            );
            let stats = node.ctx.stats();
            assert_eq!(stats.symbols_rejected.load(Ordering::Relaxed), 0);
            assert_eq!(stats.legacy_offloaded.load(Ordering::Relaxed), 0);
            // the descriptor barrier: no symbol ever arrived before its (tree, generation)
            assert_eq!(
                stats.symbols_before_descriptor.load(Ordering::Relaxed),
                0,
                "node {}",
                node.id
            );
            assert_eq!(stats.descriptors_rejected.load(Ordering::Relaxed), 0);
            descriptors_installed += stats.descriptors_installed.load(Ordering::Relaxed);
        }
        if generated {
            assert!(stats.descriptors_sent.load(Ordering::Relaxed) >= 1);
            // each descriptor reaches every tree node: at least the two receivers
            assert!(descriptors_installed >= 2 * stats.descriptors_sent.load(Ordering::Relaxed));
        } else {
            assert_eq!(
                descriptors_installed, 0,
                "Family trees travel in the manifest"
            );
        }
        if let Some(cap) = fifo_cap {
            // the tiny cap engaged on the source's first hops and on relays
            let engagements = |node: &TestNode, remote: NodeId| {
                node.processors
                    .transport_registry()
                    .edges()
                    .data_edge(remote)
                    .map_or(0, |edge| {
                        edge.load().cap_engagements.load(Ordering::Relaxed)
                    })
            };
            let source = engagements(&s, A) + engagements(&s, H);
            let relays = engagements(&a, B) + engagements(&h, B) + engagements(&b, A);
            assert!(source > 0, "cap {cap} never engaged at the source");
            assert!(relays > 0, "cap {cap} never engaged at a relay");
        }
        for node in [&s, &a, &b, &h] {
            node.server.abort();
        }
        RunSummary {
            elapsed,
            per_tree_sent,
            extras,
            extras_allowed,
            source_done_rounds: source_done_rounds.unwrap_or_default(),
            source_symbols,
            stats,
            max_plan_generation,
            descriptors_installed,
            late_symbols,
        }
    }

    fn report(name: &str, summary: &RunSummary) {
        tracing::info!(
            name,
            elapsed_ms = summary.elapsed.as_millis() as u64,
            per_tree_sent = ?summary.per_tree_sent,
            extras = summary.extras,
            source_done_rounds = summary.source_done_rounds,
            "TBP real-sender end-to-end run"
        );
        let stats = &summary.stats;
        eprintln!(
            "{name}: {:?}, S_k {:?}, extras {} ({:.1}%, allowed {}), SourceDone rounds {}, \
             trees added {} retired {} replaced {} recycled {}, max generation {} (plans {}), \
             descriptors sent {} installed {}, late symbols {}",
            summary.elapsed,
            summary.per_tree_sent,
            summary.extras,
            100.0 * summary.extras as f64 / summary.source_symbols as f64,
            summary.extras_allowed,
            summary.source_done_rounds,
            stats.trees_added.load(Ordering::Relaxed),
            stats.trees_retired.load(Ordering::Relaxed),
            stats.trees_replaced.load(Ordering::Relaxed),
            stats.slots_recycled.load(Ordering::Relaxed),
            stats.max_generation.load(Ordering::Relaxed),
            summary.max_plan_generation,
            stats.descriptors_sent.load(Ordering::Relaxed),
            summary.descriptors_installed,
            summary.late_symbols,
        );
    }

    // Extras are bounded inside `run` by the controller's own end-game limit (load-independent);
    // a session runs in well under a second on loopback, `RUN_TIMEOUT` only guards hangs.

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn real_sender_family_session_with_synthetic_payload() {
        let summary = run(0x7B9_5E01, Payload::Synthetic, None).await;
        report("synthetic", &summary);
        assert!(summary.elapsed < RUN_TIMEOUT);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn real_sender_family_session_into_buffer_sinks() {
        let summary = run(0x7B9_5E02, Payload::Buffer, None).await;
        report("buffer", &summary);
    }

    /// A 4-symbol FIFO cap on every edge forces source cap waits (`below_cap`) and relay
    /// `wait_below_cap` pauses; the session still completes exactly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn real_sender_family_session_under_a_tiny_fifo_cap() {
        let summary = run(0x7B9_5E03, Payload::Synthetic, Some(4)).await;
        report("tiny-cap", &summary);
    }

    /// TBP-Generated over the real overlay: trees are generated over every link direction,
    /// announced with `TreeDescriptor`s on the data sockets (relayed by H and the receivers'
    /// readers), and the object decodes exactly; no symbol precedes its descriptor, no frame is
    /// rejected or takes the processor path.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn real_sender_generated_session_announces_trees_and_decodes_exactly() {
        let params = LosslessTbpParams {
            n_max: 4,
            // no retirement, however slow the host: every slot keeps generation 1
            idle_s: 60.0,
            ..LosslessTbpParams::default()
        };
        let summary = run_with(0x7B9_6E01, Options::generated(params)).await;
        report("generated", &summary);
        let stats = &summary.stats;
        assert!(stats.trees_added.load(Ordering::Relaxed) >= 1);
        assert!(summary.max_plan_generation >= 1);
        assert_eq!(
            stats.max_generation.load(Ordering::Relaxed),
            1,
            "no slot recycled"
        );
    }

    /// Use the same profile as the namespace example over real TCP edges. The harness also
    /// checks the decoded bytes at both receivers and verifies descriptor ordering.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn generated_v5_profile_delivers_exactly() {
        let params: LosslessTbpParams = toml::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../examples/ns-lossless/tbp-v5.toml"
        )))
        .unwrap();
        assert!(params.price_path && params.virtual_queues && params.eg_decode);
        assert!(!params.inbound_backlog);
        assert_eq!(params.source_cap_symbols, 4);
        assert_eq!(params.gain_depth, 2.0);
        let summary = run_with(0x7B9_6E04, Options::generated(params)).await;
        assert!(summary.stats.trees_added.load(Ordering::Relaxed) > 0);
        assert!(summary.max_plan_generation > 0);
    }

    /// Dynamic bottleneck shift: every edge is slow-drained, and the bottleneck (a slower drain
    /// plus a simulated cross-traffic backlog) moves across A->B, H->B, B->A and S->A. With
    /// `n_max = 2` the trees through the current bottleneck are retired or replaced and their
    /// slots recycled under new generations; the session still decodes exactly with an exact
    /// `S_k` barrier, no stale-generation rejects and no processor-path frames.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn real_sender_generated_session_recycles_slots_under_a_shifting_bottleneck() {
        let params = LosslessTbpParams {
            n_max: 2,
            gen_period_s: 0.01,
            idle_s: 0.02,
            pend_s: 0.02,
            v: 16.0,
            v_min: 4.0,
            ..LosslessTbpParams::default()
        };
        let ms = Duration::from_millis;
        let shift = |at: u64, edge: (NodeId, NodeId)| Shift {
            at: ms(at),
            edges: vec![edge],
        };
        let options = Options {
            blocks: 600,
            base: Some(Duration::from_micros(250)),
            throttle: ms(1),
            cross_traffic: 200,
            shifts: vec![
                shift(150, (A, B)),
                shift(450, (H, B)),
                shift(750, (B, A)),
                shift(1050, (S, A)),
                Shift {
                    at: ms(1350),
                    edges: vec![],
                },
            ],
            ..Options::generated(params)
        };
        let summary = run_with(0x7B9_6E02, options).await;
        report("generated-shift", &summary);
        let stats = &summary.stats;
        assert!(
            stats.slots_recycled.load(Ordering::Relaxed) >= 1,
            "no slot was recycled"
        );
        assert!(stats.max_generation.load(Ordering::Relaxed) >= 2);
        assert!(
            summary.max_plan_generation >= 2,
            "nodes installed a recycled plan"
        );
        assert!(
            stats.trees_retired.load(Ordering::Relaxed) >= 1,
            "the shifting bottleneck retired trees"
        );
        assert!(summary.elapsed < RUN_TIMEOUT);
    }

    /// A data socket used by generated trees is replaced mid-session (a reconnect of A-B drops
    /// both directions' queued frames): the relay watching that child edge, or the child
    /// receiving the tree's symbols on the new socket, faults the session and the source
    /// aborts; the transfer never completes with silently lost frames.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn real_sender_generated_session_aborts_when_a_tree_edge_is_replaced() {
        let params = LosslessTbpParams {
            n_max: 4,
            idle_s: 60.0,
            ..LosslessTbpParams::default()
        };
        let options = Options {
            blocks: 600,
            base: Some(Duration::from_micros(250)),
            replace_link: Some((Duration::from_millis(300), A, B)),
            ..Options::generated(params)
        };
        let summary = run_with(0x7B9_6E03, options).await;
        let stats = &summary.stats;
        assert!(stats.descriptors_sent.load(Ordering::Relaxed) >= 2);
        assert!(summary.elapsed < RUN_TIMEOUT);
    }
}

// ----- session lifecycle over the real overlay (python-api readiness) -----

mod lifecycle {
    use super::*;
    use crate::node::config::{LosslessTbpParams, TbpTreeMode as ConfigTreeMode};
    use crate::node::session::api::{
        LosslessSessionHandle, StartError, deterministic_multicast_session_id,
    };
    use crate::node::session::runtime::{SenderRequest, SessionConfig, TbpSenderSpec};

    const GROUP: u64 = 42;
    const LC_K: usize = 16;
    const LC_BLOCKS: u64 = 32;
    const LC_BLOCK_SIZE: usize = LC_K * SYMBOL_SIZE;
    /// The last block is short.
    const OBJECT_BYTES: u64 = LC_BLOCKS * LC_BLOCK_SIZE as u64 - 777;
    const SESSION_TIMEOUT: Duration = Duration::from_secs(10);

    type Sink = Arc<Mutex<Vec<u8>>>;

    /// Nodes S, A, B, H of the module topology, each with its own lossless runtime connected to
    /// its TBP context.
    struct Cluster {
        nodes: Vec<TestNode>,
        runtimes: AHashMap<NodeId, LosslessRuntimeHandle>,
        tree_mode: ConfigTreeMode,
    }

    impl Cluster {
        async fn new(tree_mode: ConfigTreeMode) -> Self {
            let tweak = |config: &mut LocalConfig| {
                config.lossless_runtime_config.fec_default_symbols_per_block = LC_K as u32;
                config.lossless_runtime_config.tbp.tree_mode = tree_mode;
                config.lossless_runtime_config.tbp.params = LosslessTbpParams {
                    n_max: 4,
                    idle_s: 60.0,
                    ..LosslessTbpParams::default()
                };
            };
            let s = spawn_node_with(S, tweak).await;
            let a = spawn_node_with(A, tweak).await;
            let b = spawn_node_with(B, tweak).await;
            let h = spawn_node_with(H, tweak).await;
            link(&s, &a).await;
            link(&s, &h).await;
            link(&a, &b).await;
            link(&b, &h).await;
            s.ctx
                .control_plane()
                .install_unicast_routes(&[unicast(1, S, B, H)]);
            let mut runtimes = AHashMap::new();
            for node in [&s, &a, &b, &h] {
                let runtime = LosslessRuntimeHandle::new(
                    node.processors.clone(),
                    node.config.lossless_runtime_config.clone(),
                    Some(node.ctx.services()),
                );
                node.ctx.connect_runtime(runtime.clone());
                runtimes.insert(node.id, runtime);
            }
            runtimes[&S].set_controller_topology_ready(true).await;
            Self {
                nodes: vec![s, a, b, h],
                runtimes,
                tree_mode,
            }
        }

        fn node(&self, id: NodeId) -> &TestNode {
            self.nodes
                .iter()
                .find(|node| node.id == id)
                .expect("cluster node")
        }

        /// Family: `0: S -> A -> B`, `1: S -> H -> B -> A`; Generated: every link direction.
        fn spec(&self) -> TbpSenderSpec {
            match self.tree_mode {
                ConfigTreeMode::Family => TbpSenderSpec {
                    directed_edges: vec![(S, A), (A, B), (S, H), (H, B), (B, A)],
                    family_trees: vec![
                        (0, vec![(S, A), (A, B)]),
                        (1, vec![(S, H), (H, B), (B, A)]),
                    ],
                },
                ConfigTreeMode::Generated => TbpSenderSpec {
                    directed_edges: [(S, A), (A, B), (S, H), (H, B)]
                        .iter()
                        .flat_map(|&(u, v)| [(u, v), (v, u)])
                        .collect(),
                    family_trees: vec![],
                },
            }
        }

        async fn post_receiver(
            &self,
            id: NodeId,
            session: SessionId,
        ) -> Result<(LosslessSessionHandle, Sink), StartError> {
            let sink: Sink = Arc::new(Mutex::new(Vec::new()));
            let handle = self.runtimes[&id]
                .start_receiver(ReceiverRequest {
                    session_id: session,
                    route: TransportRoute {
                        src_ip: Ipv4Addr::LOCALHOST,
                        dst_ip: Ipv4Addr::LOCALHOST,
                        src_port: 1,
                        dst_port: 2,
                    },
                    local_node_id: id,
                    sink_buffer: Some(Arc::clone(&sink)),
                    sink_file: None,
                    progress: None,
                    verify_synthetic: false,
                    use_tbp: None,
                })
                .await?;
            Ok((handle, sink))
        }

        async fn start_sender(
            &self,
            session: SessionId,
            receivers: Vec<NodeId>,
            spec: TbpSenderSpec,
            ready_grace_ms: u64,
            object: &[u8],
        ) -> LosslessSessionHandle {
            let config = LocalConfig::default();
            self.runtimes[&S]
                .start_sender(SenderRequest {
                    session: SessionConfig {
                        session_id: session,
                        block_size: LC_BLOCK_SIZE,
                    },
                    route: TransportRoute {
                        src_ip: S.ip_addr(config.user_space_base_addr, config.local_netmask),
                        dst_ip: Ipv4Addr::new(239, 1, 1, 1),
                        src_port: 4100,
                        dst_port: 5100,
                    },
                    pacing: None,
                    receiver_ids: receivers,
                    total_bytes: object.len() as u64,
                    source_buffer: Bytes::copy_from_slice(object),
                    ready_grace_ms,
                    peer_report_timeout_ms: 5_000,
                    tbp: Some(spec),
                    use_tbp: Some(true),
                    group_id: None,
                })
                .await
                .expect("TBP sender starts")
        }

        /// Paces every data edge (one frame per `interval`; `None` = full speed).
        fn pace(&self, interval: Option<Duration>) {
            for (from, to) in [
                (S, A),
                (A, S),
                (S, H),
                (H, S),
                (A, B),
                (B, A),
                (H, B),
                (B, H),
            ] {
                self.node(from)
                    .processors
                    .transport_registry()
                    .edges()
                    .data_edge(to)
                    .expect("data edge")
                    .set_test_pacing(interval);
            }
        }

        /// No node keeps a fast path or a live runtime session for `session`.
        async fn assert_quiescent(&self, session: SessionId) {
            for node in &self.nodes {
                wait_until(
                    &format!("node {} drops session {session:#x}", node.id),
                    || node.ctx.registry().get(session).is_none(),
                )
                .await;
                let deadline = Instant::now() + STEP_TIMEOUT;
                loop {
                    let snapshot = self.runtimes[&node.id].snapshot_for_test().await;
                    if snapshot.live.is_empty() {
                        break;
                    }
                    assert!(
                        Instant::now() < deadline,
                        "node {} leaks sessions {:?}",
                        node.id,
                        snapshot.live
                    );
                    sleep(Duration::from_millis(5)).await;
                }
            }
        }

        fn shutdown(self) {
            for node in &self.nodes {
                node.server.abort();
            }
        }
    }

    fn object(seed: u64) -> Vec<u8> {
        (0..OBJECT_BYTES)
            .map(|i| ((i * 7 + seed * 131) % 251) as u8)
            .collect()
    }

    async fn wait_outcome(what: &str, handle: &mut LosslessSessionHandle) -> SessionOutcome {
        timeout(SESSION_TIMEOUT, handle.wait())
            .await
            .unwrap_or_else(|_| panic!("{what} ends"))
    }

    async fn assert_sink(id: NodeId, sink: &Sink, expected: &[u8]) {
        assert!(
            sink.lock().await.as_slice() == expected,
            "node {id} decoded a different object"
        );
    }

    /// Receivers posted 550 ms after the sender started (two manifest retries later) still
    /// join the startup quorum and decode the object exactly.
    async fn late_receivers_complete(tree_mode: ConfigTreeMode) {
        let cluster = Cluster::new(tree_mode).await;
        let session = deterministic_multicast_session_id(GROUP, S, 0);
        let object = object(0);
        let mut sender = cluster
            .start_sender(session, vec![A, B], cluster.spec(), 3_000, &object)
            .await;
        sleep(Duration::from_millis(550)).await;
        let mut receivers = Vec::new();
        for id in [A, B] {
            let (handle, sink) = cluster
                .post_receiver(id, session)
                .await
                .expect("late receiver starts");
            receivers.push((id, handle, sink));
        }
        assert_eq!(
            wait_outcome("sender", &mut sender).await,
            SessionOutcome::Completed
        );
        for (id, handle, sink) in &mut receivers {
            assert_eq!(
                wait_outcome("receiver", handle).await,
                SessionOutcome::Completed,
                "node {id}"
            );
            assert_sink(*id, sink, &object).await;
        }
        cluster.assert_quiescent(session).await;
        cluster.shutdown();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn late_receivers_join_a_family_session_and_complete_exactly() {
        late_receivers_complete(ConfigTreeMode::Family).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn late_receivers_join_a_generated_session_and_complete_exactly() {
        late_receivers_complete(ConfigTreeMode::Generated).await;
    }

    /// One of two receivers is never posted: the sender aborts at `ready_grace` (350 ms), the
    /// posted receiver and the relay tear down (no session left anywhere), and posting the
    /// second receiver afterwards fails fast instead of hanging forever.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn ready_grace_abort_tears_down_and_late_receivers_fail_fast() {
        let cluster = Cluster::new(ConfigTreeMode::Family).await;
        let session = deterministic_multicast_session_id(GROUP, S, 1);
        let (mut a, _) = cluster
            .post_receiver(A, session)
            .await
            .expect("receiver A starts");
        let started = Instant::now();
        let mut sender = cluster
            .start_sender(session, vec![A, B], cluster.spec(), 350, &object(1))
            .await;
        assert_eq!(
            wait_outcome("sender", &mut sender).await,
            SessionOutcome::Aborted
        );
        assert!(started.elapsed() >= Duration::from_millis(350));
        assert_eq!(
            wait_outcome("receiver A", &mut a).await,
            SessionOutcome::Aborted
        );
        wait_until("node B remembers the abort", || {
            cluster.node(B).ctx.registry().is_tombstoned(session)
        })
        .await;
        let startup_quorum_timeout = 0x101;
        assert_eq!(
            cluster.runtimes[&B].snapshot_for_test().await.aborted,
            vec![(session, startup_quorum_timeout)]
        );
        let late = timeout(STEP_TIMEOUT, cluster.post_receiver(B, session))
            .await
            .expect("a late start_receiver answers at once");
        assert!(
            matches!(late, Err(StartError::SessionAborted { reason, .. }) if reason == startup_quorum_timeout),
            "{:?}",
            late.err()
        );
        cluster.assert_quiescent(session).await;
        cluster.shutdown();
    }

    /// `abort()` on the sender mid-transfer: it sends `Abort` to every peer, and the relay and
    /// both receivers tear down long before any orphan timeout.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sender_abort_mid_transfer_tears_down_relay_and_receivers() {
        let cluster = Cluster::new(ConfigTreeMode::Family).await;
        let session = deterministic_multicast_session_id(GROUP, S, 2);
        let mut receivers = Vec::new();
        for id in [A, B] {
            receivers.push((
                id,
                cluster.post_receiver(id, session).await.expect("receiver"),
            ));
        }
        cluster.pace(Some(Duration::from_millis(2)));
        let mut sender = cluster
            .start_sender(session, vec![A, B], cluster.spec(), 3_000, &object(2))
            .await;
        wait_until("symbols flow", || {
            cluster
                .node(A)
                .ctx
                .registry()
                .get(session)
                .is_some_and(|fast_path| fast_path.rx_total_symbols.load(Ordering::Relaxed) > 0)
        })
        .await;
        sender.abort();
        assert_eq!(
            wait_outcome("sender", &mut sender).await,
            SessionOutcome::Aborted
        );
        for (id, (handle, _)) in &mut receivers {
            let outcome = timeout(STEP_TIMEOUT, handle.wait())
                .await
                .unwrap_or_else(|_| panic!("node {id} hears the Abort"));
            assert_eq!(outcome, SessionOutcome::Aborted, "node {id}");
        }
        cluster.pace(None);
        cluster.assert_quiescent(session).await;
        // the id is spent: a re-posted receiver fails at once instead of waiting forever
        assert!(matches!(
            cluster.post_receiver(A, session).await,
            Err(StartError::SessionEnded { .. })
        ));
        cluster.shutdown();
    }

    /// `abort()` on one receiver mid-transfer: it tells the source, which aborts the whole
    /// session (all-or-nothing), so the other receiver and the relay tear down too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn receiver_abort_mid_transfer_aborts_the_whole_session() {
        let cluster = Cluster::new(ConfigTreeMode::Family).await;
        let session = deterministic_multicast_session_id(GROUP, S, 3);
        let (mut a, _) = cluster.post_receiver(A, session).await.expect("receiver A");
        let (mut b, _) = cluster.post_receiver(B, session).await.expect("receiver B");
        cluster.pace(Some(Duration::from_millis(2)));
        let mut sender = cluster
            .start_sender(session, vec![A, B], cluster.spec(), 3_000, &object(3))
            .await;
        wait_until("symbols flow", || {
            cluster
                .node(B)
                .ctx
                .registry()
                .get(session)
                .is_some_and(|fast_path| fast_path.rx_total_symbols.load(Ordering::Relaxed) > 0)
        })
        .await;
        b.abort();
        assert_eq!(
            wait_outcome("receiver B", &mut b).await,
            SessionOutcome::Aborted
        );
        assert_eq!(
            timeout(STEP_TIMEOUT, sender.wait())
                .await
                .expect("the source hears the receiver's Abort"),
            SessionOutcome::Aborted
        );
        assert_eq!(
            timeout(STEP_TIMEOUT, a.wait())
                .await
                .expect("receiver A hears the source's Abort"),
            SessionOutcome::Aborted
        );
        cluster.pace(None);
        cluster.assert_quiescent(session).await;
        cluster.shutdown();
    }

    /// Receiver B is aborted before the sender starts (no Manifest ever reached it). B's
    /// runtime answers the first Manifest with `Abort`, so the sender fails in well under its
    /// 3 s `ready_grace` instead of waiting it out; A hears the source's Abort and nothing is
    /// left anywhere.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn receiver_aborted_before_its_manifest_fails_the_sender_fast() {
        let cluster = Cluster::new(ConfigTreeMode::Family).await;
        let session = deterministic_multicast_session_id(GROUP, S, 4);
        let (mut a, _) = cluster.post_receiver(A, session).await.expect("receiver A");
        let (mut b, _) = cluster.post_receiver(B, session).await.expect("receiver B");
        b.abort();
        assert_eq!(
            wait_outcome("receiver B", &mut b).await,
            SessionOutcome::Aborted
        );
        let started = Instant::now();
        let mut sender = cluster
            .start_sender(session, vec![A, B], cluster.spec(), 3_000, &object(4))
            .await;
        assert_eq!(
            wait_outcome("sender", &mut sender).await,
            SessionOutcome::Aborted
        );
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(1_000),
            "the sender waited {elapsed:?} for a receiver that was already aborted"
        );
        assert_eq!(
            timeout(STEP_TIMEOUT, a.wait())
                .await
                .expect("receiver A hears the source's Abort"),
            SessionOutcome::Aborted
        );
        cluster.assert_quiescent(session).await;
        assert!(cluster.node(B).ctx.registry().is_tombstoned(session));
        cluster.shutdown();
    }

    /// Three sequential transfers (epochs 0, 1, 2) from S through the helper relay H to A and
    /// B: each epoch is a fresh session id, so the relay spawns again every round and every
    /// round decodes its own object exactly.
    async fn repeated_rounds_complete(tree_mode: ConfigTreeMode) {
        let cluster = Cluster::new(tree_mode).await;
        for epoch in 0..3u64 {
            let session = deterministic_multicast_session_id(GROUP, S, epoch);
            let object = object(10 + epoch);
            let mut receivers = Vec::new();
            for id in [A, B] {
                let (handle, sink) = cluster
                    .post_receiver(id, session)
                    .await
                    .unwrap_or_else(|err| panic!("epoch {epoch}: node {id}: {err}"));
                receivers.push((id, handle, sink));
            }
            let mut sender = cluster
                .start_sender(session, vec![A, B], cluster.spec(), 3_000, &object)
                .await;
            assert_eq!(
                wait_outcome("sender", &mut sender).await,
                SessionOutcome::Completed,
                "epoch {epoch}"
            );
            for (id, handle, sink) in &mut receivers {
                assert_eq!(
                    wait_outcome("receiver", handle).await,
                    SessionOutcome::Completed,
                    "epoch {epoch}: node {id}"
                );
                assert_sink(*id, sink, &object).await;
            }
            // every node (the relay too, on its own SessionEnd) unregisters the session
            cluster.assert_quiescent(session).await;
            assert!(
                cluster.node(H).ctx.registry().is_tombstoned(session),
                "epoch {epoch}: the helper relay served the session"
            );
        }
        // reusing a spent epoch fails fast on both sides instead of timing out
        let spent = deterministic_multicast_session_id(GROUP, S, 0);
        assert!(matches!(
            cluster.post_receiver(A, spent).await,
            Err(StartError::SessionEnded { .. })
        ));
        let resend = cluster.runtimes[&S]
            .start_sender(SenderRequest {
                session: SessionConfig {
                    session_id: spent,
                    block_size: LC_BLOCK_SIZE,
                },
                route: TransportRoute {
                    src_ip: Ipv4Addr::LOCALHOST,
                    dst_ip: Ipv4Addr::new(239, 1, 1, 1),
                    src_port: 4100,
                    dst_port: 5100,
                },
                pacing: None,
                receiver_ids: vec![A, B],
                total_bytes: OBJECT_BYTES,
                source_buffer: Bytes::from(object(0)),
                ready_grace_ms: 3_000,
                peer_report_timeout_ms: 5_000,
                tbp: Some(cluster.spec()),
                use_tbp: None,
                group_id: None,
            })
            .await;
        assert!(matches!(resend, Err(StartError::SessionEnded { .. })));
        cluster.shutdown();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn repeated_family_rounds_through_the_helper_relay_complete_exactly() {
        repeated_rounds_complete(ConfigTreeMode::Family).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn repeated_generated_rounds_through_the_helper_relay_complete_exactly() {
        repeated_rounds_complete(ConfigTreeMode::Generated).await;
    }

    /// A 1-to-1 TBP-Family send without trees runs over the shortest path S -> A -> B only:
    /// the helper H never hears of the session.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn one_to_one_family_send_without_trees_uses_only_the_shortest_path() {
        let cluster = Cluster::new(ConfigTreeMode::Family).await;
        let session = deterministic_multicast_session_id(GROUP, S, 4);
        let object = object(4);
        let (mut b, sink) = cluster.post_receiver(B, session).await.expect("receiver B");
        let spec = TbpSenderSpec {
            directed_edges: cluster.spec().directed_edges,
            family_trees: vec![],
        };
        let mut sender = cluster
            .start_sender(session, vec![B], spec, 3_000, &object)
            .await;
        assert_eq!(
            wait_outcome("sender", &mut sender).await,
            SessionOutcome::Completed
        );
        assert_eq!(
            wait_outcome("receiver B", &mut b).await,
            SessionOutcome::Completed
        );
        assert_sink(B, &sink, &object).await;
        cluster.assert_quiescent(session).await;
        assert!(
            cluster.node(A).ctx.registry().is_tombstoned(session),
            "A relayed the path"
        );
        assert!(
            !cluster.node(H).ctx.registry().is_tombstoned(session),
            "H is off the path and never joined"
        );
        cluster.shutdown();
    }
}
