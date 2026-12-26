//! TBP sender session tests: the real sender task against fake source edges, a recording
//! control sender, and a scripted population of receivers and relays (paused tokio time).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ahash::{AHashMap, AHashSet};
use bytes::Bytes;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use nextmini_messages::lossless_session::{
    self, LosslessSessionControl, LosslessSessionManifest, LosslessSessionMode, NeedBlock,
    NeedReport, TbpTreeMode,
};

use super::session::{MANIFEST_RETRY_INTERVAL, SESSION_END_COPIES, TbpSenderFault, WATCHDOG_FLOOR};
use super::*;
use crate::node::NodeId;
use crate::node::config::{LocalConfig, LosslessConfig, LosslessTbpParams, TbpDispatch};
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;
use crate::node::session::api::{InboundFrame, SessionId, SessionOutcome};
use crate::node::session::control::{self, FrameRoute};
use crate::node::session::fast_path::{
    BelowCapFuture, EdgeUnavailable, LosslessFastPathRegistry, TbpNodeServices, TbpSourceEdges,
};
use crate::node::session::fec::{BlockParams, Decoder, block_seed};
use crate::node::session::plan::BlockPlan;
use crate::node::session::runtime::{SenderConfig, SessionConfig, TbpSenderSpec, TransportRoute};
use crate::node::session::sender::run_session;
use crate::node::session::tbp_test_support::{
    RecordingControl, SentControl, TestEdges, synthetic_source_symbols,
};

const SESSION: SessionId = 0x7B9_0001;
const SOURCE: NodeId = 1;
const RECEIVERS: [NodeId; 3] = [2, 3, 4];
const RELAY: NodeId = 5;
const PEERS: [NodeId; 4] = [2, 3, 4, 5];
const BLOCK_SIZE: usize = 256;
const K: u32 = 4;
const SYMBOL_SIZE: usize = BLOCK_SIZE / K as usize;
/// Eight blocks, the last one short (156 bytes).
const TOTAL_BYTES: u64 = 8 * BLOCK_SIZE as u64 - 100;
const TOTAL_BLOCKS: u64 = 8;

/// Tree 0: `1 -> 2 -> 3`, `1 -> 5 -> 4` (two first-hop children, relay 5 on the tree).
/// Tree 1: `1 -> 3 -> {2, 4}`.
fn spec() -> TbpSenderSpec {
    TbpSenderSpec {
        directed_edges: vec![
            (1, 2),
            (1, 3),
            (1, 5),
            (2, 3),
            (2, 4),
            (3, 2),
            (3, 4),
            (5, 4),
        ],
        family_trees: vec![
            (0, vec![(1, 2), (2, 3), (1, 5), (5, 4)]),
            (1, vec![(1, 3), (3, 2), (3, 4)]),
        ],
    }
}

fn first_hop(tree: u16) -> Vec<NodeId> {
    match tree {
        0 => vec![2, 5],
        1 => vec![3],
        _ => unreachable!(),
    }
}

fn route() -> TransportRoute {
    TransportRoute {
        src_ip: Ipv4Addr::new(10, 0, 0, 1),
        dst_ip: Ipv4Addr::new(239, 1, 1, 1),
        src_port: 45_000,
        dst_port: 45_001,
    }
}

fn lossless_config(params: LosslessTbpParams) -> LosslessConfig {
    let mut config = LosslessConfig {
        fec_enabled: true,
        fec_default_symbols_per_block: K,
        ..LosslessConfig::default()
    };
    config.tbp.enabled = true;
    config.tbp.params = params;
    config
}

fn quiet_end_game() -> LosslessTbpParams {
    LosslessTbpParams {
        end_game: false,
        ..LosslessTbpParams::default()
    }
}

// ----- fake source edges -----

#[derive(Default)]
struct EdgeState {
    queues: AHashMap<NodeId, VecDeque<Bytes>>,
    log: Vec<(Instant, NodeId, Bytes)>,
    /// Longest queue any edge reached.
    peak: usize,
}

struct EdgeShared {
    live: Vec<NodeId>,
    /// Edge identity per destination: absent = 1, `None` = closed.
    epochs: Mutex<AHashMap<NodeId, Option<u64>>>,
    cap: AtomicU64,
    state: Mutex<EdgeState>,
    drained: Notify,
}

/// Source-edge double: per-destination FIFOs that the scripted network drains, a push log,
/// and an optional FIFO cap with `below_cap` wakeups.
#[derive(Clone)]
struct FakeSourceEdges(Arc<EdgeShared>);

impl FakeSourceEdges {
    fn new(live: &[NodeId]) -> Self {
        Self(Arc::new(EdgeShared {
            live: live.to_vec(),
            epochs: Mutex::new(AHashMap::new()),
            cap: AtomicU64::new(u64::MAX),
            state: Mutex::new(EdgeState::default()),
            drained: Notify::new(),
        }))
    }

    fn queue_len(&self, dst: NodeId) -> usize {
        self.0
            .state
            .lock()
            .unwrap()
            .queues
            .get(&dst)
            .map_or(0, VecDeque::len)
    }

    fn drain(&self, dst: NodeId) -> Vec<Bytes> {
        let frames: Vec<Bytes> = self
            .0
            .state
            .lock()
            .unwrap()
            .queues
            .get_mut(&dst)
            .map(|queue| queue.drain(..).collect())
            .unwrap_or_default();
        self.0.drained.notify_waiters();
        frames
    }

    fn log(&self) -> Vec<(Instant, NodeId, Bytes)> {
        self.0.state.lock().unwrap().log.clone()
    }

    /// A reconnect: the edge to `dst` keeps working under a new identity.
    fn replace_edge(&self, dst: NodeId) {
        let mut epochs = self.0.epochs.lock().unwrap();
        let next = epochs.get(&dst).copied().flatten().unwrap_or(1) + 1;
        epochs.insert(dst, Some(next));
    }

    fn close_edge(&self, dst: NodeId) {
        self.0.epochs.lock().unwrap().insert(dst, None);
    }

    fn has_data_edge(&self, dst: NodeId) -> bool {
        self.edge_epoch(dst).is_some()
    }
}

impl TbpSourceEdges for FakeSourceEdges {
    fn edge_epoch(&self, dst: NodeId) -> Option<u64> {
        if !self.0.live.contains(&dst) {
            return None;
        }
        self.0
            .epochs
            .lock()
            .unwrap()
            .get(&dst)
            .copied()
            .unwrap_or(Some(1))
    }

    fn push_tbp_symbol(
        &self,
        dst: NodeId,
        session_id: SessionId,
        frame: Bytes,
    ) -> Result<bool, EdgeUnavailable> {
        assert_eq!(session_id, SESSION);
        if !self.has_data_edge(dst) {
            return Err(EdgeUnavailable);
        }
        let mut state = self.0.state.lock().unwrap();
        state.log.push((Instant::now(), dst, frame.clone()));
        let queue = state.queues.entry(dst).or_default();
        queue.push_back(frame);
        let len = queue.len();
        state.peak = state.peak.max(len);
        Ok(len as u64 >= self.0.cap.load(Ordering::Relaxed))
    }

    fn push_barrier(&self, _dst: NodeId, _frame: Bytes) -> Result<(), EdgeUnavailable> {
        panic!("TBP-Family never sends descriptors");
    }

    fn queue_symbols(&self, dst: NodeId, frame_bytes: usize) -> Option<u32> {
        assert_eq!(
            frame_bytes,
            4 + lossless_session::block_symbol_packet_len(
                SYMBOL_SIZE,
                crate::node::packet::LOSSLESS_TRANSPORT_OVERHEAD
            )
            .unwrap()
        );
        self.has_data_edge(dst).then(|| self.queue_len(dst) as u32)
    }

    fn below_cap_notified(&self, dst: NodeId) -> Option<BelowCapFuture> {
        if !self.has_data_edge(dst) {
            return None;
        }
        let edges = self.clone();
        Some(Box::pin(async move {
            loop {
                let drained = edges.0.drained.notified();
                tokio::pin!(drained);
                drained.as_mut().enable();
                if (edges.queue_len(dst) as u64) < edges.0.cap.load(Ordering::Relaxed) {
                    return;
                }
                drained.await;
            }
        }))
    }

    fn below_level_notified(&self, dst: NodeId, level: u64) -> Option<BelowCapFuture> {
        if !self.has_data_edge(dst) {
            return None;
        }
        let edges = self.clone();
        Some(Box::pin(async move {
            loop {
                let drained = edges.0.drained.notified();
                tokio::pin!(drained);
                drained.as_mut().enable();
                let level = level.min(edges.0.cap.load(Ordering::Relaxed));
                if (edges.queue_len(dst) as u64) < level {
                    return;
                }
                drained.await;
            }
        }))
    }
}

// ----- frame parsing -----

#[derive(Clone, Debug, PartialEq, Eq)]
struct ParsedSymbol {
    tree_id: u16,
    block: u64,
    esi: u32,
    payload: Vec<u8>,
}

/// Check one framed symbol exactly like a data-socket reader would and return its fields.
fn parse_frame(frame: &Bytes) -> ParsedSymbol {
    let len = u32::from_be_bytes(frame[..4].try_into().unwrap()) as usize;
    assert_eq!(len, frame.len() - 4, "length prefix covers the packet");
    let packet = Packet::from_vec(frame[4..].to_vec());
    assert_eq!(packet.lossless_session_id(), Some(SESSION));
    assert_eq!(&packet.bytes()[12..16], &route().src_ip.octets());
    assert_eq!(&packet.bytes()[16..20], &route().dst_ip.octets());
    let payload = packet
        .tcp_payload()
        .expect("symbol packet carries a payload");
    let (header, symbol, data) =
        lossless_session::decode_block_symbol(payload).expect("BlockSymbol frame decodes");
    assert_eq!(header.version, lossless_session::LOSSLESS_SESSION_VERSION);
    assert_eq!(header.session_id, SESSION);
    assert_eq!(packet.lossless_fec_tree_id(), Some(symbol.tree_id));
    assert_eq!(symbol.generation, 0, "Family trees are generation 0");
    assert_eq!(data.len(), SYMBOL_SIZE);
    assert!(symbol.block_id < TOTAL_BLOCKS);
    ParsedSymbol {
        tree_id: symbol.tree_id,
        block: symbol.block_id,
        esi: symbol.symbol_id,
        payload: data.to_vec(),
    }
}

// ----- scripted network -----

#[derive(Default, Clone)]
struct Behavior {
    /// Nodes that never answer the manifest.
    silent: BTreeSet<NodeId>,
    /// Nodes that stop reporting after this many reports.
    mute_after_reports: BTreeMap<NodeId, u64>,
    /// Source edges that are never drained (their trees stop delivering).
    stalled: BTreeSet<NodeId>,
    /// `(receiver, block, esi)` counted on arrival but not stored (forces a `Need`).
    lost: BTreeSet<(NodeId, u64, u32)>,
    /// Duplicate every `Ready` and report, and send stray manifests to the source.
    duplicate: bool,
    /// Receivers also send a legacy `Ready` (from older receivers; the source still accepts
    /// it). Current receivers acknowledge with their first `TbpReport { receiver: true }`.
    legacy_ready: bool,
    /// Receivers report `object_complete` only this long after the start (decoding lags behind
    /// delivery, so `AllDelivered` opens a round first).
    report_complete_after: Option<Duration>,
    /// Receivers never answer `SourceDone`.
    silent_needs: bool,
    /// Nodes whose reports claim the opposite role (`receiver` flipped).
    flip_role: BTreeSet<NodeId>,
    /// Overlay data edges `(tail, head)` that come up only this long after the start
    /// (`Duration::MAX`: never); every other out-edge of `spec()` is live and reported.
    late_edges: BTreeMap<(NodeId, NodeId), Duration>,
}

struct FakeNode {
    node: NodeId,
    receiver: bool,
    installed: bool,
    seq: u64,
    counts: BTreeMap<u16, u64>,
    blocks: Vec<BTreeMap<u32, Vec<u8>>>,
    complete: Vec<bool>,
    /// `(round, per_tree_sent)` of a `SourceDone` whose barrier is pending.
    pending_round: Option<(u32, Vec<(u16, u64)>)>,
    answered_round: Option<u32>,
    last_progress: Instant,
    ended: u32,
    aborted: Option<u32>,
}

impl FakeNode {
    fn all_complete(&self) -> bool {
        self.complete.iter().all(|done| *done)
    }

    fn need_report(&self) -> NeedReport {
        if self.all_complete() {
            return NeedReport::Complete;
        }
        NeedReport::Fec {
            blocks: (0..TOTAL_BLOCKS)
                .filter(|&b| !self.complete[b as usize])
                .map(|b| NeedBlock {
                    block_id: b,
                    deficit_symbols: (K as usize)
                        .saturating_sub(self.blocks[b as usize].len())
                        .max(1) as u16,
                })
                .collect(),
        }
    }
}

/// `(observed at, destination, round, per_tree_sent)` of one `SourceDone`.
type SeenSourceDone = (Instant, NodeId, u32, Vec<(u16, u64)>);

struct FakeNet {
    ctrl_tx: mpsc::Sender<InboundFrame>,
    sent_rx: mpsc::UnboundedReceiver<SentControl>,
    edges: FakeSourceEdges,
    nodes: BTreeMap<NodeId, FakeNode>,
    behavior: Behavior,
    expected: Vec<Vec<Vec<u8>>>,
    epoch: Instant,
    /// Every control frame the source sent, with its time.
    sent: Vec<(Instant, SentControl)>,
}

impl FakeNet {
    async fn to_source(&self, from: NodeId, control: LosslessSessionControl) {
        // a frame racing the end of the session is dropped, like the runtime drops frames of a
        // finished session (the outcome is checked by `Run::finish`)
        let _ = self
            .ctrl_tx
            .send(InboundFrame {
                bytes: lossless_session::encode_control(SESSION, &control).into(),
                peer_id: Some(from),
            })
            .await;
    }

    async fn report(&mut self, node: NodeId) {
        let now_ns = self.epoch.elapsed().as_nanos() as u64;
        let behavior = self.behavior.clone();
        let fake = self.nodes.get_mut(&node).unwrap();
        if fake.ended > 0 || fake.aborted.is_some() {
            return;
        }
        if behavior
            .mute_after_reports
            .get(&node)
            .is_some_and(|limit| fake.seq >= *limit)
        {
            return;
        }
        fake.seq += 1;
        // like the real reporter: the node's live overlay out-edges (empty queues)
        let elapsed = self.epoch.elapsed();
        let edges = spec()
            .directed_edges
            .into_iter()
            .filter(|&(u, v)| {
                u == node
                    && behavior
                        .late_edges
                        .get(&(u, v))
                        .is_none_or(|&up_at| elapsed >= up_at)
            })
            .map(|(_, v)| (v as u32, 0))
            .collect();
        let complete_reportable = behavior
            .report_complete_after
            .is_none_or(|after| elapsed >= after);
        let report = LosslessSessionControl::TbpReport {
            report_seq: fake.seq,
            node_mono_ns: now_ns,
            receiver: fake.receiver != behavior.flip_role.contains(&node),
            object_complete: fake.receiver && fake.all_complete() && complete_reportable,
            edges,
            trees: fake.counts.iter().map(|(&k, &c)| (k, c)).collect(),
            in_edges: vec![],
        };
        self.to_source(node, report.clone()).await;
        if behavior.duplicate {
            self.to_source(node, report).await;
        }
    }

    async fn on_source_control(&mut self, sent: SentControl) {
        let node = sent.dst_node;
        assert_eq!(sent.session_id, SESSION);
        assert!(PEERS.contains(&node), "control only to overlay peers");
        self.sent.push((Instant::now(), sent.clone()));
        if self.behavior.silent.contains(&node) {
            return;
        }
        match sent.control {
            LosslessSessionControl::Manifest { manifest } => {
                check_manifest(&manifest);
                let receiver = self.nodes[&node].receiver;
                self.nodes.get_mut(&node).unwrap().installed = true;
                if receiver && self.behavior.legacy_ready {
                    self.to_source(node, LosslessSessionControl::Ready).await;
                }
                if self.behavior.duplicate {
                    if receiver && self.behavior.legacy_ready {
                        self.to_source(node, LosslessSessionControl::Ready).await;
                    }
                    self.to_source(node, LosslessSessionControl::Manifest { manifest })
                        .await;
                }
                self.report(node).await;
            }
            LosslessSessionControl::SourceDone {
                round_id,
                per_tree_sent,
            } => {
                let fake = self.nodes.get_mut(&node).unwrap();
                assert!(fake.receiver, "SourceDone goes to receivers only");
                if self.behavior.silent_needs {
                    return;
                }
                if fake.pending_round.is_none() && fake.answered_round != Some(round_id) {
                    fake.pending_round = Some((round_id, per_tree_sent));
                } else if fake.answered_round == Some(round_id) {
                    let report = fake.need_report();
                    self.to_source(node, LosslessSessionControl::Need { round_id, report })
                        .await;
                }
            }
            LosslessSessionControl::SessionEnd { .. } => {
                self.nodes.get_mut(&node).unwrap().ended += 1;
            }
            LosslessSessionControl::Abort { reason } => {
                self.nodes.get_mut(&node).unwrap().aborted = Some(reason);
            }
            other => panic!("unexpected control from the source: {other:?}"),
        }
    }

    fn deliver(&mut self, symbol: ParsedSymbol) {
        let now = Instant::now();
        for &receiver in &RECEIVERS {
            let lost = self
                .behavior
                .lost
                .contains(&(receiver, symbol.block, symbol.esi));
            let fake = self.nodes.get_mut(&receiver).unwrap();
            *fake.counts.entry(symbol.tree_id).or_default() += 1;
            fake.last_progress = now;
            let b = symbol.block as usize;
            if lost || fake.complete[b] {
                continue;
            }
            fake.blocks[b].insert(symbol.esi, symbol.payload.clone());
            if fake.blocks[b].len() >= K as usize {
                let decoder = Decoder::from_block(BlockParams::new(
                    K as usize,
                    SYMBOL_SIZE,
                    block_seed(SESSION, symbol.block),
                ));
                let input: Vec<_> = fake.blocks[b]
                    .iter()
                    .map(|(&esi, payload)| {
                        if esi < K {
                            decoder.source_symbol(esi, payload.clone())
                        } else {
                            decoder.coded_symbol(esi, payload.clone())
                        }
                    })
                    .collect();
                let decoded = decoder.decode(&input).expect("K distinct symbols decode");
                assert_eq!(
                    decoded.source_symbols, self.expected[b],
                    "block {b} decodes to the synthetic object at receiver {receiver}"
                );
                fake.complete[b] = true;
            }
        }
    }

    /// One millisecond of the scripted network.
    async fn step(&mut self) {
        while let Ok(sent) = self.sent_rx.try_recv() {
            self.on_source_control(sent).await;
        }
        for dst in [2, 3, 5] {
            if self.behavior.stalled.contains(&dst) {
                continue;
            }
            for frame in self.edges.drain(dst) {
                let symbol = parse_frame(&frame);
                assert!(first_hop(symbol.tree_id).contains(&dst));
                // A tree reaches every receiver once: deliver on the first first-hop copy.
                if first_hop(symbol.tree_id)[0] == dst
                    || self
                        .behavior
                        .stalled
                        .contains(&first_hop(symbol.tree_id)[0])
                {
                    self.deliver(symbol);
                }
            }
        }
        let now = Instant::now();
        let mut answers = Vec::new();
        for fake in self.nodes.values_mut() {
            let Some((round, per_tree_sent)) = &fake.pending_round else {
                continue;
            };
            let satisfied = fake.all_complete()
                || per_tree_sent
                    .iter()
                    .all(|(k, s)| fake.counts.get(k).copied().unwrap_or(0) >= *s);
            if satisfied || now.saturating_duration_since(fake.last_progress) >= WATCHDOG_FLOOR {
                answers.push((fake.node, *round, fake.need_report()));
                fake.answered_round = Some(*round);
                fake.pending_round = None;
            }
        }
        for (node, round_id, report) in answers {
            self.to_source(node, LosslessSessionControl::Need { round_id, report })
                .await;
        }
        let installed: Vec<NodeId> = self
            .nodes
            .values()
            .filter(|fake| fake.installed)
            .map(|fake| fake.node)
            .collect();
        for node in installed {
            self.report(node).await;
        }
    }

    fn sent_of(&self, pick: impl Fn(&LosslessSessionControl) -> bool) -> Vec<(Instant, NodeId)> {
        self.sent
            .iter()
            .filter(|(_, sent)| pick(&sent.control))
            .map(|(at, sent)| (*at, sent.dst_node))
            .collect()
    }

    fn source_dones(&self) -> Vec<SeenSourceDone> {
        self.sent
            .iter()
            .filter_map(|(at, sent)| match &sent.control {
                LosslessSessionControl::SourceDone {
                    round_id,
                    per_tree_sent,
                } => Some((*at, sent.dst_node, *round_id, per_tree_sent.clone())),
                _ => None,
            })
            .collect()
    }

    /// Distinct assignments `(tree, block, esi)` and how often each was pushed per edge.
    fn assignments(&self) -> BTreeMap<(u16, u64, u32), BTreeMap<NodeId, usize>> {
        let mut out: BTreeMap<(u16, u64, u32), BTreeMap<NodeId, usize>> = BTreeMap::new();
        for (_, dst, frame) in self.edges.log() {
            let symbol = parse_frame(&frame);
            *out.entry((symbol.tree_id, symbol.block, symbol.esi))
                .or_default()
                .entry(dst)
                .or_default() += 1;
        }
        out
    }
}

fn check_manifest(manifest: &LosslessSessionManifest) {
    manifest.validate().expect("TBP manifest validates");
    let LosslessSessionMode::Fec(fec) = &manifest.mode else {
        panic!("TBP manifest is FEC");
    };
    assert_eq!(fec.tree_ids, vec![0, 1]);
    assert_eq!(fec.symbols_per_block, K);
    let ext = manifest.tbp.as_ref().expect("TBP extension");
    assert_eq!(ext.tree_mode, TbpTreeMode::Family);
    assert_eq!(ext.overlay_node_ids, vec![1, 2, 3, 4, 5]);
    assert_eq!(ext.receiver_ids, vec![2, 3, 4]);
    assert_eq!(ext.directed_edges.len(), 8);
    assert_eq!(ext.family_trees.len(), 2);
    assert_eq!(ext.family_trees[1].edges, vec![(1, 3), (3, 2), (3, 4)]);
}

struct Run {
    net: FakeNet,
    stats: Arc<TbpSenderStats>,
    task: JoinHandle<SessionOutcome>,
}

fn start(params: LosslessTbpParams, behavior: Behavior, peer_report_timeout_ms: u64) -> Run {
    start_with(
        params,
        behavior,
        peer_report_timeout_ms,
        peer_report_timeout_ms,
    )
}

fn start_with(
    params: LosslessTbpParams,
    behavior: Behavior,
    peer_report_timeout_ms: u64,
    peer_stall_timeout_ms: u64,
) -> Run {
    let (control, sent_rx) = RecordingControl::new();
    let edges = FakeSourceEdges::new(&[2, 3, 5]);
    let services = TbpNodeServices {
        local_node_id: SOURCE,
        registry: Arc::new(LosslessFastPathRegistry::new()),
        control,
        edges: TestEdges::new(&[2, 3, 5]),
        source_edges: Arc::new(edges.clone()),
    };
    let mut config = lossless_config(params);
    config.tbp.peer_stall_timeout_ms = peer_stall_timeout_ms;
    let plan = BlockPlan::new(TOTAL_BYTES, BLOCK_SIZE).unwrap();
    let (manifest, setup) = prepare_sender(
        &config,
        services,
        Some(&spec()),
        &RECEIVERS,
        BLOCK_SIZE as u32,
        plan,
        TOTAL_BYTES,
    )
    .expect("TBP preflight accepts the test session");
    let stats = Arc::clone(&setup.stats);
    let cfg = SenderConfig {
        session: SessionConfig {
            session_id: SESSION,
            block_size: BLOCK_SIZE,
        },
        route: route(),
        pacing: None,
        receiver_ids: RECEIVERS.to_vec(),
        source_buffer: Bytes::new(),
        manifest,
        ready_grace_ms: 1000,
        peer_report_timeout_ms,
        topology_ready: None,
        cloudcast: None,
    };
    let processors = ProcessorHandle::new(LocalConfig {
        node_id: SOURCE,
        n_nodes: 6,
        num_packet_processors: 1,
        channel_capacity: 8,
        user_space_base_addr: Ipv4Addr::new(10, 0, 0, 0),
        local_netmask: Ipv4Addr::new(255, 255, 255, 0),
        ..Default::default()
    });
    let (ctrl_tx, ctrl_rx) = mpsc::channel(4096);
    let task = tokio::spawn(run_session(
        cfg,
        Some(setup),
        ctrl_rx,
        processors,
        tokio_util::sync::CancellationToken::new(),
    ));

    let expected_symbols = synthetic_source_symbols(TOTAL_BYTES, BLOCK_SIZE, K as usize);
    let mut expected = vec![Vec::new(); TOTAL_BLOCKS as usize];
    for (block, _, payload) in expected_symbols {
        expected[block as usize].push(payload);
    }
    let now = Instant::now();
    let nodes = PEERS
        .iter()
        .map(|&node| {
            (
                node,
                FakeNode {
                    node,
                    receiver: node != RELAY,
                    installed: false,
                    seq: 0,
                    counts: BTreeMap::new(),
                    blocks: vec![BTreeMap::new(); TOTAL_BLOCKS as usize],
                    complete: vec![false; TOTAL_BLOCKS as usize],
                    pending_round: None,
                    answered_round: None,
                    last_progress: now,
                    ended: 0,
                    aborted: None,
                },
            )
        })
        .collect();
    Run {
        net: FakeNet {
            ctrl_tx,
            sent_rx,
            edges,
            nodes,
            behavior,
            expected,
            epoch: now,
            sent: Vec::new(),
        },
        stats,
        task,
    }
}

impl Run {
    /// Step the network every millisecond until the sender finishes (or `limit` passes).
    async fn finish(mut self, limit: Duration) -> (FakeNet, Arc<TbpSenderStats>, SessionOutcome) {
        let deadline = Instant::now() + limit;
        loop {
            self.net.step().await;
            if self.task.is_finished() {
                let outcome = self.task.await.expect("sender task does not panic");
                self.net.step().await;
                return (self.net, self.stats, outcome);
            }
            assert!(Instant::now() < deadline, "sender did not finish in time");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    async fn run_for(&mut self, duration: Duration) {
        let until = Instant::now() + duration;
        while Instant::now() < until {
            self.net.step().await;
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

fn assert_completed_cleanly(net: &FakeNet) {
    for &receiver in &RECEIVERS {
        assert!(
            net.nodes[&receiver].all_complete(),
            "receiver {receiver} decoded every block"
        );
    }
    for &peer in &PEERS {
        assert_eq!(
            net.nodes[&peer].ended, SESSION_END_COPIES,
            "SessionEnd copies at node {peer}"
        );
        assert_eq!(net.nodes[&peer].aborted, None);
    }
}

/// Every source symbol was assigned to exactly one tree and pushed once to every first-hop
/// child of that tree; repairs carry fresh ESIs `>= K`. Returns (per-tree counts, repairs).
fn check_assignments(net: &FakeNet) -> (BTreeMap<u16, u64>, Vec<(u64, u32)>) {
    let assignments = net.assignments();
    let mut per_tree: BTreeMap<u16, u64> = BTreeMap::new();
    let mut by_symbol: BTreeMap<(u64, u32), Vec<u16>> = BTreeMap::new();
    for ((tree, block, esi), pushes) in &assignments {
        let expected: BTreeMap<NodeId, usize> =
            first_hop(*tree).into_iter().map(|dst| (dst, 1)).collect();
        assert_eq!(pushes, &expected, "tree {tree} block {block} esi {esi}");
        *per_tree.entry(*tree).or_default() += 1;
        by_symbol.entry((*block, *esi)).or_default().push(*tree);
    }
    for block in 0..TOTAL_BLOCKS {
        for esi in 0..K {
            assert_eq!(
                by_symbol.get(&(block, esi)).map(Vec::len),
                Some(1),
                "source symbol ({block}, {esi}) assigned exactly once"
            );
        }
    }
    let repairs: Vec<(u64, u32)> = by_symbol
        .iter()
        .filter(|((_, esi), _)| *esi >= K)
        .map(|((block, esi), trees)| {
            assert_eq!(trees.len(), 1, "repair ({block}, {esi}) is fresh");
            (*block, *esi)
        })
        .collect();
    (per_tree, repairs)
}

// ----- tests -----

#[tokio::test(start_paused = true)]
async fn startup_quorum_aborts_when_a_receiver_never_answers() {
    let behavior = Behavior {
        silent: [4].into(),
        ..Behavior::default()
    };
    let run = start(LosslessTbpParams::default(), behavior, 60_000);
    let started = Instant::now();
    let (net, stats, outcome) = run.finish(Duration::from_secs(5)).await;

    assert_eq!(outcome, SessionOutcome::Aborted);
    assert!(net.edges.log().is_empty(), "no symbol before the quorum");
    assert!(net.source_dones().is_empty());
    let manifests_to_4 = net.sent_of(|c| matches!(c, LosslessSessionControl::Manifest { .. }));
    let manifests_to_4: Vec<_> = manifests_to_4.iter().filter(|(_, n)| *n == 4).collect();
    // Retransmitted every 250 ms during the 1 s ready grace (t = 0, 250, 500, 750, 1000).
    assert_eq!(manifests_to_4.len(), 5);
    assert!(
        manifests_to_4
            .windows(2)
            .all(|w| w[1].0 - w[0].0 == MANIFEST_RETRY_INTERVAL)
    );
    // Acknowledged peers got the manifest once.
    assert_eq!(stats.manifests_sent.load(Ordering::Relaxed), 3 + 5);
    let aborts = net.sent_of(|c| {
        matches!(c, LosslessSessionControl::Abort { reason }
            if *reason == TbpSenderFault::StartupQuorumTimeout { missing: vec![] }.code())
    });
    let mut abort_peers: Vec<NodeId> = aborts.iter().map(|(_, n)| *n).collect();
    abort_peers.sort_unstable();
    assert_eq!(abort_peers, PEERS.to_vec());
    let elapsed = aborts[0].0 - started;
    assert!(
        elapsed >= Duration::from_millis(1000) && elapsed < Duration::from_millis(1100),
        "aborted at the ready grace ({elapsed:?})"
    );
}

/// The TBP-Family startup quorum checks every family tree edge in-band. While relay 5's
/// tree edge `5 -> 4` is not up (its reports do not list it), no symbol is pushed and the
/// manifest keeps going to the edge's tail; the session starts as soon as the edge comes up.
/// A tree edge that never comes up times the quorum out before any symbol.
#[tokio::test(start_paused = true)]
async fn family_quorum_waits_for_a_late_tree_edge() {
    let late_at = Duration::from_millis(400);
    let behavior = Behavior {
        late_edges: [((RELAY, 4), late_at)].into(),
        ..Behavior::default()
    };
    let mut run = start(quiet_end_game(), behavior, 60_000);
    let started = Instant::now();
    run.run_for(Duration::from_millis(300)).await;
    assert!(
        run.net.edges.log().is_empty(),
        "no symbol while the relay's tree edge is down"
    );
    let manifests_to = |net: &FakeNet, node: NodeId| {
        net.sent_of(|control| matches!(control, LosslessSessionControl::Manifest { .. }))
            .iter()
            .filter(|(_, dst)| *dst == node)
            .count()
    };
    assert!(
        manifests_to(&run.net, RELAY) > 1,
        "the edge's tail is asked again"
    );
    assert_eq!(manifests_to(&run.net, 2), 1, "acknowledged peers are not");

    let (net, stats, outcome) = run.finish(Duration::from_secs(10)).await;
    assert_eq!(outcome, SessionOutcome::Completed);
    let first_symbol_at = net.edges.log().first().expect("symbols were sent").0;
    assert!(
        first_symbol_at >= started + late_at,
        "no symbol before the edge is up"
    );
    assert_completed_cleanly(&net);
    check_assignments(&net);
    assert!(stats.manifests_sent.load(Ordering::Relaxed) > PEERS.len() as u64);

    let never = Behavior {
        late_edges: [((3, 2), Duration::MAX)].into(),
        ..Behavior::default()
    };
    let run = start(quiet_end_game(), never, 60_000);
    let (net, stats, outcome) = run.finish(Duration::from_secs(10)).await;
    assert_eq!(outcome, SessionOutcome::Aborted);
    assert!(
        net.edges.log().is_empty(),
        "no symbol without every tree edge"
    );
    assert_eq!(stats.symbols_assigned.load(Ordering::Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn family_run_completes_with_exact_per_tree_sent_and_every_symbol_once() {
    let run = start(LosslessTbpParams::default(), Behavior::default(), 60_000);
    let (net, stats, outcome) = run.finish(Duration::from_secs(30)).await;

    assert_eq!(outcome, SessionOutcome::Completed);
    assert_completed_cleanly(&net);
    let (per_tree, repairs) = check_assignments(&net);
    let assigned: u64 = per_tree.values().sum();
    assert_eq!(assigned, TOTAL_BLOCKS * u64::from(K) + repairs.len() as u64);
    assert!(per_tree.values().all(|&s| s > 0), "both trees carried data");

    // Loss-free, the receivers' cumulative `object_complete` reports end the session: no
    // SourceDone round at all (one RTT saved, no Need traffic)
    assert!(net.source_dones().is_empty(), "{:?}", net.source_dones());
    assert_eq!(stats.rounds.load(Ordering::Relaxed), 0);
    assert_eq!(stats.source_done_sent.load(Ordering::Relaxed), 0);
    assert_eq!(
        stats.symbols_assigned.load(Ordering::Relaxed),
        assigned,
        "every assignment produced one frame"
    );
    assert_eq!(
        stats.frames_pushed.load(Ordering::Relaxed),
        per_tree[&0] * 2 + per_tree[&1],
        "tree 0 has two first-hop children"
    );
    assert_eq!(
        stats.repair_symbols.load(Ordering::Relaxed),
        repairs.len() as u64
    );
    assert_eq!(stats.reports_ignored.load(Ordering::Relaxed), 0);
    assert_eq!(stats.manifests_sent.load(Ordering::Relaxed), 4);
}

#[tokio::test(start_paused = true)]
async fn duplicate_ready_reports_and_manifests_are_harmless() {
    // legacy receivers' Ready is still accepted (wire tolerance), duplicates included
    let behavior = Behavior {
        duplicate: true,
        legacy_ready: true,
        ..Behavior::default()
    };
    let run = start(quiet_end_game(), behavior, 60_000);
    let (net, stats, outcome) = run.finish(Duration::from_secs(30)).await;

    assert_eq!(outcome, SessionOutcome::Completed);
    assert_completed_cleanly(&net);
    let (per_tree, repairs) = check_assignments(&net);
    assert!(repairs.is_empty());
    assert_eq!(per_tree.values().sum::<u64>(), TOTAL_BLOCKS * u64::from(K));
    let received = stats.reports_received.load(Ordering::Relaxed);
    let ignored = stats.reports_ignored.load(Ordering::Relaxed);
    assert!(
        ignored > 0 && ignored * 2 == received,
        "every duplicate report is ignored"
    );
    assert_eq!(stats.manifests_sent.load(Ordering::Relaxed), 4);
    assert_eq!(stats.rounds.load(Ordering::Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn need_deficits_trigger_exact_fresh_repairs_and_a_new_round() {
    let behavior = Behavior {
        lost: [(4, 2, 0), (4, 2, 1)].into(),
        ..Behavior::default()
    };
    let run = start(quiet_end_game(), behavior, 60_000);
    let (net, stats, outcome) = run.finish(Duration::from_secs(30)).await;

    assert_eq!(outcome, SessionOutcome::Completed);
    assert_completed_cleanly(&net);
    let (per_tree, repairs) = check_assignments(&net);
    assert_eq!(
        repairs,
        vec![(2, K), (2, K + 1)],
        "two fresh repairs of block 2"
    );
    // Round 0 carries the source symbols; its Need deficits produce the repairs, and the
    // repaired receiver's `object_complete` report ends the session (no round 1).
    let dones = net.source_dones();
    let rounds: BTreeSet<u32> = dones.iter().map(|d| d.2).collect();
    assert_eq!(rounds, [0].into());
    let source_total = TOTAL_BLOCKS * u64::from(K);
    for (_, _, _, per_tree_sent) in &dones {
        let total: u64 = per_tree_sent.iter().map(|(_, s)| s).sum();
        assert_eq!(total, source_total);
    }
    assert_eq!(per_tree.values().sum::<u64>(), source_total + 2);
    assert_eq!(stats.rounds.load(Ordering::Relaxed), 1);
    // The repairs went out after round 0 was answered.
    let round0_at = dones.iter().find(|d| d.2 == 0).unwrap().0;
    for (at, _, frame) in net.edges.log() {
        if parse_frame(&frame).esi >= K {
            assert!(at >= round0_at);
        }
    }
}

/// `object_complete` reports end the session even while a `SourceDone` round is
/// open: decoding lags delivery, so `AllDelivered` opens round 0 first, and receivers that never
/// answer it do not hold the session until the round timeout.
#[tokio::test(start_paused = true)]
async fn object_complete_reports_end_an_open_round_without_needs() {
    let behavior = Behavior {
        report_complete_after: Some(Duration::from_millis(500)),
        silent_needs: true,
        ..Behavior::default()
    };
    let run = start(quiet_end_game(), behavior, 60_000);
    let started = Instant::now();
    let (net, stats, outcome) = run.finish(Duration::from_secs(30)).await;
    assert_eq!(outcome, SessionOutcome::Completed);
    assert_completed_cleanly(&net);
    let dones = net.source_dones();
    assert!(!dones.is_empty(), "AllDelivered opened round 0 first");
    assert!(dones.iter().all(|d| d.2 == 0));
    assert_eq!(stats.rounds.load(Ordering::Relaxed), 1);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "ended by the reports, not by the round timeout: {:?}",
        started.elapsed()
    );
}

/// A report contradicting the manifest role (relay 5 claiming to be a receiver) aborts the
/// session before any symbol (the receiver flag is the manifest acknowledgement now).
#[tokio::test(start_paused = true)]
async fn a_report_with_the_wrong_role_aborts_the_session() {
    let behavior = Behavior {
        flip_role: [RELAY].into(),
        ..Behavior::default()
    };
    let run = start(quiet_end_game(), behavior, 60_000);
    let (net, stats, outcome) = run.finish(Duration::from_secs(5)).await;
    assert_eq!(outcome, SessionOutcome::Aborted);
    assert!(net.edges.log().is_empty());
    assert_eq!(stats.symbols_assigned.load(Ordering::Relaxed), 0);
    let code = TbpSenderFault::RoleMismatch {
        node: RELAY,
        reported_receiver: true,
    }
    .code();
    for &peer in &PEERS {
        assert_eq!(net.nodes[&peer].aborted, Some(code), "node {peer}");
    }
}

#[tokio::test(start_paused = true)]
async fn stall_watchdog_closes_the_round_when_a_tree_stops_delivering() {
    let behavior = Behavior {
        stalled: [3].into(),
        ..Behavior::default()
    };
    let run = start(quiet_end_game(), behavior, 60_000);
    let (net, stats, outcome) = run.finish(Duration::from_secs(120)).await;

    assert_eq!(outcome, SessionOutcome::Completed);
    assert_completed_cleanly(&net);
    let log = net.edges.log();
    let source_total = TOTAL_BLOCKS * u64::from(K);
    // The sweep: the push of the last source symbol.
    let mut source_seen = 0;
    let mut sweep_at = None;
    for (at, dst, frame) in &log {
        let symbol = parse_frame(frame);
        if symbol.esi < K && first_hop(symbol.tree_id)[0] == *dst {
            source_seen += 1;
            if source_seen == source_total {
                sweep_at = Some(*at);
            }
        }
    }
    let sweep_at = sweep_at.expect("every source symbol was assigned");
    let dones = net.source_dones();
    let (first_at, _, round, per_tree_sent) = dones.first().unwrap().clone();
    assert_eq!(round, 0);
    let waited = first_at - sweep_at;
    assert!(
        waited >= WATCHDOG_FLOOR && waited < WATCHDOG_FLOOR + Duration::from_millis(500),
        "SourceDone(0) came from the stall watchdog ({waited:?} after the sweep)"
    );
    let stalled_sent = per_tree_sent
        .iter()
        .find(|(k, _)| *k == 1)
        .map_or(0, |(_, s)| *s);
    assert!(
        stalled_sent > 0,
        "the stalled tree carried symbols before the sweep"
    );
    // The stalled tree's symbols never arrived, so repairs had to cover them.
    let (_, repairs) = check_assignments(&net);
    assert!(repairs.len() as u64 >= stalled_sent);
    assert!(stats.rounds.load(Ordering::Relaxed) >= 2);
}

#[tokio::test(start_paused = true)]
async fn a_silent_peer_aborts_the_session() {
    let behavior = Behavior {
        mute_after_reports: [(RELAY, 1)].into(),
        // Keep the transfer from finishing before the timeout.
        stalled: [3].into(),
        ..Behavior::default()
    };
    let run = start(quiet_end_game(), behavior, 500);
    let (net, _stats, outcome) = run.finish(Duration::from_secs(10)).await;

    assert_eq!(outcome, SessionOutcome::Aborted);
    let code = TbpSenderFault::PeerSilent { node: RELAY }.code();
    for &peer in &PEERS {
        assert_eq!(net.nodes[&peer].aborted, Some(code), "Abort at node {peer}");
        assert_eq!(net.nodes[&peer].ended, 0);
    }
    let abort_at = net
        .sent_of(|c| matches!(c, LosslessSessionControl::Abort { .. }))
        .first()
        .unwrap()
        .0;
    let silent_for = abort_at - net.epoch;
    assert!(
        silent_for >= Duration::from_millis(500) && silent_for < Duration::from_millis(600),
        "aborted about 500 ms after the relay went quiet ({silent_for:?})"
    );
}

/// NIT5: peer silence uses `peer_stall_timeout_ms` (default 5 s), not the 60 s round timeout.
#[tokio::test(start_paused = true)]
async fn peer_silence_uses_the_peer_stall_timeout() {
    let behavior = Behavior {
        mute_after_reports: [(RELAY, 1)].into(),
        // no tree delivers, so the transfer outlives the 5 s silence
        stalled: [2, 3, 5].into(),
        ..Behavior::default()
    };
    let run = start_with(
        quiet_end_game(),
        behavior,
        60_000,
        crate::node::config::DEFAULT_TBP_PEER_STALL_TIMEOUT_MS,
    );
    let (net, _stats, outcome) = run.finish(Duration::from_secs(20)).await;
    assert_eq!(outcome, SessionOutcome::Aborted);
    let code = TbpSenderFault::PeerSilent { node: RELAY }.code();
    assert!(
        PEERS
            .iter()
            .all(|peer| net.nodes[peer].aborted == Some(code))
    );
    let abort_at = net
        .sent_of(|c| matches!(c, LosslessSessionControl::Abort { .. }))
        .first()
        .unwrap()
        .0;
    let silent_for = abort_at - net.epoch;
    assert!(
        silent_for >= Duration::from_secs(5) && silent_for < Duration::from_millis(5_100),
        "aborted about 5 s after the relay went quiet ({silent_for:?})"
    );
}

/// S2: a first-hop edge replaced (reconnect) or closed after the quorum aborts the session.
#[tokio::test(start_paused = true)]
async fn a_replaced_or_closed_first_hop_edge_aborts_the_session() {
    for close in [false, true] {
        let behavior = Behavior {
            // keeps the transfer from finishing before the edge changes
            stalled: [3].into(),
            ..Behavior::default()
        };
        let mut run = start(quiet_end_game(), behavior, 60_000);
        run.run_for(Duration::from_millis(30)).await;
        assert!(!run.task.is_finished(), "still transferring");
        assert!(run.stats.frames_pushed.load(Ordering::Relaxed) > 0);
        if close {
            run.net.edges.close_edge(5);
        } else {
            run.net.edges.replace_edge(2);
        }
        let (net, _stats, outcome) = run.finish(Duration::from_secs(5)).await;
        assert_eq!(outcome, SessionOutcome::Aborted, "close = {close}");
        let dst = if close { 5 } else { 2 };
        let code = TbpSenderFault::EdgeReset { dst }.code();
        for &peer in &PEERS {
            assert_eq!(net.nodes[&peer].aborted, Some(code), "Abort at node {peer}");
            assert_eq!(net.nodes[&peer].ended, 0);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn closed_windows_put_the_loop_to_sleep() {
    let behavior = Behavior {
        mute_after_reports: PEERS.iter().map(|&n| (n, 1)).collect(),
        stalled: [2, 3, 5].into(),
        ..Behavior::default()
    };
    let mut run = start(LosslessTbpParams::default(), behavior, 60_000);
    run.run_for(Duration::from_millis(100)).await;
    let assigned = run.stats.symbols_assigned.load(Ordering::Relaxed);
    // Every tree got its initial window and then nothing more (nothing is delivered).
    assert_eq!(assigned, 2 * LosslessTbpParams::default().w_init as u64);
    let before = run.stats.loop_iterations.load(Ordering::Relaxed);
    run.run_for(Duration::from_secs(1)).await;
    let iterations = run.stats.loop_iterations.load(Ordering::Relaxed) - before;
    assert!(
        (150..=210).contains(&iterations),
        "one wakeup per 5 ms safety tick, not a busy loop ({iterations})"
    );
    assert_eq!(run.stats.symbols_assigned.load(Ordering::Relaxed), assigned);
    assert!(!run.task.is_finished());
    run.task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_capped_edge_blocks_its_tree_until_below_cap() {
    let run = start(LosslessTbpParams::default(), Behavior::default(), 60_000);
    run.net.edges.0.cap.store(1, Ordering::Relaxed);
    let (net, stats, outcome) = run.finish(Duration::from_secs(30)).await;

    assert_eq!(outcome, SessionOutcome::Completed);
    assert_completed_cleanly(&net);
    assert!(stats.cap_hits.load(Ordering::Relaxed) > 0);
    assert!(stats.below_cap_wakeups.load(Ordering::Relaxed) > 0);
    check_assignments(&net);
}

#[tokio::test(start_paused = true)]
async fn late_binding_holds_first_hop_queues_at_the_source_cap() {
    let params = LosslessTbpParams {
        price_path: true,
        source_cap_symbols: 2,
        virtual_queues: true,
        eps_s: 0.25,
        path_admission: true,
        ..LosslessTbpParams::default()
    };
    let run = start(params, Behavior::default(), 60_000);
    let (net, stats, outcome) = run.finish(Duration::from_secs(30)).await;

    assert_eq!(outcome, SessionOutcome::Completed);
    assert_completed_cleanly(&net);
    // The low-water path was used. (Its wakeups are not asserted: when a control frame is
    // ready at the same moment, `select!` may take the frame, and on a transfer this short
    // every such tie can go that way; the loop wakes and assigns either way.)
    assert!(stats.low_water_armed.load(Ordering::Relaxed) > 0);
    assert_eq!(
        stats.cap_hits.load(Ordering::Relaxed),
        0,
        "far below the FIFO cap"
    );
    assert!(net.edges.0.state.lock().unwrap().peak <= 2);
    check_assignments(&net);
}

#[tokio::test(start_paused = true)]
async fn a_drained_first_hop_wakes_the_loop_before_the_safety_tick() {
    // Late binding (source cap 2 < w_init 4) with every source edge stalled and every peer
    // muted after its first report: no delivery and no control frame, so after the initial
    // windows the loop has nothing to wake it but the 5 ms safety tick and the low-water
    // waits. Draining the first hops by hand must wake it
    // through a low-water wait and assign again at once.
    let params = LosslessTbpParams {
        source_cap_symbols: 2,
        ..LosslessTbpParams::default()
    };
    let behavior = Behavior {
        stalled: [2, 3, 5].into(),
        mute_after_reports: PEERS.iter().map(|&n| (n, 1)).collect(),
        ..Behavior::default()
    };
    let mut run = start(params, behavior, 60_000);
    run.run_for(Duration::from_millis(100)).await;
    let assigned = run.stats.symbols_assigned.load(Ordering::Relaxed);
    let wakes = run.stats.low_water_wakeups.load(Ordering::Relaxed);
    let iterations = run.stats.loop_iterations.load(Ordering::Relaxed);
    assert!(assigned > 0);
    assert!(run.stats.low_water_armed.load(Ordering::Relaxed) > 0);
    // the cap holds back part of the initial windows
    assert!(run.net.edges.0.state.lock().unwrap().peak <= 2);
    for dst in [2, 3, 5] {
        run.net.edges.drain(dst);
    }
    // one step of the scripted network and 1 ms, less than the safety tick
    run.run_for(Duration::from_micros(10)).await;
    assert_eq!(
        run.stats.low_water_wakeups.load(Ordering::Relaxed),
        wakes + 1
    );
    assert_eq!(
        run.stats.loop_iterations.load(Ordering::Relaxed),
        iterations + 1,
        "the low-water wakeup alone"
    );
    assert!(run.stats.symbols_assigned.load(Ordering::Relaxed) > assigned);
    assert!(!run.task.is_finished());
    run.task.abort();
}

// ----- preflight and framing -----

fn test_services() -> TbpNodeServices {
    let (control, _rx) = RecordingControl::new();
    let edges = TestEdges::new(&[2, 3, 5]);
    crate::node::session::tbp_test_support::test_services(SOURCE, control, edges)
}

fn preflight(
    config: &LosslessConfig,
    spec: Option<&TbpSenderSpec>,
    receivers: &[NodeId],
    total_bytes: u64,
) -> Result<LosslessSessionManifest, String> {
    let plan = BlockPlan::new(total_bytes, BLOCK_SIZE).unwrap();
    prepare_sender(
        config,
        test_services(),
        spec,
        receivers,
        BLOCK_SIZE as u32,
        plan,
        total_bytes,
    )
    .map(|(manifest, _)| manifest)
}

#[test]
fn preflight_builds_the_family_manifest_and_rejects_bad_requests() {
    let config = lossless_config(LosslessTbpParams::default());
    let manifest = preflight(&config, Some(&spec()), &RECEIVERS, TOTAL_BYTES).unwrap();
    check_manifest(&manifest);
    assert!(
        lossless_session::manifest_packet_len(&manifest)
            <= lossless_session::LOSSLESS_MAX_FRAMED_PACKET_SIZE
    );

    assert!(
        preflight(&config, None, &RECEIVERS, TOTAL_BYTES)
            .unwrap_err()
            .contains("no TBP spec")
    );
    assert!(preflight(&config, Some(&spec()), &RECEIVERS, 0).is_err());
    assert!(preflight(&config, Some(&spec()), &[1, 2], TOTAL_BYTES).is_err());
    // A tree that misses receiver 4.
    let partial = TbpSenderSpec {
        directed_edges: vec![],
        family_trees: vec![(0, vec![(1, 2), (2, 3)])],
    };
    assert!(preflight(&config, Some(&partial), &RECEIVERS, TOTAL_BYTES).is_err());
    // A manifest that does not fit one framed packet.
    let wide = TbpSenderSpec {
        directed_edges: (2..20_000).map(|v| (1, v)).collect(),
        family_trees: spec().family_trees,
    };
    assert!(
        preflight(&config, Some(&wide), &RECEIVERS, TOTAL_BYTES)
            .unwrap_err()
            .contains("ControlFrameTooLarge")
    );
}

/// A single-receiver TBP-Family send without trees runs over the shortest directed
/// path only, so `peers()` (the startup quorum) holds just the path's nodes, not every node of
/// the configured overlay; several receivers without trees are rejected.
#[test]
fn single_receiver_family_without_trees_uses_only_the_shortest_path() {
    // full mesh over 1..=6 without the direct edge 1 -> 4: the shortest path has two hops
    // and BFS ties go to the first listed edge (1 -> 2 -> 4)
    let mut directed_edges: Vec<(NodeId, NodeId)> = Vec::new();
    for u in 1..=6 {
        for v in 1..=6 {
            if u != v && (u, v) != (1, 4) {
                directed_edges.push((u, v));
            }
        }
    }
    let mesh = TbpSenderSpec {
        directed_edges,
        family_trees: vec![],
    };
    let resolved = resolve_family_spec(SOURCE, &[4], &mesh).expect("a path exists");
    assert_eq!(resolved.family_trees, vec![(0, vec![(1, 2), (2, 4)])]);
    assert_eq!(resolved.directed_edges, vec![(1, 2), (2, 4)]);
    let plan = TbpSessionPlan::new(SOURCE, &[4], &resolved).expect("plan");
    assert_eq!(plan.peers().collect::<Vec<_>>(), vec![2, 4]);
    assert_eq!(plan.overlay, vec![1, 2, 4]);

    // a direct edge is the whole path; the relay-free overlay is {source, receiver}
    let direct = TbpSenderSpec {
        directed_edges: vec![(1, 2), (2, 3), (1, 3), (3, 2)],
        family_trees: vec![],
    };
    let resolved = resolve_family_spec(SOURCE, &[3], &direct).expect("direct edge");
    assert_eq!(resolved.family_trees, vec![(0, vec![(1, 3)])]);
    let plan = TbpSessionPlan::new(SOURCE, &[3], &resolved).expect("plan");
    assert_eq!(plan.peers().collect::<Vec<_>>(), vec![3]);

    // explicit trees are used as given (the configured overlay stays enrolled)
    assert!(matches!(
        resolve_family_spec(SOURCE, &RECEIVERS, &spec()).expect("explicit trees"),
        std::borrow::Cow::Borrowed(_)
    ));

    // the whole preflight: the manifest only lists the path
    let config = lossless_config(LosslessTbpParams::default());
    let manifest = preflight(&config, Some(&mesh), &[4], TOTAL_BYTES).expect("1-to-1 family");
    let ext = manifest.tbp.expect("TBP extension");
    assert_eq!(ext.overlay_node_ids, vec![1, 2, 4]);
    assert_eq!(ext.receiver_ids, vec![4]);
    assert_eq!(ext.directed_edges, vec![(1, 2), (2, 4)]);

    let many = preflight(&config, Some(&mesh), &[2, 4], TOTAL_BYTES).unwrap_err();
    assert!(
        many.contains("needs family trees for 2 receivers"),
        "{many}"
    );
    let unreachable = TbpSenderSpec {
        directed_edges: vec![(1, 2), (3, 4)],
        family_trees: vec![],
    };
    let none = preflight(&config, Some(&unreachable), &[4], TOTAL_BYTES).unwrap_err();
    assert!(none.contains("no directed path from 1"), "{none}");
}

#[test]
fn preflight_builds_the_generated_manifest_and_rejects_bad_requests() {
    let mut config = lossless_config(LosslessTbpParams {
        n_max: 5,
        ..LosslessTbpParams::default()
    });
    config.tbp.tree_mode = crate::node::config::TbpTreeMode::Generated;
    let manifest = preflight(&config, Some(&spec()), &RECEIVERS, TOTAL_BYTES).unwrap();
    let LosslessSessionMode::Fec(fec) = &manifest.mode else {
        panic!("FEC manifest expected");
    };
    assert_eq!(
        fec.tree_ids,
        vec![0, 1, 2, 3, 4],
        "n_max slots are pre-advertised"
    );
    let ext = manifest.tbp.as_ref().expect("TBP extension");
    assert_eq!(ext.tree_mode, TbpTreeMode::Generated);
    assert!(ext.family_trees.is_empty());
    assert_eq!(ext.receiver_ids, vec![2, 3, 4]);
    assert_eq!(ext.overlay_node_ids, vec![1, 2, 3, 4, 5]);
    assert_eq!(
        ext.directed_edges,
        spec()
            .directed_edges
            .iter()
            .map(|&(u, v)| (u as u32, v as u32))
            .collect::<Vec<_>>(),
        "generated trees use the requested overlay only (family trees ignored)"
    );

    // the full directed overlay is required
    let no_edges = TbpSenderSpec {
        directed_edges: vec![],
        family_trees: spec().family_trees,
    };
    assert!(
        preflight(&config, Some(&no_edges), &RECEIVERS, TOTAL_BYTES)
            .unwrap_err()
            .contains("directed_edges")
    );
    // some tree must span every receiver: node 4 is unreachable
    let unreachable = TbpSenderSpec {
        directed_edges: vec![(1, 2), (2, 3), (3, 2)],
        family_trees: vec![],
    };
    assert!(
        preflight(&config, Some(&unreachable), &RECEIVERS, TOTAL_BYTES)
            .unwrap_err()
            .contains("spans every receiver")
    );
    let mut zero_slots = config.clone();
    zero_slots.tbp.params.n_max = 0;
    assert!(preflight(&zero_slots, Some(&spec()), &RECEIVERS, TOTAL_BYTES).is_err());
    let mut too_many_slots = config;
    too_many_slots.tbp.params.n_max = crate::node::session::fast_path::MAX_TBP_TREE_SLOTS + 1;
    assert!(preflight(&too_many_slots, Some(&spec()), &RECEIVERS, TOTAL_BYTES).is_err());
}

/// The K1 relay-sweep overlay (harness `--solution-json n7-k1-may-prune5.json`): source 1,
/// receivers 2..=8, helper relay 9 as the source's only neighbor, 50 directed edges.
#[test]
fn preflight_accepts_the_k1_generated_overlay_with_its_helper_relay() {
    let mut config = lossless_config(LosslessTbpParams::default());
    config.tbp.tree_mode = crate::node::config::TbpTreeMode::Generated;
    let edges: Vec<(NodeId, NodeId)> = super::oracle_fixtures::scenario_edges(1)
        .into_iter()
        .map(|(u, v)| (u + 1, v + 1))
        .collect();
    assert_eq!(edges.len(), 50);
    let spec = TbpSenderSpec::from_config(
        &edges.iter().map(|&(u, v)| [u, v]).collect::<Vec<_>>(),
        Vec::new(),
    );
    let receivers: Vec<NodeId> = (2..=8).collect();
    let (control, _rx) = RecordingControl::new();
    let services = crate::node::session::tbp_test_support::test_services(
        SOURCE,
        control,
        TestEdges::new(&[9]),
    );
    let plan = BlockPlan::new(1 << 20, 1 << 17).unwrap();
    let (manifest, setup) = prepare_sender(
        &config,
        services,
        Some(&spec),
        &receivers,
        1 << 17,
        plan,
        1 << 20,
    )
    .unwrap();
    let ext = manifest.tbp.as_ref().expect("TBP extension");
    assert_eq!(ext.tree_mode, TbpTreeMode::Generated);
    assert_eq!(ext.overlay_node_ids, (1..=9).collect::<Vec<u32>>());
    assert_eq!(ext.receiver_ids, (2..=8).collect::<Vec<u32>>());
    assert_eq!(ext.directed_edges.len(), 50);
    let LosslessSessionMode::Fec(fec) = &manifest.mode else {
        panic!("FEC manifest expected");
    };
    assert_eq!(fec.tree_ids.len(), 64, "n_max slots");
    assert!(setup.plan.is_generated());
    // every generated tree leaves the source through the helper relay (the controller is built
    // once, at preflight)
    let answer = setup
        .controller
        .oracle()
        .price(&vec![1.0; 50], 1.0)
        .expect("a tree spans every receiver");
    assert_eq!(setup.plan.edges[answer.edges[0]], (1, 9));
    assert_eq!(answer.edges.len(), 8, "1 -> 9 -> every receiver");
}

#[test]
fn plan_indexes_edges_deterministically_and_adds_missing_tree_edges() {
    let spec = TbpSenderSpec {
        directed_edges: vec![(1, 3), (1, 2), (1, 3), (2, 4)],
        family_trees: vec![
            (7, vec![(1, 3), (3, 4), (3, 2)]),
            (2, vec![(1, 2), (2, 3), (2, 4)]),
        ],
    };
    let plan = TbpSessionPlan::new(1, &[4, 3, 2], &spec).unwrap();
    assert_eq!(plan.overlay, vec![1, 2, 3, 4]);
    assert_eq!(plan.receivers, vec![2, 3, 4]);
    assert_eq!(
        plan.edges,
        vec![(1, 3), (1, 2), (2, 4), (2, 3), (3, 4), (3, 2)],
        "requested order first, then missing tree edges in tree-id order"
    );
    assert_eq!(plan.tree_ids(), vec![2, 7]);
    assert_eq!(plan.trees[0].1, vec![1, 2, 3]);
    assert_eq!(plan.trees[1].1, vec![0, 4, 5]);
    let ext = plan.manifest_ext();
    assert_eq!(ext.family_trees[1].tree_id, 7);
    assert_eq!(ext.family_trees[1].edges, vec![(1, 3), (3, 4), (3, 2)]);
    assert_eq!(plan.peers().collect::<Vec<_>>(), vec![2, 3, 4]);
}

#[test]
fn static_weights_follow_the_family_tree_ids() {
    let spec = TbpSenderSpec {
        directed_edges: vec![(1, 2), (2, 3), (1, 3), (3, 2)],
        family_trees: vec![(5, vec![(1, 2), (2, 3)]), (2, vec![(1, 3), (3, 2)])],
    };
    let plan = TbpSessionPlan::new(1, &[2, 3], &spec).unwrap();
    let params = LosslessTbpParams {
        dispatch: TbpDispatch::StaticWeighted,
        static_weights: vec![0.0, 0.0, 1.0, 0.0, 0.0, 3.0],
        ..LosslessTbpParams::default()
    };
    let ctl = build_controller(&plan, &params, 1000, 4, 4, 64).expect("static controller");
    // slots follow the sorted tree ids: slot 0 is tree 2, slot 1 is tree 5
    assert_eq!(ctl.static_share(0), Some(0.25));
    assert_eq!(ctl.static_share(1), Some(0.75));
    let equal = LosslessTbpParams {
        dispatch: TbpDispatch::StaticEqual,
        ..LosslessTbpParams::default()
    };
    let ctl = build_controller(&plan, &equal, 1000, 4, 4, 64).expect("static controller");
    assert_eq!(ctl.static_share(1), Some(0.5));
    let priced = build_controller(&plan, &LosslessTbpParams::default(), 1000, 4, 4, 64)
        .expect("price controller");
    assert_eq!(priced.static_share(0), None);

    let missing = LosslessTbpParams {
        static_weights: vec![1.0; 3],
        ..params.clone()
    };
    let err = build_controller(&plan, &missing, 1000, 4, 4, 64)
        .err()
        .expect("missing weight");
    assert!(err.contains("family tree 5"), "{err}");
    let generated = TbpSessionPlan::generated(1, &[2, 3], &spec, 8).unwrap();
    let err = build_controller(&generated, &equal, 1000, 4, 4, 64)
        .err()
        .expect("generated");
    assert!(err.contains("TBP-Family"), "{err}");
}

#[test]
fn spec_from_config_falls_back_to_family_edges() {
    let family = vec![(0, vec![(1, 2), (2, 3)]), (1, vec![(1, 3), (3, 2)])];
    let spec = TbpSenderSpec::from_config(&[], family.clone());
    assert_eq!(spec.directed_edges, vec![(1, 2), (2, 3), (1, 3), (3, 2)]);
    let spec = TbpSenderSpec::from_config(&[[1, 2], [1, 2], [2, 3]], family.clone());
    assert_eq!(spec.directed_edges, vec![(1, 2), (2, 3)]);
    assert_eq!(spec.family_trees, family);
}

#[test]
fn controller_params_follow_the_configured_params() {
    let configured = LosslessTbpParams {
        v: 77.0,
        v_bytes: Some(1 << 20),
        end_game: false,
        n_max: 9,
        ..LosslessTbpParams::default()
    };
    let p = controller_params(&configured, 4321);
    assert_eq!(p.v, 77.0);
    assert_eq!(p.v_bytes, Some(1 << 20));
    assert!(!p.end_game);
    assert_eq!(p.n_max, 9);
    assert_eq!(
        p.fifo_cap_symbols, 4321,
        "the edge cap comes from the config"
    );
    // The two default tables agree.
    let defaults = controller_params(
        &LosslessTbpParams::default(),
        crate::node::config::DEFAULT_TBP_FIFO_CAP_SYMBOLS,
    );
    assert_eq!(defaults, controller::Params::default());
}

#[tokio::test(start_paused = true)]
async fn framed_symbols_match_the_reference_packet_encoding() {
    // The first frame of a run equals `[len][build_packet(encode_block_symbol(..))]`.
    let run = start(LosslessTbpParams::default(), Behavior::default(), 60_000);
    let (net, _, outcome) = run.finish(Duration::from_secs(30)).await;
    assert_eq!(outcome, SessionOutcome::Completed);
    let seen: AHashSet<u16> = net
        .edges
        .log()
        .iter()
        .map(|(_, _, frame)| parse_frame(frame).tree_id)
        .collect();
    assert_eq!(seen.len(), 2);
    for (_, _, frame) in net.edges.log().into_iter().take(16) {
        let symbol = parse_frame(&frame);
        let reference = control::build_packet(
            FrameRoute {
                session_id: SESSION,
                tree_id: Some(symbol.tree_id),
                src_ip: route().src_ip,
                src_port: route().src_port,
                dst_ip: route().dst_ip,
                dst_port: route().dst_port,
            },
            &lossless_session::encode_block_symbol_with_generation(
                SESSION,
                symbol.block,
                symbol.esi,
                symbol.tree_id,
                0,
                &symbol.payload,
            ),
        );
        let mut expected = (reference.bytes().len() as u32).to_be_bytes().to_vec();
        expected.extend_from_slice(reference.bytes());
        assert_eq!(&frame[..], &expected[..]);
    }
}

// ----- end to end with the real receiver and relay session tasks -----

/// Delivered frames of one edge, in order: `(is_descriptor, tree_id, generation)`.
type DeliveryLog = Vec<(bool, u16, u16)>;

/// In-memory overlay: per directed edge FIFOs, per node control inboxes and registries.
struct Wire {
    edges: Vec<(NodeId, NodeId)>,
    queues: Mutex<AHashMap<(NodeId, NodeId), VecDeque<Bytes>>>,
    inboxes: Mutex<AHashMap<NodeId, mpsc::Sender<InboundFrame>>>,
    registries: AHashMap<NodeId, Arc<LosslessFastPathRegistry>>,
    /// Frames delivered per pump on an edge (absent: everything queued).
    limits: Mutex<AHashMap<(NodeId, NodeId), usize>>,
    /// Delivered frames per edge, in order: `(is_descriptor, tree_id, generation)`.
    delivered: Mutex<AHashMap<(NodeId, NodeId), DeliveryLog>>,
    /// Simulated cross-traffic backlog added to an edge's reported queue.
    cross_traffic: Mutex<AHashMap<(NodeId, NodeId), u32>>,
    /// Edges whose data socket is not up (yet).
    down: Mutex<AHashSet<(NodeId, NodeId)>>,
}

/// One node's view of the wire (control sender, child edges, edge load, source edges).
#[derive(Clone)]
struct NodeView {
    node: NodeId,
    wire: Arc<Wire>,
}

impl NodeView {
    fn has_edge(&self, dst: NodeId) -> bool {
        self.wire.edges.contains(&(self.node, dst))
            && !self.wire.down.lock().unwrap().contains(&(self.node, dst))
    }

    fn push(&self, dst: NodeId, frame: Bytes) -> Result<bool, EdgeUnavailable> {
        if !self.has_edge(dst) {
            return Err(EdgeUnavailable);
        }
        self.wire
            .queues
            .lock()
            .unwrap()
            .entry((self.node, dst))
            .or_default()
            .push_back(frame);
        Ok(false)
    }

    fn queue(&self, dst: NodeId) -> Option<u32> {
        self.has_edge(dst).then(|| {
            let cross = self
                .wire
                .cross_traffic
                .lock()
                .unwrap()
                .get(&(self.node, dst))
                .copied()
                .unwrap_or(0);
            self.wire
                .queues
                .lock()
                .unwrap()
                .get(&(self.node, dst))
                .map_or(0, |q| q.len() as u32)
                + cross
        })
    }
}

impl crate::node::session::fast_path::TbpControlSender for NodeView {
    fn has_route(&self, dst_node: NodeId) -> bool {
        self.wire.inboxes.lock().unwrap().contains_key(&dst_node)
    }

    fn send_control(
        &self,
        session_id: SessionId,
        dst_node: NodeId,
        control: &LosslessSessionControl,
    ) -> Result<(), crate::node::session::fast_path::ControlSendError> {
        let inbox = self.wire.inboxes.lock().unwrap().get(&dst_node).cloned();
        let frame = InboundFrame {
            bytes: lossless_session::encode_control(session_id, control).into(),
            peer_id: Some(self.node),
        };
        match inbox {
            Some(inbox) if inbox.try_send(frame).is_ok() => Ok(()),
            _ => Err(crate::node::session::fast_path::ControlSendError::EdgeClosed { dst_node }),
        }
    }
}

impl crate::node::session::fast_path::ChildEdges for NodeView {
    fn child_edge_epoch(&self, child: NodeId) -> Option<u64> {
        self.has_edge(child).then_some(1)
    }

    fn push_barrier(&self, child: NodeId, frame: Bytes) -> Result<(), EdgeUnavailable> {
        self.push(child, frame).map(|_| ())
    }

    fn push_tbp_symbol(
        &self,
        child: NodeId,
        _session_id: SessionId,
        frame: Bytes,
    ) -> Result<bool, EdgeUnavailable> {
        self.push(child, frame)
    }
}

impl crate::node::session::fast_path::TbpEdgeLoad for NodeView {
    fn live_data_edges(&self) -> Vec<NodeId> {
        self.wire
            .edges
            .iter()
            .filter(|(u, v)| *u == self.node && self.has_edge(*v))
            .map(|(_, v)| *v)
            .collect()
    }

    fn queue_symbols(&self, dst: NodeId, _frame_bytes: usize) -> Option<u32> {
        self.queue(dst)
    }

    fn edge_epoch(&self, dst: NodeId) -> Option<u64> {
        self.has_edge(dst).then_some(1)
    }
}

impl TbpSourceEdges for NodeView {
    fn push_tbp_symbol(
        &self,
        dst: NodeId,
        _session_id: SessionId,
        frame: Bytes,
    ) -> Result<bool, EdgeUnavailable> {
        self.push(dst, frame)
    }

    // the per-edge FIFO keeps a descriptor ahead of every symbol pushed after it
    fn push_barrier(&self, dst: NodeId, frame: Bytes) -> Result<(), EdgeUnavailable> {
        self.push(dst, frame).map(|_| ())
    }

    fn queue_symbols(&self, dst: NodeId, _frame_bytes: usize) -> Option<u32> {
        self.queue(dst)
    }

    fn edge_epoch(&self, dst: NodeId) -> Option<u64> {
        self.has_edge(dst).then_some(1)
    }

    fn below_cap_notified(&self, dst: NodeId) -> Option<BelowCapFuture> {
        self.has_edge(dst)
            .then(|| Box::pin(std::future::ready(())) as BelowCapFuture)
    }

    fn below_level_notified(&self, dst: NodeId, _level: u64) -> Option<BelowCapFuture> {
        self.below_cap_notified(dst)
    }
}

impl Wire {
    fn view(self: &Arc<Self>, node: NodeId) -> NodeView {
        NodeView {
            node,
            wire: Arc::clone(self),
        }
    }

    fn services(self: &Arc<Self>, node: NodeId) -> TbpNodeServices {
        let view = Arc::new(self.view(node));
        TbpNodeServices {
            local_node_id: node,
            registry: Arc::clone(&self.registries[&node]),
            control: view.clone(),
            edges: view.clone(),
            source_edges: view,
        }
    }

    fn new(nodes: &[NodeId], edges: Vec<(NodeId, NodeId)>) -> Arc<Self> {
        Arc::new(Wire {
            edges,
            queues: Mutex::new(AHashMap::new()),
            inboxes: Mutex::new(AHashMap::new()),
            registries: nodes
                .iter()
                .map(|&n| (n, Arc::new(LosslessFastPathRegistry::new())))
                .collect(),
            limits: Mutex::new(AHashMap::new()),
            delivered: Mutex::new(AHashMap::new()),
            cross_traffic: Mutex::new(AHashMap::new()),
            down: Mutex::new(AHashSet::new()),
        })
    }

    /// The one data socket of directed edge `tail -> head` (never reconnected here).
    fn socket_id(tail: NodeId, head: NodeId) -> u64 {
        (tail as u64) << 32 | head as u64
    }

    fn set_limit(&self, edge: (NodeId, NodeId), frames_per_pump: Option<usize>) {
        let mut limits = self.limits.lock().unwrap();
        match frames_per_pump {
            Some(limit) => limits.insert(edge, limit),
            None => limits.remove(&edge),
        };
    }

    /// Hand queued frames to the head node's fast path, like its data-socket reader: symbols
    /// through `handle_block_symbol`, `TreeDescriptor`s through `install_descriptor` and a relay
    /// onto the children's FIFOs (the reader's synchronous intercept).
    fn pump(self: &Arc<Self>) {
        let limits = self.limits.lock().unwrap().clone();
        let batches: Vec<((NodeId, NodeId), Vec<Bytes>)> = self
            .queues
            .lock()
            .unwrap()
            .iter_mut()
            .map(|(edge, queue)| {
                let take = limits
                    .get(edge)
                    .copied()
                    .unwrap_or(usize::MAX)
                    .min(queue.len());
                (*edge, queue.drain(..take).collect())
            })
            .collect();
        for ((tail, head), frames) in batches {
            let view = self.view(head);
            for frame in frames {
                let Some(fast_path) = self.registries[&head].get(SESSION) else {
                    continue;
                };
                let offset = 4 + crate::node::packet::LOSSLESS_TRANSPORT_OVERHEAD;
                let header = lossless_session::peek_header(&frame[offset..]).expect("header");
                if header.kind == lossless_session::LosslessSessionKind::Control as u8 {
                    let Some((
                        _,
                        LosslessSessionControl::TreeDescriptor {
                            tree_id,
                            generation,
                            edges,
                        },
                    )) = lossless_session::decode_control(&frame[offset..])
                    else {
                        panic!("only TreeDescriptor controls travel on data edges");
                    };
                    self.delivered
                        .lock()
                        .unwrap()
                        .entry((tail, head))
                        .or_default()
                        .push((true, tree_id, generation));
                    let from = crate::node::session::fast_path::InboundSocket {
                        node: tail,
                        socket_id: Self::socket_id(tail, head),
                    };
                    let plan = fast_path
                        .install_descriptor(tree_id, generation, edges, Some(from), &view)
                        .unwrap_or_else(|err| panic!("node {head} rejected a descriptor: {err}"));
                    for &child in &plan.children {
                        crate::node::session::fast_path::ChildEdges::push_barrier(
                            &view,
                            child,
                            frame.clone(),
                        )
                        .expect("child edge");
                    }
                    continue;
                }
                let (_, symbol, payload) = lossless_session::decode_block_symbol(&frame[offset..])
                    .expect("symbol frame decodes");
                self.delivered
                    .lock()
                    .unwrap()
                    .entry((tail, head))
                    .or_default()
                    .push((false, symbol.tree_id, symbol.generation));
                let range = frame.len() - payload.len()..frame.len();
                let outcome = fast_path.handle_block_symbol(
                    &frame,
                    range,
                    &symbol,
                    &view,
                    Some(Self::socket_id(tail, head)),
                );
                assert!(
                    matches!(
                        outcome,
                        crate::node::session::fast_path::SymbolOutcome::Forwarded { .. }
                    ),
                    "node {head} rejected a symbol: {outcome:?}"
                );
            }
        }
    }

    /// Every symbol of `(tree, generation)` on every edge came after a descriptor of the same
    /// `(tree, generation)` on that edge. Returns the number of descriptors delivered.
    fn assert_descriptors_precede_symbols(&self) -> usize {
        let mut descriptors = 0;
        for (edge, frames) in self.delivered.lock().unwrap().iter() {
            let mut announced: AHashSet<(u16, u16)> = AHashSet::new();
            for &(is_descriptor, tree, generation) in frames {
                if is_descriptor {
                    announced.insert((tree, generation));
                    descriptors += 1;
                } else {
                    assert!(
                        announced.contains(&(tree, generation)),
                        "edge {edge:?}: symbol of tree {tree} generation {generation} before \
                         its descriptor"
                    );
                }
            }
        }
        descriptors
    }
}

#[tokio::test(start_paused = true)]
async fn real_receivers_and_relay_complete_a_family_session() {
    use crate::node::session::receiver::tbp::{
        TbpReceiverSinks, TbpSessionConfig, TbpSessionRole, TbpSessionStats, run_tbp_session,
    };
    use crate::node::session::runtime::ReceiverProgress;

    let nodes = [SOURCE, 2, 3, 4, RELAY];
    let wire = Wire::new(&nodes, spec().directed_edges);

    let params = LosslessTbpParams::default();
    let mut peers = Vec::new();
    for node in PEERS {
        let (tx, rx) = mpsc::channel(4096);
        wire.inboxes.lock().unwrap().insert(node, tx);
        let progress = Arc::new(ReceiverProgress::default());
        let stats = Arc::new(TbpSessionStats::default());
        let role = if node == RELAY {
            TbpSessionRole::Relay
        } else {
            TbpSessionRole::Receiver(TbpReceiverSinks {
                sink_buffer: None,
                sink_file: None,
                progress: Some(Arc::clone(&progress)),
                // the source has no buffer: it emits the synthetic payload
                verify_synthetic: true,
            })
        };
        let task = tokio::spawn(run_tbp_session(
            TbpSessionConfig {
                session_id: SESSION,
                local_node_id: node,
                role,
                params: params.clone(),
                peer_report_timeout: Duration::from_secs(10),
                max_rtt: Duration::ZERO,
                services: wire.services(node),
                stats: Arc::clone(&stats),
                decode_delay: None,
                cancel: tokio_util::sync::CancellationToken::new(),
            },
            rx,
        ));
        peers.push((node, progress, stats, task));
    }

    let config = lossless_config(params);
    let plan = BlockPlan::new(TOTAL_BYTES, BLOCK_SIZE).unwrap();
    let (manifest, setup) = prepare_sender(
        &config,
        wire.services(SOURCE),
        Some(&spec()),
        &RECEIVERS,
        BLOCK_SIZE as u32,
        plan,
        TOTAL_BYTES,
    )
    .unwrap();
    let stats = Arc::clone(&setup.stats);
    let (ctrl_tx, ctrl_rx) = mpsc::channel(4096);
    wire.inboxes.lock().unwrap().insert(SOURCE, ctrl_tx);
    let cfg = SenderConfig {
        session: SessionConfig {
            session_id: SESSION,
            block_size: BLOCK_SIZE,
        },
        route: route(),
        pacing: None,
        receiver_ids: RECEIVERS.to_vec(),
        source_buffer: Bytes::new(),
        manifest,
        ready_grace_ms: 2000,
        peer_report_timeout_ms: 10_000,
        topology_ready: None,
        cloudcast: None,
    };
    let processors = ProcessorHandle::new(LocalConfig::default());
    let sender = tokio::spawn(run_session(
        cfg,
        Some(setup),
        ctrl_rx,
        processors,
        tokio_util::sync::CancellationToken::new(),
    ));

    let deadline = Instant::now() + Duration::from_secs(30);
    while !sender.is_finished() {
        assert!(Instant::now() < deadline, "the session did not finish");
        wire.pump();
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(sender.await.unwrap(), SessionOutcome::Completed);
    for (node, progress, peer_stats, task) in peers {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !task.is_finished() {
            assert!(Instant::now() < deadline, "node {node} did not tear down");
            wire.pump();
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(
            task.await.unwrap(),
            SessionOutcome::Completed,
            "node {node}"
        );
        if node != RELAY {
            assert!(progress.object_complete_at().is_some(), "node {node}");
            assert_eq!(
                peer_stats.decoded_blocks.load(Ordering::Relaxed),
                TOTAL_BLOCKS
            );
            assert_eq!(
                peer_stats.synthetic_mismatch_blocks.load(Ordering::Relaxed),
                0
            );
            assert_eq!(
                peer_stats.synthetic_verified_blocks.load(Ordering::Relaxed),
                TOTAL_BLOCKS
            );
            // Loss-free, the object_complete reports end the session (no round, no Need)
            assert_eq!(peer_stats.needs_sent.load(Ordering::Relaxed), 0);
        }
        assert!(wire.registries[&node].is_tombstoned(SESSION));
    }
    assert_eq!(stats.rounds.load(Ordering::Relaxed), 0);
    assert_eq!(stats.source_done_sent.load(Ordering::Relaxed), 0);
    assert!(stats.reports_received.load(Ordering::Relaxed) >= 4);
    assert_eq!(stats.reports_ignored.load(Ordering::Relaxed), 0);
}

// ----- TBP-Generated end to end over the in-memory wire -----

/// Generated-mode overlay: links S-A, A-B, S-H, H-B (both directions), receivers A and B,
/// relay H (`S = 1, A = 2, B = 3, H = 4`). Its Steiner trees are `S->A->B`, `S->H->B->A`, and
/// `S->A + S->H->B`.
mod generated {
    use super::*;
    use crate::node::session::fast_path::SessionFastPath;
    use crate::node::session::receiver::tbp::{
        TbpReceiverSinks, TbpSessionConfig, TbpSessionRole, TbpSessionStats, run_tbp_session,
    };
    use crate::node::session::runtime::ReceiverProgress;

    pub(super) const S: NodeId = 1;
    pub(super) const A: NodeId = 2;
    pub(super) const B: NodeId = 3;
    pub(super) const H: NodeId = 4;
    const NODES: [NodeId; 4] = [S, A, B, H];
    const RECEIVERS: [NodeId; 2] = [A, B];

    pub(super) fn generated_spec() -> TbpSenderSpec {
        let links = [(S, A), (A, B), (S, H), (H, B)];
        TbpSenderSpec {
            directed_edges: links.iter().flat_map(|&(u, v)| [(u, v), (v, u)]).collect(),
            family_trees: vec![],
        }
    }

    pub(super) struct GeneratedRun {
        pub(super) outcome: SessionOutcome,
        pub(super) stats: Arc<TbpSenderStats>,
        pub(super) wire: Arc<Wire>,
        pub(super) per_tree_rx: AHashMap<NodeId, Vec<u64>>,
        pub(super) max_plan_generation: u16,
    }

    /// One phase of the bottleneck script: from `at` on, these edges deliver at most this many
    /// frames per 1 ms pump (all others: `base`) and carry this simulated cross-traffic backlog
    /// (added to the queue their tail reports).
    pub(super) struct Phase {
        pub(super) at: Duration,
        pub(super) throttled: Vec<((NodeId, NodeId), usize)>,
        pub(super) cross_traffic: Vec<((NodeId, NodeId), u32)>,
        /// Edges whose data socket is down during this phase.
        pub(super) down: Vec<(NodeId, NodeId)>,
    }

    pub(super) async fn run(
        params: LosslessTbpParams,
        total_blocks: u64,
        base: Option<usize>,
        phases: &[Phase],
    ) -> GeneratedRun {
        let spec = generated_spec();
        let wire = Wire::new(&NODES, spec.directed_edges.clone());
        let mut peers = Vec::new();
        for node in [A, B, H] {
            let (tx, rx) = mpsc::channel(4096);
            wire.inboxes.lock().unwrap().insert(node, tx);
            let progress = Arc::new(ReceiverProgress::default());
            let stats = Arc::new(TbpSessionStats::default());
            let role = if node == H {
                TbpSessionRole::Relay
            } else {
                TbpSessionRole::Receiver(TbpReceiverSinks {
                    sink_buffer: None,
                    sink_file: None,
                    progress: Some(Arc::clone(&progress)),
                    verify_synthetic: true,
                })
            };
            let task = tokio::spawn(run_tbp_session(
                TbpSessionConfig {
                    session_id: SESSION,
                    local_node_id: node,
                    role,
                    params: params.clone(),
                    peer_report_timeout: Duration::from_secs(30),
                    max_rtt: Duration::ZERO,
                    services: wire.services(node),
                    stats: Arc::clone(&stats),
                    decode_delay: None,
                    cancel: tokio_util::sync::CancellationToken::new(),
                },
                rx,
            ));
            peers.push((node, progress, stats, task));
        }

        let mut config = lossless_config(params);
        config.tbp.tree_mode = crate::node::config::TbpTreeMode::Generated;
        let total_bytes = total_blocks * BLOCK_SIZE as u64;
        let plan = BlockPlan::new(total_bytes, BLOCK_SIZE).unwrap();
        let (manifest, setup) = prepare_sender(
            &config,
            wire.services(S),
            Some(&spec),
            &RECEIVERS,
            BLOCK_SIZE as u32,
            plan,
            total_bytes,
        )
        .unwrap();
        let stats = Arc::clone(&setup.stats);
        let (ctrl_tx, ctrl_rx) = mpsc::channel(4096);
        wire.inboxes.lock().unwrap().insert(S, ctrl_tx);
        let cfg = SenderConfig {
            session: SessionConfig {
                session_id: SESSION,
                block_size: BLOCK_SIZE,
            },
            route: route(),
            pacing: None,
            receiver_ids: RECEIVERS.to_vec(),
            source_buffer: Bytes::new(),
            manifest,
            ready_grace_ms: 2000,
            peer_report_timeout_ms: 30_000,
            topology_ready: None,
            cloudcast: None,
        };
        let processors = ProcessorHandle::new(LocalConfig::default());
        let started = Instant::now();
        let sender = tokio::spawn(run_session(
            cfg,
            Some(setup),
            ctrl_rx,
            processors,
            tokio_util::sync::CancellationToken::new(),
        ));

        let mut fast_paths: AHashMap<NodeId, Arc<SessionFastPath>> = AHashMap::new();
        let mut max_plan_generation = 0;
        let mut next_phase = 0;
        let deadline = started + Duration::from_secs(120);
        while !sender.is_finished() {
            assert!(Instant::now() < deadline, "the session did not finish");
            let elapsed = started.elapsed();
            if next_phase < phases.len() && elapsed >= phases[next_phase].at {
                let edges = generated_spec().directed_edges;
                for &edge in &edges {
                    wire.set_limit(edge, base);
                }
                for &(edge, limit) in &phases[next_phase].throttled {
                    wire.set_limit(edge, Some(limit));
                }
                *wire.cross_traffic.lock().unwrap() =
                    phases[next_phase].cross_traffic.iter().copied().collect();
                *wire.down.lock().unwrap() = phases[next_phase].down.iter().copied().collect();
                next_phase += 1;
            }
            wire.pump();
            for node in [A, B, H] {
                if let Some(fast_path) = wire.registries[&node].get(SESSION) {
                    for tree in 0..fast_path.tree_slot_count() as u16 {
                        if let Some(plan) = fast_path.tree_plan(tree) {
                            max_plan_generation = max_plan_generation.max(plan.generation);
                        }
                    }
                    fast_paths.entry(node).or_insert(fast_path);
                }
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let outcome = sender.await.unwrap();
        for (node, progress, peer_stats, task) in peers {
            let deadline = Instant::now() + Duration::from_secs(5);
            while !task.is_finished() {
                assert!(Instant::now() < deadline, "node {node} did not tear down");
                wire.pump();
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let peer_outcome = task.await.unwrap();
            if outcome == SessionOutcome::Completed {
                assert_eq!(peer_outcome, SessionOutcome::Completed, "node {node}");
                if node != H {
                    assert!(progress.object_complete_at().is_some(), "node {node}");
                    assert_eq!(
                        peer_stats.decoded_blocks.load(Ordering::Relaxed),
                        total_blocks
                    );
                    assert_eq!(
                        peer_stats.synthetic_mismatch_blocks.load(Ordering::Relaxed),
                        0
                    );
                }
            }
        }
        let per_tree_rx = fast_paths
            .iter()
            .map(|(&node, fast_path)| {
                assert_eq!(
                    fast_path.rx_rejected_frames.load(Ordering::Relaxed),
                    0,
                    "node {node}"
                );
                assert!(!fast_path.is_faulted(), "node {node}");
                (
                    node,
                    (0..fast_path.tree_slot_count() as u16)
                        .map(|tree| fast_path.rx_tree_count(tree))
                        .collect(),
                )
            })
            .collect();
        GeneratedRun {
            outcome,
            stats,
            wire,
            per_tree_rx,
            max_plan_generation,
        }
    }

    pub(super) fn sent_per_slot(run: &GeneratedRun, slots: usize) -> Vec<u64> {
        // S_k of every slot from the receivers' cumulative counts (equal at every receiver)
        let a = &run.per_tree_rx[&A];
        let b = &run.per_tree_rx[&B];
        assert_eq!(a, b, "both receivers counted the same S_k per slot");
        assert_eq!(a.len(), slots);
        a.clone()
    }
}

#[tokio::test(start_paused = true)]
async fn generated_session_announces_trees_before_their_symbols() {
    let params = LosslessTbpParams {
        n_max: 4,
        idle_s: 60.0,
        ..LosslessTbpParams::default()
    };
    let run = generated::run(params, 64, None, &[]).await;
    assert_eq!(run.outcome, SessionOutcome::Completed);
    let descriptors = run.wire.assert_descriptors_precede_symbols();
    assert!(descriptors >= 2, "descriptors delivered: {descriptors}");
    let stats = &run.stats;
    assert!(stats.descriptors_sent.load(Ordering::Relaxed) >= 1);
    assert!(stats.trees_added.load(Ordering::Relaxed) >= 1);
    assert_eq!(stats.max_generation.load(Ordering::Relaxed), 1);
    assert_eq!(run.max_plan_generation, 1);
    let sent = generated::sent_per_slot(&run, 4);
    assert!(sent.iter().sum::<u64>() >= 64 * u64::from(K));
    let per_tree_sent = stats.per_tree_sent.lock().unwrap().clone();
    for (k, &s) in sent.iter().enumerate() {
        let expected = per_tree_sent
            .iter()
            .find(|(tree, _)| *tree as usize == k)
            .map_or(0, |(_, sent)| *sent);
        assert_eq!(s, expected, "slot {k}: receivers hold exactly S_k");
    }
    // the relay forwarded exactly the slots whose trees route through it: never more
    let relay = &run.per_tree_rx[&generated::H];
    assert!(relay.iter().zip(&sent).all(|(r, s)| r <= s));
}

/// Dynamic bottleneck shift (deterministic, paused time): every edge drains 2 frames/ms; the
/// bottleneck (a 1-frame/ms drain plus a simulated cross-traffic backlog of 200 symbols) moves across A->B, H->B, B->A and
/// S->A every 600 ms. With `n_max = 2` the trees through the current bottleneck are retired or
/// replaced and their slots recycled under new generations, while the session decodes exactly,
/// every descriptor precedes its generation's symbols on every edge, and each receiver counted
/// exactly `S_k` per slot (cumulative across generations).
#[tokio::test(start_paused = true)]
async fn generated_session_recycles_slots_under_a_shifting_bottleneck() {
    use generated::{A, B, H, Phase, S};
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
    let shift = |at: u64, edge: (NodeId, NodeId)| Phase {
        at: ms(at),
        throttled: vec![(edge, 1)],
        cross_traffic: vec![(edge, 200)],
        down: vec![],
    };
    let calm = |at: u64| Phase {
        at: ms(at),
        throttled: vec![],
        cross_traffic: vec![],
        down: vec![],
    };
    let phases = [
        calm(0),
        shift(300, (A, B)),
        shift(900, (H, B)),
        shift(1500, (B, A)),
        shift(2100, (S, A)),
        calm(2700),
    ];
    let run = generated::run(params, 1500, Some(2), &phases).await;
    assert_eq!(run.outcome, SessionOutcome::Completed);
    let descriptors = run.wire.assert_descriptors_precede_symbols();
    let stats = &run.stats;
    let recycled = stats.slots_recycled.load(Ordering::Relaxed);
    assert!(recycled >= 2, "slots recycled: {recycled}");
    assert!(stats.trees_retired.load(Ordering::Relaxed) >= 2);
    let max_generation = stats.max_generation.load(Ordering::Relaxed);
    assert!(max_generation >= 3, "max generation {max_generation}");
    assert_eq!(u64::from(run.max_plan_generation), max_generation);
    assert!(descriptors as u64 >= 2 * stats.descriptors_sent.load(Ordering::Relaxed));
    // S_k barrier exactness across generations: each receiver holds exactly S_k per slot
    let sent = generated::sent_per_slot(&run, 2);
    let per_tree_sent = stats.per_tree_sent.lock().unwrap().clone();
    assert_eq!(
        per_tree_sent,
        sent.iter()
            .enumerate()
            .filter(|(_, s)| **s > 0)
            .map(|(k, s)| (k as u16, *s))
            .collect::<Vec<_>>()
    );
    let relay = &run.per_tree_rx[&H];
    assert!(relay.iter().zip(&sent).all(|(r, s)| r <= s));
    let _ = S;
}

/// Control is dialed before Default, so a node may report before all its data sockets are up.
/// The Generated quorum waits until every overlay edge a source-rooted tree can use is live
/// (edges into the source are never needed) and aborts only when `ready_grace` (2 s) expires.
#[tokio::test(start_paused = true)]
async fn generated_quorum_waits_for_late_data_edges_until_ready_grace() {
    use generated::{A, B, H, Phase, S};
    let params = LosslessTbpParams {
        n_max: 4,
        idle_s: 60.0,
        ..LosslessTbpParams::default()
    };
    let phase = |at: u64, down: Vec<(NodeId, NodeId)>| Phase {
        at: Duration::from_millis(at),
        throttled: vec![],
        cross_traffic: vec![],
        down,
    };
    // A -> B comes up 500 ms late, and the edges into S never do: the session completes
    let late = [
        phase(0, vec![(A, B), (A, S), (H, S)]),
        phase(500, vec![(A, S), (H, S)]),
    ];
    let run = generated::run(params.clone(), 16, None, &late).await;
    assert_eq!(run.outcome, SessionOutcome::Completed);
    run.wire.assert_descriptors_precede_symbols();
    // one manifest per peer, then A (the tail of the late edge) again every 250 ms
    assert!(
        run.stats.manifests_sent.load(Ordering::Relaxed) > 3,
        "resent while waiting"
    );

    // a needed edge that never comes up times the quorum out (no tree, no symbol was sent)
    let never = [phase(0, vec![(B, A)])];
    let run = generated::run(params, 16, None, &never).await;
    assert_eq!(run.outcome, SessionOutcome::Aborted);
    assert_eq!(run.stats.descriptors_sent.load(Ordering::Relaxed), 0);
    assert_eq!(run.stats.symbols_assigned.load(Ordering::Relaxed), 0);
}
