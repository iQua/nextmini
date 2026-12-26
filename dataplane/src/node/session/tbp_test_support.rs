//! Test doubles and frame builders for TBP session tests.

use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ahash::AHashMap;
use bytes::{BufMut, Bytes, BytesMut};
use tokio::sync::mpsc;

use nextmini_messages::lossless_session::{
    self, LosslessSessionBlockSymbol, LosslessSessionControl, LosslessSessionFecMode,
    LosslessSessionManifest, LosslessSessionMode, LosslessSessionTbpExt, TbpTreeEdges, TbpTreeMode,
};

use crate::node::NodeId;
use crate::node::session::api::{InboundFrame, SessionId};
use crate::node::session::fast_path::{
    BelowCapFuture, ChildEdges, ControlSendError, EdgeUnavailable, LosslessFastPathRegistry,
    TbpControlSender, TbpEdgeLoad, TbpNodeServices, TbpSourceEdges,
};
use crate::node::session::synthetic::fill_synthetic_payload;

/// Source node used by every TBP test manifest.
pub(crate) const SOURCE_NODE: NodeId = 1;

/// One control frame captured by [`RecordingControl`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SentControl {
    pub(crate) session_id: SessionId,
    pub(crate) dst_node: NodeId,
    pub(crate) control: LosslessSessionControl,
}

/// `TbpControlSender` that round-trips every frame through the v9 codec and records it.
pub(crate) struct RecordingControl {
    tx: mpsc::UnboundedSender<SentControl>,
    fail: AtomicBool,
    route_alive: AtomicBool,
}

impl RecordingControl {
    pub(crate) fn new() -> (Arc<Self>, mpsc::UnboundedReceiver<SentControl>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (
            Arc::new(Self {
                tx,
                fail: AtomicBool::new(false),
                route_alive: AtomicBool::new(true),
            }),
            rx,
        )
    }

    #[allow(dead_code)]
    pub(crate) fn set_failing(&self, fail: bool) {
        self.fail.store(fail, Ordering::Relaxed);
    }

    /// Simulates losing (or regaining) every control route towards the source.
    pub(crate) fn set_route_alive(&self, alive: bool) {
        self.route_alive.store(alive, Ordering::Relaxed);
    }
}

impl TbpControlSender for RecordingControl {
    fn send_control(
        &self,
        session_id: SessionId,
        dst_node: NodeId,
        control: &LosslessSessionControl,
    ) -> Result<(), ControlSendError> {
        if self.fail.load(Ordering::Relaxed) {
            return Err(ControlSendError::NoRoute { dst_node });
        }
        let encoded = lossless_session::encode_control(session_id, control);
        let (header, decoded) =
            lossless_session::decode_control(&encoded).expect("TBP control must round-trip");
        assert_eq!(header.session_id, session_id);
        assert_eq!(&decoded, control);
        let _ = self.tx.send(SentControl {
            session_id,
            dst_node,
            control: decoded,
        });
        Ok(())
    }

    fn has_route(&self, _dst_node: NodeId) -> bool {
        self.route_alive.load(Ordering::Relaxed)
    }
}

/// Child-edge and edge-load double: live edges, per-edge queue depths, pushed frame counts,
/// and an optional FIFO cap.
pub(crate) struct TestEdges {
    live: Mutex<Vec<NodeId>>,
    epochs: Mutex<AHashMap<NodeId, u64>>,
    queues: Mutex<AHashMap<NodeId, u32>>,
    inbound: Mutex<AHashMap<NodeId, u32>>,
    pushed: Mutex<AHashMap<NodeId, u64>>,
    cap: AtomicU64,
}

impl TestEdges {
    pub(crate) fn new(live: &[NodeId]) -> Arc<Self> {
        Arc::new(Self {
            live: Mutex::new(live.to_vec()),
            epochs: Mutex::new(AHashMap::new()),
            queues: Mutex::new(AHashMap::new()),
            inbound: Mutex::new(AHashMap::new()),
            pushed: Mutex::new(AHashMap::new()),
            cap: AtomicU64::new(u64::MAX),
        })
    }

    pub(crate) fn set_queue(&self, dst: NodeId, symbols: u32) {
        self.queues
            .lock()
            .expect("queues lock")
            .insert(dst, symbols);
    }

    /// Unread symbols on the data connection from `src` (`inbound_symbols`).
    pub(crate) fn set_inbound(&self, src: NodeId, symbols: u32) {
        self.inbound
            .lock()
            .expect("inbound lock")
            .insert(src, symbols);
    }

    /// Simulates a reconnect: the edge to `dst` gets a new identity.
    pub(crate) fn replace_edge(&self, dst: NodeId) {
        *self
            .epochs
            .lock()
            .expect("epochs lock")
            .entry(dst)
            .or_insert(1) += 1;
    }

    fn is_live(&self, dst: NodeId) -> bool {
        self.live.lock().expect("live lock").contains(&dst)
    }

    fn epoch(&self, dst: NodeId) -> Option<u64> {
        self.is_live(dst).then(|| {
            self.epochs
                .lock()
                .expect("epochs lock")
                .get(&dst)
                .copied()
                .unwrap_or(1)
        })
    }

    pub(crate) fn set_cap(&self, cap: u64) {
        self.cap.store(cap, Ordering::Relaxed);
    }

    pub(crate) fn pushed(&self, dst: NodeId) -> u64 {
        self.pushed
            .lock()
            .expect("pushed lock")
            .get(&dst)
            .copied()
            .unwrap_or_default()
    }
}

impl ChildEdges for TestEdges {
    fn child_edge_epoch(&self, child: NodeId) -> Option<u64> {
        self.epoch(child)
    }

    fn push_barrier(&self, child: NodeId, _frame: Bytes) -> Result<(), EdgeUnavailable> {
        if self.is_live(child) {
            Ok(())
        } else {
            Err(EdgeUnavailable)
        }
    }

    fn push_tbp_symbol(
        &self,
        child: NodeId,
        _session_id: SessionId,
        _frame: Bytes,
    ) -> Result<bool, EdgeUnavailable> {
        if !self.is_live(child) {
            return Err(EdgeUnavailable);
        }
        let mut pushed = self.pushed.lock().expect("pushed lock");
        let count = pushed.entry(child).or_default();
        *count += 1;
        Ok(*count >= self.cap.load(Ordering::Relaxed))
    }
}

impl TbpEdgeLoad for TestEdges {
    fn live_data_edges(&self) -> Vec<NodeId> {
        self.live.lock().expect("live lock").clone()
    }

    fn queue_symbols(&self, dst: NodeId, _frame_bytes: usize) -> Option<u32> {
        if !self.is_live(dst) {
            return None;
        }
        Some(
            self.queues
                .lock()
                .expect("queues lock")
                .get(&dst)
                .copied()
                .unwrap_or_default(),
        )
    }

    fn edge_epoch(&self, dst: NodeId) -> Option<u64> {
        self.epoch(dst)
    }

    fn inbound_symbols(&self, src: NodeId, _frame_bytes: usize) -> Option<u32> {
        self.is_live(src).then(|| {
            self.inbound
                .lock()
                .expect("inbound lock")
                .get(&src)
                .copied()
                .unwrap_or_default()
        })
    }
}

impl TbpSourceEdges for TestEdges {
    fn push_tbp_symbol(
        &self,
        dst: NodeId,
        session_id: SessionId,
        frame: Bytes,
    ) -> Result<bool, EdgeUnavailable> {
        ChildEdges::push_tbp_symbol(self, dst, session_id, frame)
    }

    fn push_barrier(&self, dst: NodeId, frame: Bytes) -> Result<(), EdgeUnavailable> {
        ChildEdges::push_barrier(self, dst, frame)
    }

    fn queue_symbols(&self, dst: NodeId, frame_bytes: usize) -> Option<u32> {
        TbpEdgeLoad::queue_symbols(self, dst, frame_bytes)
    }

    fn below_cap_notified(&self, dst: NodeId) -> Option<BelowCapFuture> {
        self.is_live(dst)
            .then(|| Box::pin(std::future::ready(())) as _)
    }

    fn below_level_notified(&self, dst: NodeId, _level: u64) -> Option<BelowCapFuture> {
        self.below_cap_notified(dst)
    }

    fn edge_epoch(&self, dst: NodeId) -> Option<u64> {
        self.epoch(dst)
    }
}

/// Node services backed by the given doubles and a fresh registry.
pub(crate) fn test_services(
    local_node_id: NodeId,
    control: Arc<RecordingControl>,
    edges: Arc<TestEdges>,
) -> TbpNodeServices {
    TbpNodeServices {
        local_node_id,
        registry: Arc::new(LosslessFastPathRegistry::new()),
        control,
        source_edges: Arc::clone(&edges) as Arc<dyn TbpSourceEdges>,
        edges,
    }
}

/// Shape of a TBP test manifest.
#[derive(Clone, Debug)]
pub(crate) struct ManifestSpec {
    pub(crate) total_bytes: u64,
    pub(crate) block_size: u32,
    pub(crate) symbols_per_block: u32,
    pub(crate) tree_ids: Vec<u16>,
    pub(crate) tree_mode: TbpTreeMode,
    pub(crate) overlay: Vec<u32>,
    pub(crate) receivers: Vec<u32>,
    pub(crate) directed_edges: Vec<(u32, u32)>,
    pub(crate) family_trees: Vec<(u16, Vec<(u32, u32)>)>,
}

impl ManifestSpec {
    /// Family manifest with one tree `0: 1 -> 2 -> {3, 4}` over overlay `1..=5`
    /// (receivers 2, 3, 4; node 5 is a relay-only overlay node).
    pub(crate) fn family(total_bytes: u64, block_size: u32, symbols_per_block: u32) -> Self {
        Self {
            total_bytes,
            block_size,
            symbols_per_block,
            tree_ids: vec![0],
            tree_mode: TbpTreeMode::Family,
            overlay: vec![1, 2, 3, 4, 5],
            receivers: vec![2, 3, 4],
            directed_edges: vec![(1, 2), (2, 3), (2, 4), (2, 5), (5, 3)],
            family_trees: vec![(0, vec![(1, 2), (2, 3), (2, 4)])],
        }
    }

    pub(crate) fn build(&self) -> LosslessSessionManifest {
        let total_blocks =
            LosslessSessionManifest::total_blocks_for(self.total_bytes, self.block_size)
                .expect("valid block size");
        let manifest = LosslessSessionManifest {
            block_size: self.block_size,
            total_bytes: self.total_bytes,
            total_blocks,
            mode: LosslessSessionMode::Fec(LosslessSessionFecMode::new_raptorq(
                self.symbols_per_block,
                self.tree_ids.clone(),
            )),
            tbp: Some(LosslessSessionTbpExt {
                tree_mode: self.tree_mode,
                overlay_node_ids: self.overlay.clone(),
                receiver_ids: self.receivers.clone(),
                directed_edges: self.directed_edges.clone(),
                family_trees: self
                    .family_trees
                    .iter()
                    .map(|(tree_id, edges)| TbpTreeEdges {
                        tree_id: *tree_id,
                        edges: edges.clone(),
                    })
                    .collect(),
            }),
        };
        manifest.validate().expect("test manifest must validate");
        manifest
    }
}

/// Control frame as delivered by the control-socket reader (peer = the source).
pub(crate) fn control_frame(
    session_id: SessionId,
    control: &LosslessSessionControl,
) -> InboundFrame {
    InboundFrame {
        bytes: lossless_session::encode_control(session_id, control).into(),
        peer_id: Some(SOURCE_NODE),
    }
}

/// One framed data symbol: `[u32 BE len][BlockSymbol frame]`, the payload range inside it, and
/// the decoded symbol header.
pub(crate) struct FramedSymbol {
    pub(crate) framed: Bytes,
    pub(crate) payload_range: Range<usize>,
    pub(crate) symbol: LosslessSessionBlockSymbol,
}

pub(crate) fn framed_symbol(
    session_id: SessionId,
    block_id: u64,
    symbol_id: u32,
    tree_id: u16,
    generation: u16,
    payload: &[u8],
) -> FramedSymbol {
    let frame = lossless_session::encode_block_symbol_with_generation(
        session_id, block_id, symbol_id, tree_id, generation, payload,
    );
    let mut framed = BytesMut::with_capacity(4 + frame.len());
    framed.put_u32(frame.len() as u32);
    framed.put_slice(&frame);
    let framed = framed.freeze();
    let (_, symbol, decoded_payload) =
        lossless_session::decode_block_symbol(&framed[4..]).expect("symbol frame decodes");
    let payload_start = framed.len() - decoded_payload.len();
    FramedSymbol {
        payload_range: payload_start..framed.len(),
        framed,
        symbol,
    }
}

/// Systematic source symbols (ESI `0..K`) of every block of the synthetic object.
pub(crate) fn synthetic_source_symbols(
    total_bytes: u64,
    block_size: usize,
    symbols_per_block: usize,
) -> Vec<(u64, u32, Vec<u8>)> {
    let symbol_size = block_size.div_ceil(symbols_per_block);
    let total_blocks = total_bytes.div_ceil(block_size as u64);
    let mut out = Vec::new();
    for block_id in 0..total_blocks {
        let mut padded = vec![0u8; symbols_per_block * symbol_size];
        let offset = block_id * block_size as u64;
        let block_len = (total_bytes - offset).min(block_size as u64) as usize;
        fill_synthetic_payload(offset, total_bytes, &mut padded[..block_len]);
        for esi in 0..symbols_per_block {
            out.push((
                block_id,
                esi as u32,
                padded[esi * symbol_size..(esi + 1) * symbol_size].to_vec(),
            ));
        }
    }
    out
}

/// Receive the next recorded control frame (2 s timeout).
pub(crate) async fn next_control(rx: &mut mpsc::UnboundedReceiver<SentControl>) -> SentControl {
    tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timed out waiting for a TBP control frame")
        .expect("control recorder closed")
}

/// Receive the next recorded control frame that is not a `TbpReport`.
pub(crate) async fn next_non_report(rx: &mut mpsc::UnboundedReceiver<SentControl>) -> SentControl {
    loop {
        let sent = next_control(rx).await;
        if !matches!(sent.control, LosslessSessionControl::TbpReport { .. }) {
            return sent;
        }
    }
}

/// Tiny deterministic PRNG for interleaving stress tests.
pub(crate) struct XorShift(pub(crate) u64);

impl XorShift {
    pub(crate) fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    pub(crate) fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound.max(1)
    }
}
