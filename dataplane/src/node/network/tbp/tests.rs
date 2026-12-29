use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

use nextmini_messages::RouteForwardingMode;
use nextmini_messages::lossless_session::LosslessSessionControl;

use super::links::read_frame;
use super::*;
use crate::node::config::LosslessTbpParams;
use crate::node::network::edge::run_data_edge_writer;
use crate::node::network::scope::TransportScope;
use crate::node::session::api::LosslessRuntimeHandle;
use crate::node::session::fast_path::length_prefixed;
use crate::node::session::receiver::tbp::{
    TbpReceiverSinks, TbpSessionConfig, TbpSessionRole, TbpSessionStats, run_tbp_session,
};
use crate::node::session::runtime::ReceiverProgress;
use crate::node::session::tbp_test_support::{
    ManifestSpec, control_frame, synthetic_source_symbols,
};

const SESSION: SessionId = 0x7B9_0100;

fn node(node_id: NodeId) -> Arc<TbpNodeContext> {
    let mut config = LocalConfig {
        node_id,
        ..Default::default()
    };
    config.lossless_runtime_config.tbp.enabled = true;
    Arc::new(TbpNodeContext::new(&config))
}

fn edge(
    ctx: &TbpNodeContext,
    remote: NodeId,
    scope: TransportScope,
    cap: u64,
) -> EdgeTransportHandle {
    let edge = EdgeTransportHandle::new(remote, scope, cap);
    ctx.edges.register(edge.clone());
    edge
}

fn unicast(route_id: usize, src: NodeId, dst: NodeId, hops: Vec<NodeId>) -> RoutingTableEntry {
    RoutingTableEntry {
        route_id,
        next_hops: hops,
        src_node_id: src,
        dst_node_id: dst,
        forward_mode: RouteForwardingMode::Unicast,
    }
}

fn control_from(src: NodeId, dst: NodeId, hops: u8, control: &LosslessSessionControl) -> Bytes {
    let header = Header {
        kind: CONTROL,
        path: 0,
        hops,
        source: src as u32,
        destination: dst as u32,
        label: SESSION,
    };
    control_record(header, &lossless_session::encode_control(SESSION, control))
}

fn symbol(session_id: SessionId, block_id: u64, esi: u32, payload: &[u8]) -> Bytes {
    tree_symbol(session_id, block_id, esi, 0, payload)
}

fn tree_symbol(
    session_id: SessionId,
    block_id: u64,
    esi: u32,
    tree_id: u16,
    payload: &[u8],
) -> Bytes {
    length_prefixed(&lossless_session::encode_block_symbol_with_generation(
        session_id, block_id, esi, tree_id, 0, payload,
    ))
}

fn generated_symbol(tree_id: u16, generation: u16, esi: u32) -> Bytes {
    length_prefixed(&lossless_session::encode_block_symbol_with_generation(
        SESSION,
        0,
        esi,
        tree_id,
        generation,
        &[esi as u8; 16],
    ))
}

fn descriptor(
    session_id: SessionId,
    tree_id: u16,
    generation: u16,
    edges: Vec<(u32, u32)>,
) -> Bytes {
    length_prefixed(&lossless_session::encode_control(
        session_id,
        &LosslessSessionControl::TreeDescriptor {
            tree_id,
            generation,
            edges,
        },
    ))
}

/// Registers a TBP-Generated fast path for `SESSION` on the context's node (slots 0..=3,
/// receivers 2, 3, 4, overlay edges (1,2) (2,3) (2,4) (2,5) (5,3), source 1).
fn register_generated(ctx: &TbpNodeContext) -> Arc<SessionFastPath> {
    let mut spec = ManifestSpec::family(256, 64, 4);
    spec.tree_mode = lossless_session::TbpTreeMode::Generated;
    spec.tree_ids = vec![0, 1, 2, 3];
    spec.family_trees.clear();
    let fast_path =
        SessionFastPath::from_manifest(SESSION, ctx.local_node_id(), false, &spec.build(), 8, None)
            .expect("generated fast path")
            .with_source_node(1);
    ctx.registry().register_once(SESSION, move || fast_path).0
}

/// Registers a relay fast path for `SESSION` on node 2 (Family tree `0: 1 -> 2 -> {3, 4}`,
/// 256-byte object of 64-byte blocks, 16-byte symbols).
fn register_relay(ctx: &TbpNodeContext) -> Arc<SessionFastPath> {
    let manifest = ManifestSpec::family(256, 64, 4).build();
    let fast_path =
        SessionFastPath::from_manifest(SESSION, ctx.local_node_id(), false, &manifest, 8, None)
            .expect("relay fast path");
    ctx.registry().register_once(SESSION, move || fast_path).0
}

#[tokio::test]
async fn data_edges_push_symbols_and_signal_the_fifo_cap() {
    let ctx = node(1);
    let child = edge(&ctx, 3, TransportScope::TbpData, 2);
    let edges = ctx.data_edges().as_ref();

    assert!(ChildEdges::child_edge_epoch(edges, 3).is_some());
    assert!(ChildEdges::child_edge_epoch(edges, 9).is_none());
    assert_eq!(
        ChildEdges::push_tbp_symbol(edges, 3, SESSION, Bytes::from_static(b"a")),
        Ok(false)
    );
    assert_eq!(
        ChildEdges::push_tbp_symbol(edges, 3, SESSION, Bytes::from_static(b"b")),
        Ok(true),
        "queued == cap after the push signals the cap"
    );
    assert_eq!(child.queue_lengths(), (0, 2), "(barrier, tbp)");
    assert_eq!(
        ChildEdges::push_tbp_symbol(edges, 9, SESSION, Bytes::from_static(b"c")),
        Err(EdgeUnavailable)
    );

    child.abort();
    assert!(ChildEdges::child_edge_epoch(edges, 3).is_none());
    assert_eq!(
        ChildEdges::push_tbp_symbol(edges, 3, SESSION, Bytes::from_static(b"d")),
        Err(EdgeUnavailable)
    );
}

#[tokio::test]
async fn source_edges_push_sample_and_wait_below_the_cap() {
    let ctx = node(1);
    let first_hop = edge(&ctx, 2, TransportScope::TbpData, 2);
    let services = ctx.services();
    let source = services.source_edges.as_ref();

    assert!(source.edge_epoch(2).is_some() && source.edge_epoch(9).is_none());
    assert_eq!(source.queue_symbols(2, 1100), Some(0));
    assert!(source.below_cap_notified(9).is_none(), "no edge, no waiter");
    // below the cap at call time: already resolved
    timeout(
        Duration::from_millis(50),
        source.below_cap_notified(2).expect("edge"),
    )
    .await
    .expect("an edge below its cap is ready immediately");

    assert_eq!(
        source.push_tbp_symbol(2, SESSION, Bytes::from_static(b"a")),
        Ok(false)
    );
    assert_eq!(
        source.push_tbp_symbol(2, SESSION, Bytes::from_static(b"b")),
        Ok(true)
    );
    assert_eq!(source.queue_symbols(2, 1100), Some(2));
    source
        .push_barrier(2, Bytes::from_static(b"descriptor"))
        .expect("barrier push");
    assert_eq!(first_hop.queue_lengths(), (1, 2), "(barrier, tbp)");
    assert_eq!(source.push_barrier(9, Bytes::new()), Err(EdgeUnavailable));

    // at the cap: the waiter stays pending until the writer drains the edge
    let waiter = tokio::spawn(source.below_cap_notified(2).expect("edge"));
    sleep(Duration::from_millis(30)).await;
    assert!(
        !waiter.is_finished(),
        "an edge at its cap keeps the source waiting"
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (client, accepted) = tokio::join!(
        TcpStream::connect(listener.local_addr().expect("addr")),
        listener.accept()
    );
    let (_read_half, write_half) = client.expect("connect").into_split();
    let _peer = accepted.expect("accept");
    tokio::spawn(run_data_edge_writer(write_half, first_hop.clone()));
    timeout(Duration::from_secs(1), waiter)
        .await
        .expect("draining below the cap releases the source")
        .expect("waiter task");

    // a closed edge releases waiters too
    let closing = edge(&ctx, 4, TransportScope::TbpData, 1);
    assert_eq!(
        source.push_tbp_symbol(4, SESSION, Bytes::from_static(b"x")),
        Ok(true)
    );
    let waiter = tokio::spawn(source.below_cap_notified(4).expect("edge"));
    sleep(Duration::from_millis(10)).await;
    assert!(!waiter.is_finished());
    closing.abort();
    timeout(Duration::from_secs(1), waiter)
        .await
        .expect("closing the edge releases the source")
        .expect("waiter task");
    assert!(
        source.edge_epoch(4).is_none(),
        "a closed edge has no identity"
    );
}

#[tokio::test]
async fn edge_identity_changes_on_reconnect_and_vanishes_on_close() {
    let ctx = node(1);
    let services = ctx.services();
    let first = edge(&ctx, 2, TransportScope::TbpData, 64);
    let before = services.source_edges.edge_epoch(2).expect("live edge");
    assert_eq!(services.edges.edge_epoch(2), Some(before));
    // a reconnect registers a new edge for the same neighbor (the old one is aborted)
    let replacement = edge(&ctx, 2, TransportScope::TbpData, 64);
    assert!(first.is_closed());
    let after = services
        .source_edges
        .edge_epoch(2)
        .expect("replacement edge");
    assert_ne!(before, after);
    replacement.abort();
    assert_eq!(services.source_edges.edge_epoch(2), None);
    assert_eq!(services.edges.edge_epoch(2), None);
}

#[tokio::test]
async fn edge_load_reports_live_edges_including_idle_ones() {
    let ctx = node(1);
    let busy = edge(&ctx, 5, TransportScope::TbpData, 64);
    let _idle = edge(&ctx, 3, TransportScope::TbpData, 64);
    let closed = edge(&ctx, 4, TransportScope::TbpData, 64);
    let _control_only = edge(&ctx, 6, TransportScope::TbpControl, 64);
    for _ in 0..3 {
        busy.push_tbp_symbol(SESSION, Bytes::from_static(b"x"))
            .expect("queue symbol");
    }
    closed.abort();

    let load: &dyn TbpEdgeLoad = ctx.data_edges().as_ref();
    assert_eq!(load.live_data_edges(), vec![3, 5]);
    assert_eq!(
        load.queue_symbols(3, 1100),
        Some(0),
        "idle edges report zero"
    );
    assert_eq!(load.queue_symbols(5, 1100), Some(3));
    assert_eq!(
        load.queue_symbols(4, 1100),
        None,
        "closed edges are not live"
    );
    assert_eq!(
        load.queue_symbols(6, 1100),
        None,
        "control edges carry no data"
    );
}

#[test]
fn unicast_next_hops_prefer_local_routes_and_skip_multicast_and_local_delivery() {
    let mut multicast = unicast(9, 1, 8, vec![2, 4]);
    multicast.forward_mode = RouteForwardingMode::Multicast;
    let routes = vec![
        // transit entry first, then the route originating locally: the local one wins
        unicast(30, 5, 3, vec![4]),
        unicast(40, 1, 3, vec![2]),
        // two transit routes to 6: lowest route id wins
        unicast(12, 7, 6, vec![5]),
        unicast(11, 9, 6, vec![4]),
        // local delivery and invalid hops are skipped
        unicast(50, 2, 1, vec![1]),
        unicast(51, 1, 7, vec![INVALID]),
        multicast,
    ];
    let next_hops = unicast_next_hops(1, &routes);
    assert_eq!(next_hops.get(&3), Some(&2));
    assert_eq!(next_hops.get(&6), Some(&4));
    assert_eq!(next_hops.len(), 2, "{next_hops:?}");
}

#[tokio::test]
async fn next_hop_prefers_direct_neighbors_then_routes_then_learned_reverse_hops() {
    let ctx = node(1);
    let plane = ctx.control_plane();
    let to_2 = edge(&ctx, 2, TransportScope::TbpControl, 64);
    let _to_4 = edge(&ctx, 4, TransportScope::TbpControl, 64);
    // a data edge alone never carries control
    let _data_to_7 = edge(&ctx, 7, TransportScope::TbpData, 64);
    plane.install_unicast_routes(&[
        unicast(1, 1, 3, vec![2]),
        unicast(2, 1, 4, vec![2]),
        unicast(3, 1, 6, vec![5]),
    ]);

    assert_eq!(
        plane.next_hop(3),
        Ok(2),
        "multi-hop via the routed next hop"
    );
    assert_eq!(
        plane.next_hop(4),
        Ok(4),
        "a direct control neighbor wins over an installed route"
    );
    assert_eq!(
        plane.next_hop(6),
        Err(ControlSendError::NoRoute { dst_node: 6 })
    );
    assert_eq!(
        plane.next_hop(7),
        Err(ControlSendError::NoRoute { dst_node: 7 })
    );
    assert_eq!(
        plane.next_hop(1),
        Err(ControlSendError::NoRoute { dst_node: 1 })
    );
    assert!(plane.has_route(3) && plane.has_route(4) && !plane.has_route(6));

    // without routes, a learned reverse hop reaches a non-adjacent origin
    plane.install_unicast_routes(&[]);
    assert_eq!(
        plane.next_hop(3),
        Err(ControlSendError::NoRoute { dst_node: 3 })
    );
    plane.learn_reverse_hop(3, 4);
    assert_eq!(plane.next_hop(3), Ok(4));
    // refreshed by the latest frame
    plane.learn_reverse_hop(3, 2);
    assert_eq!(plane.next_hop(3), Ok(2));
    plane.learn_reverse_hop(1, 2);
    assert_eq!(
        plane.learned_reverse_hop(1),
        None,
        "the local node is never learned"
    );

    // a closed next-hop edge is reported as such, and the route is gone
    to_2.abort();
    assert_eq!(
        plane.next_hop(3),
        Err(ControlSendError::EdgeClosed { dst_node: 3 })
    );
    assert!(!plane.has_route(3));
}

#[tokio::test]
async fn learned_reverse_hops_are_bounded() {
    let ctx = node(1);
    let plane = ctx.control_plane();
    for origin in 2..2 + MAX_LEARNED_REVERSE_HOPS + 10 {
        plane.learn_reverse_hop(origin, 9);
    }
    assert_eq!(
        plane.reverse_hops.lock().expect("reverse hops").len(),
        MAX_LEARNED_REVERSE_HOPS
    );
    assert_eq!(
        plane.learned_reverse_hop(2),
        None,
        "the stalest entries are evicted"
    );
    assert_eq!(
        plane.learned_reverse_hop(1 + MAX_LEARNED_REVERSE_HOPS + 10),
        Some(9)
    );
}

#[tokio::test]
async fn transit_records_lose_one_hop_and_die_at_the_last() {
    let ctx = node(2);
    let to_3 = edge(&ctx, 3, TransportScope::TbpControl, 64);
    let mut reader = TbpControlReader::new(Arc::clone(&ctx), 1);
    let ready = LosslessSessionControl::Ready;

    reader.on_record(control_from(1, 3, 64, &ready));
    reader.on_record(control_from(1, 3, 2, &ready));
    assert_eq!(
        to_3.take_barrier_frames(),
        [
            control_from(1, 3, 63, &ready),
            control_from(1, 3, 1, &ready)
        ]
    );

    reader.on_record(control_from(1, 3, 1, &ready));
    reader.on_record(control_from(1, 3, 0, &ready));
    assert!(to_3.take_barrier_frames().is_empty());
    assert_eq!(ctx.stats().control_forwarded.load(Ordering::Relaxed), 2);
    assert_eq!(ctx.stats().control_dropped.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn control_loops_between_inconsistent_routes_terminate() {
    // nodes 1 and 2 each route node 9 via the other: the record ping-pongs until its hops run out
    let (ctx_1, ctx_2) = (node(1), node(2));
    let edge_1_to_2 = edge(&ctx_1, 2, TransportScope::TbpControl, 1024);
    let edge_2_to_1 = edge(&ctx_2, 1, TransportScope::TbpControl, 1024);
    ctx_1.install_unicast_routes(&[unicast(1, 1, 9, vec![2])]);
    ctx_2.install_unicast_routes(&[unicast(1, 2, 9, vec![1])]);
    let mut reader_1 = TbpControlReader::new(Arc::clone(&ctx_1), 2);
    let mut reader_2 = TbpControlReader::new(Arc::clone(&ctx_2), 1);

    let mut in_flight = Some(control_from(5, 9, 64, &LosslessSessionControl::Ready));
    let mut hops = 0;
    while let Some(record) = in_flight.take() {
        let (reader, outbound) = if hops % 2 == 0 {
            (&mut reader_1, &edge_1_to_2)
        } else {
            (&mut reader_2, &edge_2_to_1)
        };
        reader.on_record(record);
        hops += 1;
        in_flight = outbound.take_barrier_frames().pop();
        assert!(hops <= 64, "the loop must end within the initial hop limit");
    }
    assert_eq!(hops, 64, "63 forwards, then the record dies");
}

#[tokio::test]
async fn send_control_wraps_frames_for_the_next_hop_control_edge() {
    let ctx = node(1);
    let plane = ctx.control_plane();
    let to_2 = edge(&ctx, 2, TransportScope::TbpControl, 64);
    plane.install_unicast_routes(&[unicast(1, 1, 3, vec![2])]);
    let report = LosslessSessionControl::TbpReport {
        report_seq: 4,
        node_mono_ns: 99,
        receiver: true,
        object_complete: false,
        edges: vec![(2, 0)],
        trees: vec![(0, 12)],
        in_edges: vec![],
    };

    plane
        .send_control(SESSION, 3, &report)
        .expect("routed via node 2");
    let frames = to_2.take_barrier_frames();
    assert_eq!(frames.len(), 1);
    let frame = &frames[0];
    assert_eq!(*frame, control_from(1, 3, MAX_HOPS, &report));

    assert_eq!(
        plane.send_control(SESSION, 9, &LosslessSessionControl::Ready),
        Err(ControlSendError::NoRoute { dst_node: 9 })
    );
    assert_eq!(
        plane.send_control(SESSION, 1, &LosslessSessionControl::Ready),
        Err(ControlSendError::NoRoute { dst_node: 1 }),
        "control never loops back to the local node"
    );

    // an oversized frame fails cleanly instead of panicking in the encoder
    let oversized = LosslessSessionControl::TbpReport {
        report_seq: 5,
        node_mono_ns: 0,
        receiver: true,
        object_complete: false,
        edges: (0..20_000).map(|dst| (dst, 0)).collect(),
        trees: Vec::new(),
        in_edges: vec![],
    };
    assert_eq!(
        plane.send_control(SESSION, 3, &oversized),
        Err(ControlSendError::InvalidFrame { dst_node: 3 })
    );
    assert!(to_2.take_barrier_frames().is_empty());
}

#[tokio::test]
async fn control_reader_delivers_local_frames_and_forwards_the_rest() {
    let ctx = node(2);
    let (runtime, mut delivered) = LosslessRuntimeHandle::delivery_capture_for_test();
    ctx.connect_runtime(runtime);
    let to_3 = edge(&ctx, 3, TransportScope::TbpControl, 64);
    let _to_1 = edge(&ctx, 1, TransportScope::TbpControl, 64);
    ctx.install_unicast_routes(&[unicast(1, 2, 5, vec![3])]);
    let mut reader = TbpControlReader::new(Arc::clone(&ctx), 1);
    let ready = LosslessSessionControl::Ready;

    // addressed to this node: delivered to the runtime with the origin as peer
    reader.on_record(control_from(1, 2, 64, &ready));
    let (session, frame) = timeout(Duration::from_secs(1), delivered.recv())
        .await
        .expect("local delivery")
        .expect("capture open");
    assert_eq!(session, SESSION);
    assert_eq!(frame.peer_id, Some(1));
    assert_eq!(
        frame.bytes.as_ref(),
        lossless_session::encode_control(SESSION, &LosslessSessionControl::Ready).as_slice()
    );

    // addressed to node 5: the same record, one hop lower, goes to the routed next hop
    let end = LosslessSessionControl::SessionEnd {
        ctrl_seq: 1,
        flags: 0,
    };
    reader.on_record(control_from(4, 5, 64, &end));
    assert_eq!(to_3.take_barrier_frames(), [control_from(4, 5, 63, &end)]);

    // no route, or not a control record: dropped and counted
    reader.on_record(control_from(1, 6, 64, &ready));
    reader.on_record(symbol(SESSION, 0, 0, &[1; 16]));

    let stats = ctx.stats();
    assert_eq!(stats.control_delivered.load(Ordering::Relaxed), 1);
    assert_eq!(stats.control_forwarded.load(Ordering::Relaxed), 1);
    assert_eq!(stats.control_dropped.load(Ordering::Relaxed), 2);
    assert!(delivered.try_recv().is_err());
    // every frame taught the reader the reverse hop towards its origin
    assert_eq!(ctx.control_plane().learned_reverse_hop(4), Some(1));
}

/// A backed-up runtime never stalls transit forwarding, and local frames keep their order.
#[tokio::test]
async fn local_delivery_never_blocks_the_control_reader() {
    let ctx = node(2);
    let (stalled, _guard) = LosslessRuntimeHandle::stalled_for_test();
    ctx.connect_runtime(stalled);
    let to_3 = edge(&ctx, 3, TransportScope::TbpControl, 1024);
    let mut reader = TbpControlReader::new(Arc::clone(&ctx), 1);
    timeout(Duration::from_millis(500), async {
        for seq in 0..32 {
            let report = LosslessSessionControl::SessionEnd {
                ctrl_seq: seq,
                flags: 0,
            };
            reader.on_record(control_from(1, 2, 64, &report));
        }
        reader.on_record(control_from(1, 3, 64, &LosslessSessionControl::Ready));
    })
    .await
    .expect("local delivery must not block the reader");
    assert_eq!(
        to_3.take_barrier_frames().len(),
        1,
        "transit frame forwarded"
    );
    assert_eq!(ctx.stats().control_delivered.load(Ordering::Relaxed), 32);

    // with a draining runtime the queued frames arrive in order
    let (runtime, mut delivered) = LosslessRuntimeHandle::delivery_capture_for_test();
    ctx.connect_runtime(runtime);
    let mut reader = TbpControlReader::new(Arc::clone(&ctx), 1);
    for seq in 0..32 {
        let report = LosslessSessionControl::SessionEnd {
            ctrl_seq: seq,
            flags: 0,
        };
        reader.on_record(control_from(1, 2, 64, &report));
    }
    for expected in 0..32 {
        let (_, frame) = timeout(Duration::from_secs(1), delivered.recv())
            .await
            .expect("delivery")
            .expect("capture open");
        let (_, control) = lossless_session::decode_control(&frame.bytes).expect("control");
        assert_eq!(
            control,
            LosslessSessionControl::SessionEnd {
                ctrl_seq: expected,
                flags: 0
            }
        );
    }
}

#[tokio::test]
async fn data_reader_forwards_identical_frames_and_waits_below_a_capped_child() {
    let ctx = node(2);
    let fast_path = register_relay(&ctx);
    let capped = edge(&ctx, 3, TransportScope::TbpData, 1);
    let open = edge(&ctx, 4, TransportScope::TbpData, 64);
    let mut reader = TbpDataReader::new(Arc::clone(&ctx), 1);

    let frame = symbol(SESSION, 1, 2, &[7u8; 16]);
    let expected = frame.clone();
    let task = tokio::spawn(async move {
        reader.on_frame(frame).await;
        reader
    });
    sleep(Duration::from_millis(50)).await;
    assert!(
        !task.is_finished(),
        "the reader waits while the child edge is at its cap"
    );
    assert_eq!(open.take_barrier_frames(), Vec::<Bytes>::new());
    assert_eq!(open.queue_lengths(), (0, 1));
    assert_eq!(fast_path.rx_tree_count(0), 1);

    // a writer drains the capped edge; the reader resumes and the child got the same bytes
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (client, accepted) = tokio::join!(
        TcpStream::connect(listener.local_addr().expect("addr")),
        listener.accept()
    );
    let (_read_half, write_half) = client.expect("connect").into_split();
    let (mut peer, _) = accepted.expect("accept");
    tokio::spawn(run_data_edge_writer(write_half, capped.clone()));
    let _reader = timeout(Duration::from_secs(1), task)
        .await
        .expect("the reader resumes once the child edge drains below its cap")
        .expect("reader task");
    let received = timeout(Duration::from_secs(1), read_frame(&mut peer))
        .await
        .expect("forwarded frame")
        .expect("intact frame");
    assert_eq!(received, expected);
    assert_eq!(ctx.stats().symbols_accepted.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn data_reader_drops_what_no_live_session_accepts() {
    let ctx = node(2);
    let fast_path = register_relay(&ctx);
    let child = edge(&ctx, 3, TransportScope::TbpData, 64);
    let _child4 = edge(&ctx, 4, TransportScope::TbpData, 64);
    let mut reader = TbpDataReader::new(Arc::clone(&ctx), 1);

    // a TreeDescriptor or symbol of an unknown session
    reader
        .on_frame(descriptor(SESSION + 9, 0, 1, vec![(1, 2)]))
        .await;
    reader.on_frame(symbol(SESSION + 9, 0, 0, &[1u8; 16])).await;
    assert_eq!(ctx.stats().descriptors_dropped.load(Ordering::Relaxed), 1);

    // frames that never travel on a data connection
    reader.on_frame(length_prefixed(b"noise")).await;
    let ready = lossless_session::encode_control(SESSION, &LosslessSessionControl::Ready);
    reader.on_frame(length_prefixed(&ready)).await;
    assert_eq!(reader.drops.count, 2);
    assert_eq!(fast_path.fault_reason(), None);

    // an out-of-range block is rejected by the fast path and never forwarded
    reader.on_frame(symbol(SESSION, 99, 0, &[1u8; 16])).await;
    assert!(fast_path.is_faulted());
    assert_eq!(ctx.stats().symbols_rejected.load(Ordering::Relaxed), 1);
    assert_eq!(fast_path.rx_rejected_frames.load(Ordering::Relaxed), 1);
    assert_eq!(child.queue_lengths(), (0, 0));

    // late frames of an ended session are dropped silently
    ctx.registry().unregister(SESSION);
    reader.on_frame(symbol(SESSION, 0, 0, &[1u8; 16])).await;
    assert_eq!(ctx.registry().tombstone_drops(), 1);
}

/// A symbol cut short is malformed: the session faults and nothing is forwarded.
#[tokio::test]
async fn data_reader_faults_on_malformed_symbols() {
    let ctx = node(2);
    let fast_path = register_relay(&ctx);
    let child = edge(&ctx, 3, TransportScope::TbpData, 64);
    let mut reader = TbpDataReader::new(Arc::clone(&ctx), 1);
    let whole = symbol(SESSION, 0, 0, &[1u8; 16]);
    reader
        .on_frame(length_prefixed(&whole[TBP_LEN_BYTES..whole.len() - 1]))
        .await;
    assert_eq!(
        fast_path.fault_reason(),
        Some(TbpFaultReason::MalformedFrame)
    );
    assert_eq!(child.queue_lengths(), (0, 0));
}

/// The synchronous `TreeDescriptor` intercept: the reader installs the plan, pushes the very
/// same framed bytes onto the barrier queue of each local child (and no other edge) before it
/// reads the next frame, so the generation's symbols follow it on every child edge.
#[tokio::test]
async fn data_reader_installs_descriptors_and_relays_them_ahead_of_symbols() {
    let ctx = node(2);
    let fast_path = register_generated(&ctx);
    let child3 = edge(&ctx, 3, TransportScope::TbpData, 64);
    let child4 = edge(&ctx, 4, TransportScope::TbpData, 64);
    let other = edge(&ctx, 5, TransportScope::TbpData, 64);
    let mut reader = TbpDataReader::new(Arc::clone(&ctx), 1);

    let expected = descriptor(SESSION, 1, 1, vec![(1, 2), (2, 3), (2, 4)]);
    reader.on_frame(expected.clone()).await;
    let plan = fast_path.tree_plan(1).expect("installed plan");
    assert_eq!(
        (plan.generation, plan.children.as_slice()),
        (1, &[3, 4][..])
    );
    assert_eq!(child3.take_barrier_frames(), vec![expected.clone()]);
    assert_eq!(child4.take_barrier_frames(), vec![expected]);
    assert_eq!(other.queue_lengths(), (0, 0), "not a child of node 2");
    assert_eq!(ctx.stats().descriptors_installed.load(Ordering::Relaxed), 1);
    assert_eq!(ctx.stats().descriptors_relayed.load(Ordering::Relaxed), 2);

    // the generation's symbols follow on the children's TBP queues
    reader.on_frame(generated_symbol(1, 1, 0)).await;
    assert_eq!(child3.queue_lengths(), (0, 1));
    assert_eq!(child4.queue_lengths(), (0, 1));
    assert_eq!(other.queue_lengths(), (0, 0));
    assert_eq!(fast_path.rx_tree_count(1), 1);
    assert_eq!(
        ctx.stats()
            .symbols_before_descriptor
            .load(Ordering::Relaxed),
        0
    );

    // the slot is recycled: generation 2 re-routes through relay 5; generation-1 children
    // get nothing more
    reader
        .on_frame(descriptor(
            SESSION,
            1,
            2,
            vec![(1, 2), (2, 5), (5, 3), (2, 4)],
        ))
        .await;
    assert_eq!(other.take_barrier_frames().len(), 1);
    assert_eq!(child4.take_barrier_frames().len(), 1);
    assert!(child3.take_barrier_frames().is_empty());
    reader.on_frame(generated_symbol(1, 2, 1)).await;
    assert_eq!(other.queue_lengths(), (0, 1));
    assert_eq!(child3.queue_lengths(), (0, 1));
    assert_eq!(child4.queue_lengths(), (0, 2));
    assert_eq!(
        fast_path.rx_tree_count(1),
        2,
        "cumulative across generations"
    );
    assert!(!fast_path.is_faulted());

    // a late generation-1 symbol is rejected and faults the session; nothing is forwarded
    reader.on_frame(generated_symbol(1, 1, 2)).await;
    assert_eq!(
        fast_path.fault_reason(),
        Some(TbpFaultReason::GenerationMismatch)
    );
    assert_eq!(child3.queue_lengths(), (0, 1));
    assert_eq!(other.queue_lengths(), (0, 1));
}

/// A descriptor that fails validation faults the session (`InvalidTreeDescriptor`, reported to
/// the source as Abort) and is neither installed nor relayed; descriptors of unknown or ended
/// sessions are dropped silently.
#[tokio::test]
async fn data_reader_faults_on_bad_descriptors_and_drops_stray_ones() {
    let ctx = node(2);
    let fast_path = register_generated(&ctx);
    let child3 = edge(&ctx, 3, TransportScope::TbpData, 64);
    let _child4 = edge(&ctx, 4, TransportScope::TbpData, 64);
    // the descriptor arrives from neighbor 5, but the tree makes 1 the parent of node 2
    let mut reader = TbpDataReader::new(Arc::clone(&ctx), 5);
    reader
        .on_frame(descriptor(SESSION, 0, 1, vec![(1, 2), (2, 3), (2, 4)]))
        .await;
    assert!(fast_path.tree_plan(0).is_none());
    assert_eq!(
        fast_path.fault_reason(),
        Some(TbpFaultReason::InvalidTreeDescriptor)
    );
    assert!(child3.take_barrier_frames().is_empty());
    assert_eq!(ctx.stats().descriptors_rejected.load(Ordering::Relaxed), 1);
    assert_eq!(ctx.stats().descriptors_installed.load(Ordering::Relaxed), 0);

    // a descriptor cut short is malformed
    let ctx2 = node(2);
    let fast_path2 = register_generated(&ctx2);
    let mut reader2 = TbpDataReader::new(Arc::clone(&ctx2), 1);
    let whole = descriptor(SESSION, 0, 1, vec![(1, 2), (2, 3), (2, 4)]);
    reader2
        .on_frame(length_prefixed(&whole[TBP_LEN_BYTES..whole.len() - 1]))
        .await;
    assert_eq!(
        fast_path2.fault_reason(),
        Some(TbpFaultReason::InvalidTreeDescriptor)
    );

    // descriptors of an unknown session, or of an ended one, are dropped silently
    reader
        .on_frame(descriptor(SESSION + 1, 0, 1, vec![(1, 2)]))
        .await;
    ctx.registry().unregister(SESSION);
    reader
        .on_frame(descriptor(SESSION, 0, 2, vec![(1, 2)]))
        .await;
    assert_eq!(ctx.stats().descriptors_dropped.load(Ordering::Relaxed), 2);
    assert_eq!(ctx.registry().tombstone_drops(), 1);
}

/// A relay forwards the exact frame read off its data socket to every child as
/// refcount bumps of one allocation (zero copies).
#[tokio::test]
async fn data_reader_relays_received_frames_to_every_child_without_copying() {
    let ctx = node(2);
    let fast_path = register_relay(&ctx);
    let children = [
        edge(&ctx, 3, TransportScope::TbpData, 64),
        edge(&ctx, 4, TransportScope::TbpData, 64),
    ];
    let mut reader = TbpDataReader::new(Arc::clone(&ctx), 1);
    let (mut left, mut right) = tokio::io::duplex(64 * 1024);
    for esi in 0..4u32 {
        let frame = symbol(SESSION, 1, esi, &[esi as u8; 16]);
        left.write_all(&frame).await.expect("write frame");
    }

    let mut received = Vec::new();
    for _ in 0..4 {
        let frame = read_frame(&mut right).await.expect("read frame");
        received.push((frame.as_ptr(), frame.len(), frame.to_vec()));
        reader.on_frame(frame).await;
    }
    assert_eq!(fast_path.rx_tree_count(0), 4);
    for child in &children {
        let pushed = child.take_tbp_frames();
        assert_eq!(pushed.len(), received.len());
        for (frame, (ptr, len, bytes)) in pushed.iter().zip(&received) {
            assert_eq!(
                frame.as_ptr(),
                *ptr,
                "the child got the received allocation itself"
            );
            assert_eq!(frame.len(), *len);
            assert_eq!(frame.as_ref(), bytes.as_slice());
        }
    }
}

/// Symbols of many blocks reach a receiver over a framed byte stream on
/// four trees, delivered tree by tree (cross-tree skew), while one block stays incomplete for
/// a long (paused-clock) time. Accepted symbols are copied into compact block arenas and their
/// frames released, so `pinned_rx_bytes` is back to 0 (bound:
/// `2 * incomplete_blocks * block_size`) although the block is still pending.
#[tokio::test(start_paused = true)]
async fn receiver_pins_no_frames_while_a_block_stays_incomplete_under_tree_skew() {
    const TREES: u16 = 4;
    const BLOCKS: u64 = 48;
    const K: usize = 4;
    const SYMBOL: usize = 512;
    const BLOCK_SIZE: usize = K * SYMBOL;
    const HELD: (u64, u32) = (5, 3);
    const SKEW: Duration = Duration::from_secs(5);

    let ctx = node(2);
    let mut spec = ManifestSpec::family(BLOCKS * BLOCK_SIZE as u64, BLOCK_SIZE as u32, K as u32);
    spec.tree_ids = (0..TREES).collect();
    spec.overlay = vec![1, 2];
    spec.receivers = vec![2];
    spec.directed_edges = vec![(1, 2)];
    spec.family_trees = (0..TREES).map(|tree| (tree, vec![(1, 2)])).collect();
    let manifest = spec.build();

    let stats = Arc::new(TbpSessionStats::default());
    let (control_tx, control_rx) = mpsc::channel(8);
    let session = tokio::spawn(run_tbp_session(
        TbpSessionConfig {
            session_id: SESSION,
            local_node_id: 2,
            role: TbpSessionRole::Receiver(TbpReceiverSinks {
                progress: Some(Arc::new(ReceiverProgress::for_synthetic_payload(
                    BLOCKS * BLOCK_SIZE as u64,
                ))),
                ..TbpReceiverSinks::default()
            }),
            params: LosslessTbpParams {
                report_period_s: 3600.0,
                report_m: 1 << 40,
                ..LosslessTbpParams::default()
            },
            peer_report_timeout: Duration::from_secs(3600),
            max_rtt: Duration::ZERO,
            services: ctx.services(),
            stats: Arc::clone(&stats),
            decode_delay: None,
            cancel: tokio_util::sync::CancellationToken::new(),
        },
        control_rx,
    ));
    control_tx
        .send(control_frame(
            SESSION,
            &LosslessSessionControl::Manifest { manifest },
        ))
        .await
        .expect("session inbox");
    let fast_path = loop {
        if let Some(fast_path) = ctx.registry().get(SESSION) {
            break fast_path;
        }
        sleep(Duration::from_millis(1)).await;
    };

    // symbol (b, e) rides tree (b + e) % TREES; trees deliver one after another
    let mut by_tree: Vec<Vec<Bytes>> = (0..TREES).map(|_| Vec::new()).collect();
    let mut held = None;
    for (block_id, esi, payload) in
        synthetic_source_symbols(BLOCKS * BLOCK_SIZE as u64, BLOCK_SIZE, K)
    {
        let tree_id = ((block_id + u64::from(esi)) % u64::from(TREES)) as u16;
        let frame = tree_symbol(SESSION, block_id, esi, tree_id, &payload);
        if (block_id, esi) == HELD {
            held = Some(frame);
        } else {
            by_tree[usize::from(tree_id)].push(frame);
        }
    }
    let sent: Vec<Bytes> = by_tree.into_iter().flatten().collect();
    let (mut left, mut right) = tokio::io::duplex(1 << 20);
    for frame in &sent {
        left.write_all(frame).await.expect("write skewed frame");
    }

    let mut reader = TbpDataReader::new(Arc::clone(&ctx), 1);
    for _ in &sent {
        let frame = read_frame(&mut right).await.expect("read frame");
        reader.on_frame(frame).await;
    }
    // the held block stays incomplete for a long time while the rest drains
    sleep(SKEW).await;
    assert_eq!(stats.decoded_blocks.load(Ordering::Relaxed), BLOCKS - 1);
    assert!(!fast_path.is_block_complete(HELD.0));
    let incomplete_blocks = 1;
    let pinned = fast_path.pinned_rx_bytes.load(Ordering::Relaxed);
    assert!(
        pinned <= 2 * incomplete_blocks * BLOCK_SIZE as u64,
        "pinned_rx_bytes {pinned} exceeds the incomplete-block bound"
    );
    assert_eq!(pinned, 0, "accepted symbols release their network frames");
    assert_eq!(fast_path.queued_decode_bytes.load(Ordering::Relaxed), 0);
    let peak_pinned = stats.peak_pinned_rx_bytes.load(Ordering::Relaxed);
    let peak_queued = stats.peak_queued_decode_bytes.load(Ordering::Relaxed);
    assert!(
        peak_queued >= SYMBOL as u64 && peak_pinned > peak_queued,
        "peaks see queued frames: queued {peak_queued}, pinned {peak_pinned}"
    );
    assert!(peak_pinned <= sent.len() as u64 * (SYMBOL as u64 + 256));

    // the straggler completes the last block
    reader.on_frame(held.expect("held symbol")).await;
    while stats.decoded_blocks.load(Ordering::Relaxed) < BLOCKS {
        sleep(Duration::from_millis(1)).await;
    }
    assert!(fast_path.all_blocks_decoded.load(Ordering::Acquire));
    assert_eq!(fast_path.pinned_rx_bytes.load(Ordering::Relaxed), 0);

    control_tx
        .send(control_frame(
            SESSION,
            &LosslessSessionControl::SessionEnd {
                ctrl_seq: 1,
                flags: 0,
            },
        ))
        .await
        .expect("session inbox");
    timeout(Duration::from_secs(5), session)
        .await
        .expect("session ends")
        .expect("session task");
}

mod links {
    use super::*;
    use crate::node::controller::interface::ControllerInterfaceHandle;
    use crate::node::controller::reporter::ControllerReporterHandle;
    use crate::node::network::tcp::TcpServer;
    use crate::node::processor::ProcessorHandle;

    /// Accepts links on `listener` for a node whose TBP context is `tbp`, if it has one.
    fn serve(listener: TcpListener, config: &LocalConfig, tbp: Option<Arc<TbpNodeContext>>) {
        let (controller, _northbridge) = ControllerInterfaceHandle::test_handle();
        let server = TcpServer::new(
            config.clone(),
            ProcessorHandle::new(config.clone()),
            ControllerReporterHandle::new(controller, 3600),
            tbp,
        );
        tokio::spawn(async move { server.serve(listener).await });
    }

    async fn bind() -> (TcpListener, String) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("address").to_string();
        (listener, addr)
    }

    async fn wait_until(what: &str, condition: impl Fn() -> bool) {
        timeout(Duration::from_secs(3), async {
            while !condition() {
                sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
    }

    /// IDs of the live data and control edges to `peer`.
    fn pair(ctx: &TbpNodeContext, peer: NodeId) -> Option<(u64, u64)> {
        let live = |edge: Option<EdgeTransportHandle>| edge.filter(|edge| !edge.is_closed());
        let data = live(ctx.edges.data_edge(peer))?;
        let control = live(ctx.edges.control_edge(peer))?;
        Some((data.id(), control.id()))
    }

    #[tokio::test]
    async fn a_lost_link_is_dialed_again_and_the_other_one_is_kept() {
        let (a, b) = (node(1), node(2));
        let (listener, addr) = bind().await;
        serve(listener, &b.config, Some(Arc::clone(&b)));
        let mut dialer = TbpDialer::new(Arc::clone(&a));
        dialer.dial(2, addr.clone()).await;
        let first = pair(&a, 2).expect("both links are up after the first attempt");
        wait_until("the acceptor's edges", || pair(&b, 1).is_some()).await;

        // the acceptor's side of the data link breaks
        b.edges.data_edge(1).expect("data edge").abort();
        wait_until("a new data link", || {
            pair(&a, 2).is_some_and(|now| now.0 != first.0) && pair(&b, 1).is_some()
        })
        .await;
        let second = pair(&a, 2).expect("live pair");
        assert_eq!(second.1, first.1, "the control link is kept");

        // taking over the duty to dial keeps links that are up
        dialer.dial(2, addr).await;
        assert_eq!(pair(&a, 2), Some(second));

        // once the peer dials, this node leaves a lost link to it
        dialer.leave_to(2);
        a.edges.control_edge(2).expect("control edge").abort();
        sleep(Duration::from_millis(300)).await;
        assert!(pair(&a, 2).is_none());
        let (listener, addr) = bind().await;
        serve(listener, &a.config, Some(Arc::clone(&a)));
        TbpDialer::new(Arc::clone(&b)).dial(1, addr).await;
        wait_until("the peer's dial", || {
            pair(&a, 2).is_some() && pair(&b, 1).is_some()
        })
        .await;
    }

    #[tokio::test]
    async fn a_node_without_tbp_refuses_and_is_not_dialed_again() {
        let a = node(1);
        let (listener, addr) = bind().await;
        // its ID is right, so only the missing feature can end the attempt
        let without_tbp = LocalConfig {
            node_id: 2,
            ..Default::default()
        };
        serve(listener, &without_tbp, None);
        let mut dialer = TbpDialer::new(Arc::clone(&a));
        timeout(Duration::from_secs(1), dialer.dial(2, addr))
            .await
            .expect("a refusal ends the first attempt");
        assert!(a.edges.control_edge(2).is_none() && a.edges.data_edge(2).is_none());
        wait_until("the watcher to stop", || Arc::strong_count(&a) == 2).await;
    }

    #[tokio::test]
    async fn an_unreachable_peer_is_dialed_until_it_listens() {
        let (reserved, addr) = bind().await;
        drop(reserved);
        let (a, b) = (node(1), node(2));
        let mut dialer = TbpDialer::new(Arc::clone(&a));
        dialer.dial(2, addr.clone()).await;
        assert!(pair(&a, 2).is_none(), "the first attempt failed");

        let listener = TcpListener::bind(addr).await.expect("bind again");
        serve(listener, &b.config, Some(Arc::clone(&b)));
        wait_until("both links", || pair(&a, 2).is_some()).await;
    }
}
