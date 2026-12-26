use std::net::Ipv4Addr;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

use nextmini_messages::RouteForwardingMode;
use nextmini_messages::lossless_session::LosslessSessionControl;

use super::*;
use crate::node::NodeIdExt;
use crate::node::config::LosslessTbpParams;
use crate::node::network::edge::{LEGACY_QUEUE_CAP_FRAMES, run_data_edge_writer};
use crate::node::network::framing;
use crate::node::network::scope::TransportScope;
use crate::node::packet::pool_stats;
use crate::node::processor::{ProcessorPacket, TransportRegistry};
use crate::node::session::control::build_packet;
use crate::node::session::receiver::tbp::{
    TbpReceiverSinks, TbpSessionConfig, TbpSessionRole, TbpSessionStats, run_tbp_session,
};
use crate::node::session::tbp_test_support::{
    ManifestSpec, control_frame, synthetic_source_symbols,
};

const SESSION: SessionId = 0x7B9_0100;

fn tbp_config(node_id: NodeId, channel_capacity: usize) -> LocalConfig {
    let mut config = LocalConfig {
        node_id,
        num_packet_processors: 1,
        channel_capacity,
        channel_backpressure: true,
        ..Default::default()
    };
    config.lossless_runtime_config.tbp.enabled = true;
    config
}

/// Stub-backed node: every packet handed to the processor lands in the returned channel.
fn stub_node(
    node_id: NodeId,
    channel_capacity: usize,
) -> (
    ProcessorHandle,
    mpsc::Receiver<ProcessorPacket>,
    Arc<TbpNodeContext>,
) {
    let (processors, rx) =
        ProcessorHandle::new_sequential_stub_for_test(tbp_config(node_id, channel_capacity));
    let ctx = processors
        .transport_registry()
        .tbp()
        .cloned()
        .expect("TBP enabled nodes carry a TBP context");
    (processors, rx, ctx)
}

fn node_ip(node: NodeId) -> Ipv4Addr {
    let config = LocalConfig::default();
    node.ip_addr(config.user_space_base_addr, config.local_netmask)
}

fn edge(
    processors: &ProcessorHandle,
    remote: NodeId,
    scope: TransportScope,
    cap: u64,
) -> EdgeTransportHandle {
    let edge = EdgeTransportHandle::new(remote, scope, cap, LEGACY_QUEUE_CAP_FRAMES);
    processors
        .transport_registry()
        .edges()
        .register(edge.clone());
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

fn control_packet(src: NodeId, dst: NodeId, control: &LosslessSessionControl) -> Packet {
    build_control_packet(
        FrameRoute {
            session_id: SESSION,
            tree_id: None,
            src_ip: node_ip(src),
            src_port: TBP_CONTROL_PORT,
            dst_ip: node_ip(dst),
            dst_port: TBP_CONTROL_PORT,
        },
        control,
    )
}

fn symbol_packet(session_id: SessionId, block_id: u64, esi: u32, payload: &[u8]) -> Packet {
    tree_symbol_packet(session_id, block_id, esi, 0, payload)
}

fn tree_symbol_packet(
    session_id: SessionId,
    block_id: u64,
    esi: u32,
    tree_id: u16,
    payload: &[u8],
) -> Packet {
    let frame = lossless_session::encode_block_symbol_with_generation(
        session_id, block_id, esi, tree_id, 0, payload,
    );
    build_packet(
        FrameRoute {
            session_id,
            tree_id: Some(tree_id),
            src_ip: node_ip(1),
            src_port: 4100,
            dst_ip: Ipv4Addr::new(239, 1, 1, 1),
            dst_port: 5100,
        },
        &frame,
    )
}

fn generated_symbol_packet(tree_id: u16, generation: u16, esi: u32) -> Packet {
    let frame = lossless_session::encode_block_symbol_with_generation(
        SESSION,
        0,
        esi,
        tree_id,
        generation,
        &[esi as u8; 16],
    );
    build_packet(
        FrameRoute {
            session_id: SESSION,
            tree_id: Some(tree_id),
            src_ip: node_ip(1),
            src_port: 4100,
            dst_ip: Ipv4Addr::new(239, 1, 1, 1),
            dst_port: 5100,
        },
        &frame,
    )
}

/// A `TreeDescriptor` in the synthetic data packet format the TBP source sends.
fn descriptor_packet(
    session_id: SessionId,
    tree_id: u16,
    generation: u16,
    edges: Vec<(u32, u32)>,
) -> Packet {
    build_control_packet(
        FrameRoute {
            session_id,
            tree_id: None,
            src_ip: node_ip(1),
            src_port: 4100,
            dst_ip: Ipv4Addr::new(239, 1, 1, 1),
            dst_port: 5100,
        },
        &LosslessSessionControl::TreeDescriptor {
            tree_id,
            generation,
            edges,
        },
    )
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

fn legacy_packet(sequence: u8) -> Packet {
    Packet::build_ipv4_tcp_packet(node_ip(1), 4000, node_ip(3), 5000, &[sequence])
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

fn sequence_of(packet: ProcessorPacket) -> u8 {
    let ProcessorPacket::ProcessPacket(packet) = packet else {
        panic!("expected a processed packet");
    };
    packet.tcp_payload().expect("payload")[0]
}

#[test]
fn transport_registry_carries_a_tbp_context_only_with_tbp_enabled() {
    let legacy = LocalConfig::default();
    assert!(TransportRegistry::for_config(&legacy).tbp().is_none());
    let registry = TransportRegistry::for_config(&tbp_config(7, 8));
    let ctx = registry.tbp().expect("TBP context");
    assert_eq!(ctx.local_node_id(), 7);
    assert_eq!(ctx.services().local_node_id, 7);
    assert!(Arc::ptr_eq(ctx.registry(), &ctx.services().registry));
}

#[tokio::test]
async fn data_edges_push_symbols_and_signal_the_fifo_cap() {
    let (processors, _rx, ctx) = stub_node(1, 8);
    let child = edge(&processors, 3, TransportScope::Default, 2);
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
    assert_eq!(child.queue_lengths(), (0, 2, 0), "(barrier, tbp, legacy)");
    assert_eq!(
        ChildEdges::push_tbp_symbol(edges, 9, SESSION, Bytes::from_static(b"c")),
        Err(EdgeUnavailable)
    );

    child.close();
    assert!(ChildEdges::child_edge_epoch(edges, 3).is_none());
    assert_eq!(
        ChildEdges::push_tbp_symbol(edges, 3, SESSION, Bytes::from_static(b"d")),
        Err(EdgeUnavailable)
    );
}

#[tokio::test]
async fn source_edges_push_sample_and_wait_below_the_cap() {
    let (processors, _rx, ctx) = stub_node(1, 8);
    let first_hop = edge(&processors, 2, TransportScope::Default, 2);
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
    assert_eq!(
        first_hop.queue_lengths(),
        (1, 2, 0),
        "(barrier, tbp, legacy)"
    );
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
    let closing = edge(&processors, 4, TransportScope::Default, 1);
    assert_eq!(
        source.push_tbp_symbol(4, SESSION, Bytes::from_static(b"x")),
        Ok(true)
    );
    let waiter = tokio::spawn(source.below_cap_notified(4).expect("edge"));
    sleep(Duration::from_millis(10)).await;
    assert!(!waiter.is_finished());
    closing.close();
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
    let (processors, _rx, ctx) = stub_node(1, 8);
    let services = ctx.services();
    let first = edge(&processors, 2, TransportScope::Default, 64);
    let before = services.source_edges.edge_epoch(2).expect("live edge");
    assert_eq!(services.edges.edge_epoch(2), Some(before));
    // a reconnect registers a new edge for the same neighbor (the old one is aborted)
    let replacement = edge(&processors, 2, TransportScope::Default, 64);
    assert!(first.is_closed());
    let after = services
        .source_edges
        .edge_epoch(2)
        .expect("replacement edge");
    assert_ne!(before, after);
    replacement.close();
    assert_eq!(services.source_edges.edge_epoch(2), None);
    assert_eq!(services.edges.edge_epoch(2), None);
}

#[tokio::test]
async fn edge_load_reports_live_edges_including_idle_ones() {
    let (processors, _rx, ctx) = stub_node(1, 8);
    let busy = edge(&processors, 5, TransportScope::Default, 64);
    let _idle = edge(&processors, 3, TransportScope::Default, 64);
    let closed = edge(&processors, 4, TransportScope::Default, 64);
    let _control_only = edge(&processors, 6, TransportScope::Control, 64);
    for _ in 0..3 {
        busy.push_tbp_symbol(SESSION, Bytes::from_static(b"x"))
            .expect("queue symbol");
    }
    closed.close();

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
    let (processors, _rx, ctx) = stub_node(1, 8);
    let plane = ctx.control_plane();
    let to_2 = edge(&processors, 2, TransportScope::Control, 64);
    let _to_4 = edge(&processors, 4, TransportScope::Control, 64);
    // a data edge alone never carries control
    let _data_to_7 = edge(&processors, 7, TransportScope::Default, 64);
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
        "a direct control neighbor wins over an installed route (S2)"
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

    // without routes, a learned reverse hop reaches a non-adjacent origin (S3)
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
    to_2.close();
    assert_eq!(
        plane.next_hop(3),
        Err(ControlSendError::EdgeClosed { dst_node: 3 })
    );
    assert!(!plane.has_route(3));
}

#[tokio::test]
async fn learned_reverse_hops_are_bounded() {
    let (_processors, _rx, ctx) = stub_node(1, 8);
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
async fn transit_frames_lose_one_ttl_per_hop_and_die_at_zero() {
    let (processors, mut processor_rx, ctx) = stub_node(2, 8);
    let to_3 = edge(&processors, 3, TransportScope::Control, 64);
    let mut reader = TbpControlReader::new(Arc::clone(&ctx), processors.clone(), 1);
    let with_ttl = |ttl: u8, checksum: bool| {
        let mut bytes = control_packet(1, 3, &LosslessSessionControl::Ready)
            .bytes()
            .to_vec();
        bytes[IPV4_TTL_OFFSET] = ttl;
        if checksum {
            let value = ipv4_header_checksum(&bytes[..20]);
            bytes[IPV4_CHECKSUM_OFFSET..IPV4_CHECKSUM_OFFSET + 2]
                .copy_from_slice(&value.to_be_bytes());
        }
        Packet::from_vec(bytes)
    };

    reader.on_packet(with_ttl(64, false)).await;
    reader.on_packet(with_ttl(2, true)).await;
    let frames = to_3.take_barrier_frames();
    assert_eq!(frames.len(), 2);
    let header = |frame: &Bytes| frame[FRAME_LEN_BYTES..FRAME_LEN_BYTES + 20].to_vec();
    assert_eq!(header(&frames[0])[IPV4_TTL_OFFSET], 63);
    assert_eq!(
        header(&frames[0])[IPV4_CHECKSUM_OFFSET..IPV4_CHECKSUM_OFFSET + 2],
        [0, 0],
        "an absent checksum stays absent"
    );
    let second = header(&frames[1]);
    assert_eq!(second[IPV4_TTL_OFFSET], 1);
    assert_eq!(
        ipv4_header_checksum(&second),
        0,
        "a present header checksum stays valid after the TTL decrement"
    );

    // TTL 1 would reach zero at this hop: dropped, never forwarded
    reader.on_packet(with_ttl(1, false)).await;
    reader.on_packet(with_ttl(0, false)).await;
    assert!(to_3.take_barrier_frames().is_empty());
    assert_eq!(ctx.stats().control_forwarded.load(Ordering::Relaxed), 2);
    assert_eq!(ctx.stats().control_dropped.load(Ordering::Relaxed), 2);
    assert!(processor_rx.try_recv().is_err());
}

#[tokio::test]
async fn control_loops_between_inconsistent_routes_terminate() {
    // nodes 1 and 2 each route node 9 via the other: the frame ping-pongs until its TTL dies
    let (processors_1, _rx1, ctx_1) = stub_node(1, 8);
    let (processors_2, _rx2, ctx_2) = stub_node(2, 8);
    let edge_1_to_2 = edge(&processors_1, 2, TransportScope::Control, 1024);
    let edge_2_to_1 = edge(&processors_2, 1, TransportScope::Control, 1024);
    ctx_1
        .control_plane()
        .install_unicast_routes(&[unicast(1, 1, 9, vec![2])]);
    ctx_2
        .control_plane()
        .install_unicast_routes(&[unicast(1, 2, 9, vec![1])]);
    let mut reader_1 = TbpControlReader::new(Arc::clone(&ctx_1), processors_1.clone(), 2);
    let mut reader_2 = TbpControlReader::new(Arc::clone(&ctx_2), processors_2.clone(), 1);

    let mut in_flight = Some(control_packet(5, 9, &LosslessSessionControl::Ready));
    let mut hops = 0;
    while let Some(packet) = in_flight.take() {
        let (reader, outbound) = if hops % 2 == 0 {
            (&mut reader_1, &edge_1_to_2)
        } else {
            (&mut reader_2, &edge_2_to_1)
        };
        reader.on_packet(packet).await;
        hops += 1;
        in_flight = outbound
            .take_barrier_frames()
            .pop()
            .map(|frame| Packet::from_vec(frame[FRAME_LEN_BYTES..].to_vec()));
        assert!(hops <= 64, "the loop must end within the initial TTL");
    }
    assert_eq!(hops, 64, "63 forwards, then the frame dies at TTL 0");
}

#[tokio::test]
async fn send_control_wraps_frames_for_the_next_hop_control_edge() {
    let (processors, _rx, ctx) = stub_node(1, 8);
    let plane = ctx.control_plane();
    let to_2 = edge(&processors, 2, TransportScope::Control, 64);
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
    let len = u32::from_be_bytes(frame[..4].try_into().expect("length prefix")) as usize;
    assert_eq!(len, frame.len() - 4);
    let packet = Packet::from_vec(frame[4..].to_vec());
    let config = LocalConfig::default();
    assert_eq!(config.ip_to_node_id(packet.flow_id.src_ip()), 1);
    assert_eq!(config.ip_to_node_id(packet.flow_id.dst_ip()), 3);
    assert_eq!(packet.lossless_session_id(), Some(SESSION));
    assert_eq!(packet.lossless_fec_tree_id(), None);
    let (header, decoded) =
        lossless_session::decode_control(packet.tcp_payload().expect("payload")).expect("decode");
    assert_eq!(header.session_id, SESSION);
    assert_eq!(decoded, report);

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
    let (processors, mut processor_rx, ctx) = stub_node(2, 8);
    let (runtime, mut delivered) = LosslessRuntimeHandle::delivery_capture_for_test();
    // the production wiring: connecting the runtime also links the TBP control readers
    processors.connect_lossless_handle(runtime);
    let to_3 = edge(&processors, 3, TransportScope::Control, 64);
    let _to_1 = edge(&processors, 1, TransportScope::Control, 64);
    ctx.control_plane()
        .install_unicast_routes(&[unicast(1, 2, 5, vec![3])]);
    let mut reader = TbpControlReader::new(Arc::clone(&ctx), processors.clone(), 1);

    // addressed to this node: delivered to the runtime with the origin as peer
    reader
        .on_packet(control_packet(1, 2, &LosslessSessionControl::Ready))
        .await;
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

    // addressed to node 5: the same bytes, one TTL lower, go to the routed next hop
    let forwarded = control_packet(
        4,
        5,
        &LosslessSessionControl::SessionEnd {
            ctrl_seq: 1,
            flags: 0,
        },
    );
    let mut expected = frame_packet(&forwarded).to_vec();
    expected[FRAME_LEN_BYTES + IPV4_TTL_OFFSET] -= 1;
    let expected = Bytes::from(expected);
    reader.on_packet(forwarded).await;
    assert_eq!(to_3.take_barrier_frames(), vec![expected]);

    // no route, or not a node address: dropped and counted
    reader
        .on_packet(control_packet(1, 6, &LosslessSessionControl::Ready))
        .await;
    let mut foreign = control_packet(1, 2, &LosslessSessionControl::Ready);
    foreign.flow_id = Packet::flow_id_from_parts(
        node_ip(1),
        TBP_CONTROL_PORT,
        Ipv4Addr::new(8, 8, 8, 8),
        TBP_CONTROL_PORT,
    );
    reader.on_packet(foreign).await;

    let stats = ctx.stats();
    assert_eq!(stats.control_delivered.load(Ordering::Relaxed), 1);
    assert_eq!(stats.control_forwarded.load(Ordering::Relaxed), 1);
    assert_eq!(stats.control_dropped.load(Ordering::Relaxed), 2);
    assert!(delivered.try_recv().is_err());
    assert!(
        processor_rx.try_recv().is_err(),
        "control frames never reach the processor"
    );
    // every frame taught the reader the reverse hop towards its origin
    assert_eq!(ctx.control_plane().learned_reverse_hop(4), Some(1));
}

/// N8: a backed-up runtime never stalls transit forwarding, and local frames keep their order.
#[tokio::test]
async fn local_delivery_never_blocks_the_control_reader() {
    let (processors, _processor_rx, ctx) = stub_node(2, 8);
    let (stalled, _guard) = LosslessRuntimeHandle::stalled_for_test();
    ctx.connect_runtime(stalled);
    let to_3 = edge(&processors, 3, TransportScope::Control, 1024);
    let mut reader = TbpControlReader::new(Arc::clone(&ctx), processors.clone(), 1);
    timeout(Duration::from_millis(500), async {
        for seq in 0..32 {
            let report = LosslessSessionControl::SessionEnd {
                ctrl_seq: seq,
                flags: 0,
            };
            reader.on_packet(control_packet(1, 2, &report)).await;
        }
        reader
            .on_packet(control_packet(1, 3, &LosslessSessionControl::Ready))
            .await;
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
    let mut reader = TbpControlReader::new(Arc::clone(&ctx), processors.clone(), 1);
    for seq in 0..32 {
        let report = LosslessSessionControl::SessionEnd {
            ctrl_seq: seq,
            flags: 0,
        };
        reader.on_packet(control_packet(1, 2, &report)).await;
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
async fn legacy_offload_preserves_order_and_never_blocks_while_tbp_sessions_exist() {
    // a single-slot processor lane that nobody drains until the end
    let (processors, mut processor_rx, ctx) = stub_node(2, 1);
    register_relay(&ctx);
    let mut reader = TbpDataReader::new(Arc::clone(&ctx), processors.clone(), 1);

    timeout(Duration::from_millis(500), async {
        for sequence in 0..5 {
            reader.on_packet(legacy_packet(sequence)).await;
        }
    })
    .await
    .expect("legacy packets must not block the reader while a TBP session exists");
    assert_eq!(
        ctx.stats().legacy_offloaded.load(Ordering::Relaxed),
        4,
        "the first packet fits the lane, the rest go through the offload task"
    );

    // the session ends, but the offload backlog keeps later packets behind it (order)
    ctx.registry().unregister(SESSION);
    assert!(ctx.registry().is_empty());
    timeout(
        Duration::from_millis(500),
        reader.on_packet(legacy_packet(5)),
    )
    .await
    .expect("a non-empty offload backlog absorbs the packet without blocking");

    let mut received = Vec::new();
    for _ in 0..6 {
        let packet = timeout(Duration::from_secs(1), processor_rx.recv())
            .await
            .expect("offloaded packet reaches the processor")
            .expect("processor lane open");
        received.push(sequence_of(packet));
    }
    assert_eq!(received, vec![0, 1, 2, 3, 4, 5]);

    // drained: with no TBP session the reader is back on the blocking legacy path
    timeout(Duration::from_secs(1), async {
        while reader.offload.backlog() > 0 {
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("offload backlog drains");
    reader.on_packet(legacy_packet(6)).await;
    assert!(
        timeout(
            Duration::from_millis(50),
            reader.on_packet(legacy_packet(7))
        )
        .await
        .is_err(),
        "without TBP sessions a full lane applies the unchanged legacy backpressure"
    );
    assert_eq!(ctx.stats().legacy_offloaded.load(Ordering::Relaxed), 5);
}

#[tokio::test]
async fn data_reader_forwards_identical_frames_and_waits_below_a_capped_child() {
    let (processors, mut processor_rx, ctx) = stub_node(2, 8);
    let fast_path = register_relay(&ctx);
    let capped = edge(&processors, 3, TransportScope::Default, 1);
    let open = edge(&processors, 4, TransportScope::Default, 64);
    let mut reader = TbpDataReader::new(Arc::clone(&ctx), processors.clone(), 1);

    let packet = symbol_packet(SESSION, 1, 2, &[7u8; 16]);
    let expected = frame_packet(&packet);
    let task = tokio::spawn(async move {
        reader.on_packet(packet).await;
        reader
    });
    sleep(Duration::from_millis(50)).await;
    assert!(
        !task.is_finished(),
        "the reader waits while the child edge is at its cap"
    );
    assert_eq!(open.take_barrier_frames(), Vec::<Bytes>::new());
    assert_eq!(open.queue_lengths(), (0, 1, 0));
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
    let received = timeout(Duration::from_secs(1), framing::read_packet(&mut peer))
        .await
        .expect("forwarded frame")
        .expect("intact frame");
    assert_eq!(frame_packet(&received), expected);
    assert_eq!(ctx.stats().symbols_accepted.load(Ordering::Relaxed), 1);
    assert!(processor_rx.try_recv().is_err());
}

#[tokio::test]
async fn data_reader_rejects_drops_and_falls_back_without_touching_tbp_frames() {
    let (processors, mut processor_rx, ctx) = stub_node(2, 8);
    let fast_path = register_relay(&ctx);
    let child = edge(&processors, 3, TransportScope::Default, 64);
    let _child4 = edge(&processors, 4, TransportScope::Default, 64);
    let mut reader = TbpDataReader::new(Arc::clone(&ctx), processors.clone(), 1);

    // a TreeDescriptor of an unknown session is dropped, never handed to the processor
    reader
        .on_packet(descriptor_packet(SESSION + 9, 0, 1, vec![(1, 2)]))
        .await;
    assert_eq!(ctx.stats().descriptors_dropped.load(Ordering::Relaxed), 1);
    assert!(processor_rx.try_recv().is_err());

    // a header naming another session than the transport metadata is malformed
    let frame =
        lossless_session::encode_block_symbol_with_generation(SESSION + 1, 0, 0, 0, 0, &[1u8; 16]);
    let mismatched = build_packet(
        FrameRoute {
            session_id: SESSION,
            tree_id: Some(0),
            src_ip: node_ip(1),
            src_port: 1,
            dst_ip: node_ip(2),
            dst_port: 2,
        },
        &frame,
    );
    reader.on_packet(mismatched).await;
    assert_eq!(
        fast_path.fault_reason(),
        Some(TbpFaultReason::MalformedFrame)
    );

    // an out-of-range block is rejected by the fast path and never forwarded
    reader
        .on_packet(symbol_packet(SESSION, 99, 0, &[1u8; 16]))
        .await;
    assert_eq!(ctx.stats().symbols_rejected.load(Ordering::Relaxed), 2);
    assert_eq!(fast_path.rx_rejected_frames.load(Ordering::Relaxed), 2);
    assert_eq!(child.queue_lengths(), (0, 0, 0));

    // late frames of an ended session are dropped silently
    ctx.registry().unregister(SESSION);
    reader
        .on_packet(symbol_packet(SESSION, 0, 0, &[1u8; 16]))
        .await;
    assert_eq!(ctx.registry().tombstone_drops(), 1);
    assert!(
        processor_rx.try_recv().is_err(),
        "TBP frames never reach the processor"
    );

    // BlockSymbol frames of sessions without a fast path are legacy FEC traffic
    reader
        .on_packet(symbol_packet(SESSION + 7, 0, 0, &[1u8; 16]))
        .await;
    let ProcessorPacket::ProcessPacket(legacy) = processor_rx.try_recv().expect("legacy FEC frame")
    else {
        panic!("expected a processed packet");
    };
    assert_eq!(legacy.lossless_session_id(), Some(SESSION + 7));
}

/// The synchronous `TreeDescriptor` intercept: the reader installs the plan, pushes the very
/// same framed bytes onto the barrier queue of each local child (and no other edge) before it
/// reads the next frame, so the generation's symbols follow it on every child edge.
#[tokio::test]
async fn data_reader_installs_descriptors_and_relays_them_ahead_of_symbols() {
    let (processors, mut processor_rx, ctx) = stub_node(2, 8);
    let fast_path = register_generated(&ctx);
    let child3 = edge(&processors, 3, TransportScope::Default, 64);
    let child4 = edge(&processors, 4, TransportScope::Default, 64);
    let other = edge(&processors, 5, TransportScope::Default, 64);
    let mut reader = TbpDataReader::new(Arc::clone(&ctx), processors.clone(), 1);

    let descriptor = descriptor_packet(SESSION, 1, 1, vec![(1, 2), (2, 3), (2, 4)]);
    let expected = frame_packet(&descriptor);
    reader.on_packet(descriptor).await;
    let plan = fast_path.tree_plan(1).expect("installed plan");
    assert_eq!(
        (plan.generation, plan.children.as_slice()),
        (1, &[3, 4][..])
    );
    assert_eq!(child3.take_barrier_frames(), vec![expected.clone()]);
    assert_eq!(child4.take_barrier_frames(), vec![expected]);
    assert_eq!(other.queue_lengths(), (0, 0, 0), "not a child of node 2");
    assert_eq!(ctx.stats().descriptors_installed.load(Ordering::Relaxed), 1);
    assert_eq!(ctx.stats().descriptors_relayed.load(Ordering::Relaxed), 2);

    // the generation's symbols follow on the children's TBP queues
    reader.on_packet(generated_symbol_packet(1, 1, 0)).await;
    assert_eq!(child3.queue_lengths(), (0, 1, 0));
    assert_eq!(child4.queue_lengths(), (0, 1, 0));
    assert_eq!(other.queue_lengths(), (0, 0, 0));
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
        .on_packet(descriptor_packet(
            SESSION,
            1,
            2,
            vec![(1, 2), (2, 5), (5, 3), (2, 4)],
        ))
        .await;
    assert_eq!(other.take_barrier_frames().len(), 1);
    assert_eq!(child4.take_barrier_frames().len(), 1);
    assert!(child3.take_barrier_frames().is_empty());
    reader.on_packet(generated_symbol_packet(1, 2, 1)).await;
    assert_eq!(other.queue_lengths(), (0, 1, 0));
    assert_eq!(child3.queue_lengths(), (0, 1, 0));
    assert_eq!(child4.queue_lengths(), (0, 2, 0));
    assert_eq!(
        fast_path.rx_tree_count(1),
        2,
        "cumulative across generations"
    );
    assert!(!fast_path.is_faulted());

    // a late generation-1 symbol is rejected and faults the session; nothing is forwarded
    reader.on_packet(generated_symbol_packet(1, 1, 2)).await;
    assert_eq!(
        fast_path.fault_reason(),
        Some(TbpFaultReason::GenerationMismatch)
    );
    assert_eq!(child3.queue_lengths(), (0, 1, 0));
    assert_eq!(other.queue_lengths(), (0, 1, 0));
    assert!(
        processor_rx.try_recv().is_err(),
        "nothing reaches the processor"
    );
}

/// A descriptor that fails validation faults the session (`InvalidTreeDescriptor`, reported to
/// the source as Abort) and is neither installed nor relayed; descriptors of unknown or ended
/// sessions are dropped silently. None of them reaches the processor.
#[tokio::test]
async fn data_reader_faults_on_bad_descriptors_and_drops_stray_ones() {
    let (processors, mut processor_rx, ctx) = stub_node(2, 8);
    let fast_path = register_generated(&ctx);
    let child3 = edge(&processors, 3, TransportScope::Default, 64);
    let _child4 = edge(&processors, 4, TransportScope::Default, 64);
    // the descriptor arrives from neighbor 5, but the tree makes 1 the parent of node 2
    let mut reader = TbpDataReader::new(Arc::clone(&ctx), processors.clone(), 5);
    reader
        .on_packet(descriptor_packet(
            SESSION,
            0,
            1,
            vec![(1, 2), (2, 3), (2, 4)],
        ))
        .await;
    assert!(fast_path.tree_plan(0).is_none());
    assert_eq!(
        fast_path.fault_reason(),
        Some(TbpFaultReason::InvalidTreeDescriptor)
    );
    assert!(child3.take_barrier_frames().is_empty());
    assert_eq!(ctx.stats().descriptors_rejected.load(Ordering::Relaxed), 1);
    assert_eq!(ctx.stats().descriptors_installed.load(Ordering::Relaxed), 0);

    // a descriptor whose frame names another session than its transport metadata is malformed
    let (processors2, _rx2, ctx2) = stub_node(2, 8);
    let fast_path2 = register_generated(&ctx2);
    let mut reader2 = TbpDataReader::new(Arc::clone(&ctx2), processors2.clone(), 1);
    let frame = lossless_session::encode_control(
        SESSION + 1,
        &LosslessSessionControl::TreeDescriptor {
            tree_id: 0,
            generation: 1,
            edges: vec![(1, 2), (2, 3), (2, 4)],
        },
    );
    let mismatched = build_packet(
        FrameRoute {
            session_id: SESSION,
            tree_id: None,
            src_ip: node_ip(1),
            src_port: 4100,
            dst_ip: Ipv4Addr::new(239, 1, 1, 1),
            dst_port: 5100,
        },
        &frame,
    );
    reader2.on_packet(mismatched).await;
    assert_eq!(
        fast_path2.fault_reason(),
        Some(TbpFaultReason::InvalidTreeDescriptor)
    );

    // descriptors of an unknown session, or of an ended one, are dropped silently
    reader
        .on_packet(descriptor_packet(SESSION + 1, 0, 1, vec![(1, 2)]))
        .await;
    ctx.registry().unregister(SESSION);
    reader
        .on_packet(descriptor_packet(SESSION, 0, 2, vec![(1, 2)]))
        .await;
    assert_eq!(ctx.stats().descriptors_dropped.load(Ordering::Relaxed), 2);
    assert_eq!(ctx.registry().tombstone_drops(), 1);
    assert!(
        processor_rx.try_recv().is_err(),
        "descriptors never reach the processor"
    );
}

/// A relay forwards the exact frame read off its data socket to every child as
/// refcount bumps of one allocation (zero copies), and the receive path never touches
/// `PACKET_BUFFER_POOL`.
#[tokio::test]
async fn data_reader_relays_received_frames_to_every_child_without_copying() {
    let (processors, _processor_rx, ctx) = stub_node(2, 8);
    let fast_path = register_relay(&ctx);
    let children = [
        edge(&processors, 3, TransportScope::Default, 64),
        edge(&processors, 4, TransportScope::Default, 64),
    ];
    let mut reader = TbpDataReader::new(Arc::clone(&ctx), processors.clone(), 1);
    let sent: Vec<Packet> = (0..4u32)
        .map(|esi| symbol_packet(SESSION, 1, esi, &[esi as u8; 16]))
        .collect();
    let (mut left, mut right) = tokio::io::duplex(64 * 1024);
    framing::write_packets(&mut left, &sent)
        .await
        .expect("write frames");

    let (acquired, detached) = (pool_stats::acquired(), pool_stats::detached());
    let mut received = Vec::new();
    for _ in &sent {
        let packet = framing::read_packet(&mut right).await.expect("read frame");
        let frame = packet.framed_bytes().expect("received frame");
        received.push((frame.as_ptr(), frame.len(), frame.to_vec()));
        drop(frame);
        reader.on_packet(packet).await;
    }
    assert_eq!(
        (pool_stats::acquired(), pool_stats::detached()),
        (acquired, detached),
        "no PACKET_BUFFER_POOL traffic on the TCP receive path"
    );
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
/// `2 * incomplete_blocks * block_size`) although the block is still pending, and the TCP
/// receive path never touches `PACKET_BUFFER_POOL`.
#[tokio::test(start_paused = true)]
async fn receiver_pins_no_frames_while_a_block_stays_incomplete_under_tree_skew() {
    const TREES: u16 = 4;
    const BLOCKS: u64 = 48;
    const K: usize = 4;
    const SYMBOL: usize = 512;
    const BLOCK_SIZE: usize = K * SYMBOL;
    const HELD: (u64, u32) = (5, 3);
    const SKEW: Duration = Duration::from_secs(5);

    let (processors, _processor_rx, ctx) = stub_node(2, 8);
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
                verify_synthetic: true,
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
    let mut by_tree: Vec<Vec<Packet>> = (0..TREES).map(|_| Vec::new()).collect();
    let mut held = None;
    for (block_id, esi, payload) in
        synthetic_source_symbols(BLOCKS * BLOCK_SIZE as u64, BLOCK_SIZE, K)
    {
        let tree_id = ((block_id + u64::from(esi)) % u64::from(TREES)) as u16;
        let packet = tree_symbol_packet(SESSION, block_id, esi, tree_id, &payload);
        if (block_id, esi) == HELD {
            held = Some(packet);
        } else {
            by_tree[usize::from(tree_id)].push(packet);
        }
    }
    let sent: Vec<Packet> = by_tree.into_iter().flatten().collect();
    let (mut left, mut right) = tokio::io::duplex(1 << 20);
    framing::write_packets(&mut left, &sent)
        .await
        .expect("write skewed frames");

    let (acquired, detached) = (pool_stats::acquired(), pool_stats::detached());
    let mut reader = TbpDataReader::new(Arc::clone(&ctx), processors.clone(), 1);
    for _ in &sent {
        let packet = framing::read_packet(&mut right).await.expect("read frame");
        reader.on_packet(packet).await;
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
    assert_eq!(
        (pool_stats::acquired(), pool_stats::detached()),
        (acquired, detached),
        "no PACKET_BUFFER_POOL traffic on the TCP receive path"
    );

    // the straggler completes the last block
    framing::write_packets(&mut left, &[held.expect("held symbol")])
        .await
        .expect("write held frame");
    let packet = framing::read_packet(&mut right)
        .await
        .expect("read held frame");
    reader.on_packet(packet).await;
    while stats.decoded_blocks.load(Ordering::Relaxed) < BLOCKS {
        sleep(Duration::from_millis(1)).await;
    }
    assert!(fast_path.all_blocks_decoded.load(Ordering::Acquire));
    assert_eq!(
        stats.synthetic_verified_blocks.load(Ordering::Relaxed),
        BLOCKS
    );
    assert_eq!(stats.synthetic_mismatch_blocks.load(Ordering::Relaxed), 0);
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
