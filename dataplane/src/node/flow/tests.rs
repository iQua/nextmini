use std::collections::HashSet;
use std::time::Duration;

use nextmini_messages::{DataplaneToController, FlowLen, FlowSpec, FlowTransport};
use tokio::time::{advance, timeout};

use super::*;
use crate::node::controller::interface::ControllerInterfaceHandle;
use crate::node::processor::{ProcessorMessage, ProcessorPacket};

fn config(id: usize) -> LocalConfig {
    LocalConfig {
        node_id: id,
        user_space_address: [192, 168, 0, id as u8].into(),
        num_packet_processors: 1,
        channel_capacity: 32,
        user_space_client_port: 4000,
        user_space_server_port: 5000,
        ..Default::default()
    }
}

fn flow() -> Flow {
    Flow {
        controller_id: Some(42),
        src_node_id: 1,
        dst_node_id: 2,
        route_id: None,
        flow_spec: FlowSpec {
            flow_len: FlowLen::Bytes(1024),
            flow_rate: Some(1_000_000),
            flow_weight: None,
            transport: FlowTransport::Tcp,
        },
    }
}

struct Client {
    flows: UserSpaceFlows,
    output: mpsc::Receiver<ProcessorPacket>,
    events: mpsc::UnboundedReceiver<ProcessorMessage>,
    reports: mpsc::UnboundedReceiver<DataplaneToController>,
}

impl Client {
    fn new(config: LocalConfig, flows: Vec<Flow>) -> Self {
        let (mut processors, output) =
            ProcessorHandle::new_sequential_stub_for_test(config.clone());
        let mut events = processors.watch_workers();
        let (controller, reports) = ControllerInterfaceHandle::test_handle();
        let stats = FlowStatsReporterHandle::new(controller, config.clone());
        let mut handle = UserSpaceFlows::new(config, processors, stats);
        assert!(matches!(
            events.try_recv(),
            Ok(ProcessorMessage::ConnectServer(_))
        ));
        handle.add_flows(flows);
        Self {
            flows: handle,
            output,
            events,
            reports,
        }
    }

    fn servers(&self) -> Servers {
        Servers::new(self.flows.node.clone())
    }

    async fn sender(&mut self) -> (FlowId, UserSpaceSender) {
        let ProcessorMessage::ConnectUserSpaceSender { flow_id, sender } =
            self.events.recv().await.unwrap()
        else {
            panic!()
        };
        (flow_id, sender)
    }

    async fn packet(&mut self) -> Packet {
        let Some(ProcessorPacket::ProcessPacket(packet)) = self.output.recv().await else {
            panic!()
        };
        packet
    }
}

#[tokio::test(start_paused = true)]
async fn registers_the_reverse_sender_and_forward_weight_and_route() {
    let mut f = flow();
    f.flow_spec.flow_weight = Some(7);
    f.route_id = Some(23);
    let mut c = Client::new(config(1), vec![f, flow()]);
    let (id, _) = c.sender().await;
    assert_eq!((id.src_port(), id.dst_port()), (5000, 4001));
    assert!(
        matches!(c.events.recv().await, Some(ProcessorMessage::SetFlowWeight(fid,7)) if fid==id.reverse())
    );
    assert!(
        matches!(c.events.recv().await, Some(ProcessorMessage::PinRouteForFlow(fid,23)) if fid==id.reverse())
    );
    assert_eq!(c.sender().await.0.dst_port(), 4002);
    assert!(
        c.events.is_empty(),
        "the unweighted flow should not set a weight"
    );
    assert_eq!(c.packet().await.flow_id, id.reverse());
}

#[tokio::test(start_paused = true)]
async fn client_delivers_last_write_before_disconnect() {
    let mut c = Client::new(config(1), vec![flow()]);
    let (id, sender) = c.sender().await;
    let (local, peer) = addresses(id.reverse());
    let mut server = Endpoint::listen(local, peer, 1400).unwrap();
    let mut received = 0;
    while received < 1024 {
        let p = c.packet().await;
        assert!(server.receive(Duration::ZERO, p.bytes()));
        received += server.read(Duration::ZERO, |s| assert!(s.iter().all(|&b| b == 0xaa)));
        if received == 0 {
            while let Some(syn_ack) = server.take_packet(Duration::ZERO).unwrap() {
                sender.send(Packet::from_vec(syn_ack)).await.unwrap();
            }
        }
    }
    assert_eq!(received, 1024);
    assert!(!sender.is_closed());
    advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert!(matches!(
        c.reports.recv().await,
        Some(DataplaneToController::UserFlowStart { .. })
    ));
    assert!(
        c.reports.is_empty(),
        "completion reported before acknowledgement"
    );
    server.close(Duration::from_secs(2));
    while let Some(reply) = server.take_packet(Duration::from_secs(2)).unwrap() {
        sender.send(Packet::from_vec(reply)).await.unwrap();
    }
    let Some(DataplaneToController::FlowFinished { flows }) =
        timeout(Duration::from_secs(3), c.reports.recv())
            .await
            .unwrap()
    else {
        panic!()
    };
    assert_eq!(flows.len(), 1);
    assert_eq!(flows[0].controller_id, Some(42));
    assert_eq!(u128::from_be_bytes(flows[0].flow_id), id);
}

#[tokio::test(start_paused = true)]
async fn unanswered_client_expires_on_the_runtime_clock() {
    let mut c = Client::new(config(1), vec![flow()]);
    let (_, sender) = c.sender().await;
    assert!(c.packet().await.is_tcp_syn());
    timeout(Duration::from_secs(101), sender.closed())
        .await
        .expect("unanswered SYN did not expire");
    assert!(c.reports.is_empty());
}

#[tokio::test(start_paused = true)]
async fn running_flow_survives_controller_disconnect() {
    let mut f = flow();
    f.flow_spec.flow_len = FlowLen::Bytes(128_000);
    let mut client = Client::new(config(1), vec![f]);
    let mut server = Client::new(config(2), vec![]);
    let (_, to_client) = client.sender().await;
    let syn = client.packet().await;
    let to_server = server.servers().add_server(&syn).unwrap();
    to_server.send(syn).await.unwrap();
    to_client.send(server.packet().await).await.unwrap();
    assert!(matches!(
        client.reports.recv().await,
        Some(DataplaneToController::UserFlowStart { .. })
    ));

    // The controller receive loops drop both handles. The processors keep forwarding.
    drop(client.flows);
    drop(server.flows);
    timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                Some(ProcessorPacket::ProcessPacket(p)) = client.output.recv() => to_server.send(p).await.unwrap(),
                Some(ProcessorPacket::ProcessPacket(p)) = server.output.recv() => to_client.send(p).await.unwrap(),
                report = client.reports.recv() => {
                    assert!(matches!(report, Some(DataplaneToController::FlowFinished { .. })));
                    break;
                }
            }
        }
    })
    .await
    .expect("flow did not finish after the controller disconnected");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_server_outlives_the_link_thread_that_hosted_its_lane() {
    use crate::node::home::Home;
    use nextmini_messages::{Protocol, RouteForwardingMode, RoutingTableEntry};

    timeout(Duration::from_secs(5), async {
        let mut cfg = config(2);
        cfg.protocol = Protocol::Quic;
        let mut server = Client::new(cfg.clone(), vec![]);
        let mut client = Client::new(config(1), vec![flow()]);
        let (_, to_client) = client.sender().await;
        let lane = ProcessorHandle::new(cfg);
        let homes = lane.homes().unwrap();
        let workers = homes.subscribe().borrow().clone().unwrap();
        let link = Home::start("quic", homes.subscribe()).unwrap();
        let stopped = link.runtime.spawn(std::future::pending::<()>());
        let (unknown, input) = mpsc::channel(8);
        tokio::spawn(server.servers().run(input));
        lane.connect_server(unknown);
        lane.update_routing_table(vec![RoutingTableEntry {
            route_id: 1,
            next_hops: vec![2],
            src_node_id: 1,
            dst_node_id: 2,
            forward_mode: RouteForwardingMode::Unicast,
        }])
        .await;
        lane.sync_workers().await;
        link.established(homes);
        // The link, the watch and the lane must all hold the home before the SYN.
        while link.alive.as_ref().unwrap().strong_count() < 3 {
            tokio::task::yield_now().await;
        }
        lane.process_packet(client.packet().await).await;
        let (_, to_server) = server.sender().await;
        to_client.send(server.packet().await).await.unwrap();

        workers.established(homes);
        drop(link);
        assert!(stopped.await.unwrap_err().is_cancelled());
        assert!(!to_server.is_closed(), "the server died with the old home");
        loop {
            tokio::select! {
                _ = to_server.closed() => break,
                p = client.packet() => lane.process_packet(p).await,
                p = server.packet() => to_client.send(p).await.unwrap(),
            }
        }
        assert!(matches!(
            client.reports.recv().await,
            Some(DataplaneToController::UserFlowStart { .. })
        ));
        assert!(matches!(
            client.reports.recv().await,
            Some(DataplaneToController::FlowFinished { .. })
        ));
    })
    .await
    .expect("the flow did not finish after the lane moved");
}

#[tokio::test(start_paused = true)]
async fn wraps_client_ports_and_skips_active_ports() {
    let mut cfg = config(1);
    cfg.user_space_client_port = u16::MAX;
    let mut c = Client::new(cfg, vec![flow()]);
    assert_eq!(c.sender().await.0.dst_port(), 1);
    c.flows.next_client_port = u16::MAX;
    c.flows.add_flows(vec![flow()]);
    assert_eq!(c.sender().await.0.dst_port(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "measure process CPU during a fixed idle interval in an isolated test process"]
async fn ten_idle_clients() {
    let mut c = Client::new(config(1), vec![flow(); 10]);
    let mut ports = HashSet::new();
    while ports.len() < 10 {
        let syn = c.packet().await;
        assert!(syn.is_tcp_syn());
        ports.insert(syn.flow_id.src_port());
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
}

fn syn(port: u16) -> Packet {
    let mut client = Endpoint::connect(
        SocketAddrV4::new("192.168.0.1".parse().unwrap(), port),
        "192.168.0.2:5000".parse().unwrap(),
        1400,
    )
    .unwrap();
    Packet::from_vec(client.take_packet(Duration::ZERO).unwrap().unwrap())
}

#[tokio::test(start_paused = true)]
async fn expired_server_releases_its_port() {
    let mut c = Client::new(config(2), vec![]);
    let packet = syn(4001);
    let mut servers = c.servers();
    let first = servers.add_server(&packet).unwrap();
    advance(Duration::from_secs(1)).await;
    assert!(
        !first.is_closed(),
        "listener exited before the SYN was queued"
    );
    let duplicate = servers.add_server(&packet).unwrap();
    assert!(first.same_channel(&duplicate));
    first.send(packet).await.unwrap();
    assert!(c.packet().await.is_tcp_syn());
    timeout(Duration::from_secs(101), first.closed())
        .await
        .unwrap();
    let second = servers.add_server(&syn(4001)).unwrap();
    assert!(
        !first.same_channel(&second),
        "dead server retained the port"
    );
}

#[tokio::test(start_paused = true)]
async fn graceful_server_teardown_allows_another_handshake_on_the_same_port() {
    let mut server = Client::new(config(2), vec![]);
    let mut servers = server.servers();
    for _ in 0..2 {
        let mut client = Client::new(config(1), vec![flow()]);
        let (_, to_client) = client.sender().await;
        let syn = client.packet().await;
        let to_server = servers.add_server(&syn).unwrap();
        to_server.send(syn).await.unwrap();
        timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    _ = to_server.closed() => break,
                    p = client.packet() => to_server.send(p).await.unwrap(),
                    p = server.packet() => to_client.send(p).await.unwrap(),
                }
            }
        })
        .await
        .unwrap();
        assert!(matches!(
            client.reports.recv().await,
            Some(DataplaneToController::UserFlowStart { .. })
        ));
        assert!(matches!(
            client.reports.recv().await,
            Some(DataplaneToController::FlowFinished { .. })
        ));
    }
}

#[tokio::test(start_paused = true)]
async fn a_port_serves_one_flow_after_another_behind_several_workers() {
    use crate::node::config::Feature;
    use crate::node::scheduler::sched::{SchedulerHandle, SchedulerMessage};
    use nextmini_messages::{RouteForwardingMode, RoutingTableEntry};

    let mut cfg = config(2);
    cfg.feature = Feature::Concurrent;
    cfg.num_packet_processors = 4;
    let workers = ProcessorHandle::new(cfg.clone());
    let route = |route_id, src_node_id, dst_node_id| RoutingTableEntry {
        route_id,
        next_hops: vec![dst_node_id],
        src_node_id,
        dst_node_id,
        forward_mode: RouteForwardingMode::Unicast,
    };
    let routes = vec![route(1, 1, 2), route(2, 2, 1)];
    workers.update_routing_table(routes).await;
    let (link, mut replies) = mpsc::channel(32);
    let link = SchedulerHandle::new_for_test(link, false);
    workers.add_node(1, link).unwrap();
    let (controller, _reports) = ControllerInterfaceHandle::test_handle();
    let stats = FlowStatsReporterHandle::new(controller, cfg.clone());
    let _server = UserSpaceFlows::new(cfg, workers.clone(), stats);
    workers.sync_workers().await;

    for _ in 0..20 {
        // Each client starts at the same port, so that all flows have the same ID.
        let mut client = Client::new(config(1), vec![flow()]);
        let (_, to_client) = client.sender().await;
        timeout(Duration::from_secs(10), async {
            loop {
                tokio::select! {
                    Some(ProcessorPacket::ProcessPacket(p)) = client.output.recv() => {
                        workers.process_packet(p).await;
                    }
                    Some(SchedulerMessage::InboundPacket(p)) = replies.recv() => {
                        let _ = to_client.send(p).await;
                    }
                    Some(report) = client.reports.recv() => {
                        if matches!(report, DataplaneToController::FlowFinished { .. }) {
                            break;
                        }
                    }
                }
            }
        })
        .await
        .expect("the port did not serve the next flow");
    }
}

#[tokio::test(start_paused = true)]
async fn invalid_syns_do_not_claim_capacity_and_servers_are_bounded() {
    let node = Client::new(config(2), vec![]);
    let mut servers = node.servers();
    let mut malformed = syn(4001).bytes().to_vec();
    malformed[36] ^= 1;
    assert!(servers.add_server(&Packet::from_vec(malformed)).is_none());
    for i in 0..MAX_SERVERS {
        assert!(servers.add_server(&syn(10000 + i as u16)).is_some());
    }
    assert!(servers.add_server(&syn(4001)).is_none());
    assert!(servers.add_server(&syn(10000)).is_some());
    assert_eq!(servers.senders.len(), MAX_SERVERS);

    // The end of one flow makes room for another.
    let first = servers.add_server(&syn(10000)).unwrap();
    first.send(syn(10000)).await.unwrap();
    timeout(Duration::from_secs(101), first.closed())
        .await
        .unwrap();
    assert!(servers.add_server(&syn(4001)).is_some());
}

#[tokio::test(start_paused = true)]
async fn reported_start_is_not_followed_by_success_when_peer_vanishes() {
    let mut c = Client::new(config(1), vec![flow()]);
    let (id, sender) = c.sender().await;
    let (local, peer) = addresses(id.reverse());
    let mut server = Endpoint::listen(local, peer, 1400).unwrap();
    assert!(server.receive(Duration::ZERO, c.packet().await.bytes()));
    sender
        .send(Packet::from_vec(
            server.take_packet(Duration::ZERO).unwrap().unwrap(),
        ))
        .await
        .unwrap();
    timeout(Duration::from_secs(101), sender.closed())
        .await
        .unwrap();
    assert!(matches!(
        c.reports.recv().await,
        Some(DataplaneToController::UserFlowStart { .. })
    ));
    advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert!(c.reports.is_empty());
}

#[tokio::test(start_paused = true)]
async fn paced_duration_stops_writing_at_the_deadline_and_drains_tcp() {
    let mut f = flow();
    f.flow_spec.flow_len = FlowLen::Duration(0.125);
    f.flow_spec.flow_rate = Some(64_000);
    let mut c = Client::new(config(1), vec![f]);
    let (id, sender) = c.sender().await;
    let (local, peer) = addresses(id.reverse());
    let mut server = Endpoint::listen(local, peer, 1400).unwrap();
    let start = Instant::now();
    let mut bytes = 0;
    loop {
        let wake = start + server.deadline().unwrap();
        tokio::select! {
            packet = c.packet() => assert!(server.receive(start.elapsed(),packet.bytes())),
            _ = sleep_until(wake) => {}
        }
        bytes += server.read(start.elapsed(), |_| {});
        assert!(bytes <= 64_000 * (start.elapsed().as_millis() as usize + 1) / 1000 + 1);
        if server.state() == State::PeerClosed {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(1));
        while let Some(reply) = server.take_packet(start.elapsed()).unwrap() {
            sender.send(Packet::from_vec(reply)).await.unwrap();
        }
    }
    assert!(start.elapsed() >= Duration::from_millis(125));
    assert!((7800..=8064).contains(&bytes), "paced bytes {bytes}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "measure a fixed idle interval in an isolated test process"]
async fn ten_established_idle_servers() {
    let mut server = Client::new(config(2), vec![]);
    let mut servers = server.servers();
    let mut peers = Vec::new();
    for port in 4001..=4010 {
        let mut peer = Endpoint::connect(
            SocketAddrV4::new("192.168.0.1".parse().unwrap(), port),
            "192.168.0.2:5000".parse().unwrap(),
            1400,
        )
        .unwrap();
        let syn = Packet::from_vec(peer.take_packet(Duration::ZERO).unwrap().unwrap());
        let input = servers.add_server(&syn).unwrap();
        input.send(syn).await.unwrap();
        assert!(peer.receive(Duration::ZERO, server.packet().await.bytes()));
        assert_eq!(peer.write(b"ready"), 5);
        while let Some(packet) = peer.take_packet(Duration::ZERO).unwrap() {
            input.send(Packet::from_vec(packet)).await.unwrap();
        }
        while peer.queued() > 0 {
            assert!(peer.receive(Duration::ZERO, server.packet().await.bytes()));
        }
        peers.push(peer);
    }
    assert_eq!(servers.senders.len(), 10);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(server.output.is_empty());
    assert_eq!(servers.senders.len(), 10);
}

#[tokio::test(start_paused = true)]
async fn invalid_destination_does_not_block_a_valid_flow() {
    let mut invalid = flow();
    invalid.dst_node_id = usize::MAX;
    let mut client = Client::new(config(1), vec![invalid, flow()]);
    let (id, _) = client.sender().await;
    assert_eq!(id.src_ip().octets(), [192, 168, 0, 2]);
    assert!(client.events.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_trickling_processor_cannot_keep_a_vanished_peer_alive() {
    let mut cfg = config(1);
    cfg.channel_capacity = 1;
    cfg.channel_backpressure = true;
    let mut f = flow();
    f.flow_spec.flow_len = FlowLen::Bytes(1_000_000);
    f.flow_spec.flow_rate = None;
    let mut c = Client::new(cfg, vec![f]);
    let (id, sender) = c.sender().await;
    let (local, peer) = addresses(id.reverse());
    let mut server = Endpoint::listen(local, peer, 1400).unwrap();
    assert!(server.receive(Duration::ZERO, c.packet().await.bytes()));
    let syn_ack = server.take_packet(Duration::ZERO).unwrap().unwrap();
    sender.send(Packet::from_vec(syn_ack)).await.unwrap();
    let _ = c.packet().await;
    tokio::task::yield_now().await;
    for _ in 0..4 {
        advance(Duration::from_secs(24)).await;
        assert!(!sender.is_closed());
        let _ = c.packet().await;
        tokio::task::yield_now().await;
    }
    timeout(Duration::from_secs(5), sender.closed())
        .await
        .expect("waiting for queue space reset the peer timeout");
}
