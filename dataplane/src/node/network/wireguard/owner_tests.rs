//! Whole nodes without a controller: processors, sockets on loopback, and a tap between them.
use std::net::{Ipv4Addr, SocketAddr, UdpSocket};
use std::sync::Arc;

use gotatun_packet::Packet;
use nextmini_messages::{
    Access, ControllerToDataplane, DataplaneToController, NodeAccess, RouteForwardingMode,
    RoutingTableEntry, TailnetClient,
};
use tokio::sync::mpsc;
use tokio::time::{Duration, timeout};
use tokio_util::task::AbortOnDropHandle;
use x25519_dalek::{PublicKey, StaticSecret};

use super::owner::{Tunnel, Update, bind, start};
use crate::node::controller::{
    interface::ControllerInterfaceHandle, reporter::ControllerReporterHandle,
};
use crate::node::header::{Header, IPV4, TEST_HEADER, WIREGUARD};
use crate::node::home::Home;
use crate::node::local::interface::{LocalInterfaceHandle, LocalInterfaceMessage};
use crate::node::network::derp::tests::TestRelay;
use crate::node::network::{derp, disco};
use crate::node::{NodeId, config::LocalConfig, packet, processor::ProcessorHandle};

const TEXT: &[u8] = b"nobody between the two ends reads this";

fn address(id: NodeId) -> Ipv4Addr {
    Ipv4Addr::new(10, 0, 0, id as u8)
}

fn text(from: NodeId, to: NodeId, bytes: &[u8]) -> packet::Packet {
    packet::Packet::build_ipv4_tcp_packet(address(from), 4000, address(to), 5000, bytes)
}

struct Node {
    id: NodeId,
    key: [u8; 32],
    socket: SocketAddr,
    updates: Tunnel,
    processors: ProcessorHandle,
    delivered: mpsc::Receiver<LocalInterfaceMessage>,
    reports: mpsc::UnboundedReceiver<DataplaneToController>,
    task: AbortOnDropHandle<()>,
}

impl Node {
    /// Shares the test's thread, and with it a clock that the test can move.
    async fn new(id: NodeId, routes: &[RoutingTableEntry]) -> Self {
        Self::on(Home::workers(), id, routes, true).await
    }

    async fn on(home: Home, id: NodeId, routes: &[RoutingTableEntry], encrypted: bool) -> Self {
        Self::sized(home, id, routes, encrypted, 1280).await
    }

    async fn sized(
        home: Home,
        id: NodeId,
        routes: &[RoutingTableEntry],
        encrypted: bool,
        mtu: i32,
    ) -> Self {
        let config = LocalConfig {
            node_id: id,
            local_address: address(id),
            user_space_address: Ipv4Addr::new(192, 168, 0, id as u8),
            mtu: Some(mtu),
            num_packet_processors: 1,
            public_network_port: "0".into(),
            private_network_port: "0".into(),
            wireguard_encryption: encrypted,
            ..Default::default()
        };
        Self::with(home, config, routes).await
    }

    async fn with(home: Home, config: LocalConfig, routes: &[RoutingTableEntry]) -> Self {
        let id = config.node_id;
        let secret = StaticSecret::random();
        let key = PublicKey::from(&secret).to_bytes();
        let udp = bind(&config).unwrap();
        let [socket] = &udp[..] else { panic!() };
        let socket = (Ipv4Addr::LOCALHOST, socket.local_addr().unwrap().port()).into();
        let processors = ProcessorHandle::new(config.clone());
        let (writer, delivered) = LocalInterfaceHandle::test_writer();
        processors.connect_local_interface(writer);
        let (controller, reports) = ControllerInterfaceHandle::test_handle();
        let reporter = ControllerReporterHandle::new(controller, 1);
        let (updates, task) =
            start(home, config, secret, udp, processors.clone(), reporter).unwrap();
        processors.update_routing_table(routes.to_vec()).await;
        updates.update(Update::Routes(routes.to_vec())).await;
        processors.sync_workers().await;
        Self {
            id,
            key,
            socket,
            updates,
            processors,
            delivered,
            reports,
            task,
        }
    }

    async fn know(&self, id: NodeId, key: [u8; 32], neighbour: Option<SocketAddr>) {
        let allowed = vec![address(id), Ipv4Addr::new(192, 168, 0, id as u8)];
        let update = Update::Peer {
            id,
            key,
            allowed,
            neighbour,
        };
        self.updates.update(update).await;
        self.processors.sync_workers().await;
    }

    async fn send(&mut self, packet: packet::Packet) {
        self.processors.process_input(packet).await;
    }

    async fn next(&mut self) -> Vec<u8> {
        let wait = async {
            loop {
                match self.delivered.recv().await.unwrap() {
                    LocalInterfaceMessage::WritePacket(p) => return p.bytes().to_vec(),
                    LocalInterfaceMessage::WriteRun(Some(run)) => {
                        return run.into_packets().next().unwrap().bytes().to_vec();
                    }
                    LocalInterfaceMessage::WriteRun(None) => {}
                }
            }
        };
        timeout(Duration::from_secs(5), wait).await.expect("lost")
    }

    /// The next hop, bytes and lower half of the flow ID of the first metric.
    async fn metric(&mut self) -> (NodeId, u64, u64) {
        let wait = async {
            loop {
                if let DataplaneToController::Metrics { metrics } =
                    self.reports.recv().await.unwrap()
                {
                    assert_eq!(metrics.len(), 1);
                    let m = &metrics[0];
                    assert_eq!(m.local_node_id, self.id);
                    let ports = u128::from_be_bytes(m.flow_id) as u64;
                    return (m.remote_node_id, m.bytes, ports);
                }
            }
        };
        timeout(Duration::from_secs(5), wait).await.unwrap()
    }
}

/// Copies the messages between two nodes, and says what each of them must dial.
struct Tap {
    ends: [SocketAddr; 2],
    seen: mpsc::UnboundedReceiver<Vec<u8>>,
    right: Arc<tokio::net::UdpSocket>,
    _task: AbortOnDropHandle<()>,
}

impl Tap {
    async fn new(a: SocketAddr, b: SocketAddr) -> Self {
        let left = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let right = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let ends = [left.local_addr().unwrap(), right.local_addr().unwrap()];
        let (copy, seen) = mpsc::unbounded_channel();
        let wire = right.clone();
        let task = async move {
            let (mut x, mut y) = ([0; 2048], [0; 2048]);
            loop {
                let (bytes, out, to) = tokio::select! {
                    n = left.recv(&mut x) => (&x[..n.unwrap()], &*wire, b),
                    n = wire.recv(&mut y) => (&y[..n.unwrap()], &left, a),
                };
                let _ = copy.send(bytes.to_vec());
                out.send_to(bytes, to).await.unwrap();
            }
        };
        let _task = AbortOnDropHandle::new(tokio::spawn(task));
        Self {
            ends,
            seen,
            right,
            _task,
        }
    }

    async fn link(a: &Node, b: &Node) -> Self {
        let tap = Self::new(a.socket, b.socket).await;
        a.know(b.id, b.key, Some(tap.ends[0])).await;
        b.know(a.id, a.key, Some(tap.ends[1])).await;
        tap
    }

    fn take(&mut self) -> Vec<Vec<u8>> {
        std::iter::from_fn(|| self.seen.try_recv().ok()).collect()
    }
}

fn path(route_id: usize, ends: [NodeId; 2], next: NodeId) -> RoutingTableEntry {
    RoutingTableEntry {
        route_id,
        next_hops: vec![next],
        src_node_id: ends[0],
        dst_node_id: ends[1],
        forward_mode: RouteForwardingMode::Unicast,
    }
}

fn direct(node: NodeId) -> Vec<RoutingTableEntry> {
    let ways = [[1, 2], [2, 1], [1, 3], [3, 1]];
    let ways = ways.into_iter().enumerate();
    ways.filter(|(_, ends)| ends.contains(&node))
        .map(|(i, ends)| path(i + 1, ends, ends[1]))
        .collect()
}

fn hides_the_text(messages: &[Vec<u8>]) -> bool {
    messages
        .iter()
        .all(|m| !m.windows(TEXT.len()).any(|w| w == TEXT))
}

#[tokio::test]
async fn only_without_encryption_does_the_wire_show_packets_up_to_the_mtu() {
    for (encrypted, short, long) in [(true, 80 + 32, 1280 + 32), (false, 28 + 78, 28 + 1280)] {
        exchange(encrypted, short, long).await;
    }
}

async fn exchange(encrypted: bool, short: usize, long: usize) {
    let mut a = Node::on(Home::workers(), 1, &direct(1), encrypted).await;
    let mut b = Node::on(Home::workers(), 2, &direct(2), encrypted).await;
    let mut tap = Tap::link(&a, &b).await;
    a.send(text(1, 2, TEXT)).await;
    assert_eq!(b.next().await, text(1, 2, TEXT).bytes());
    b.send(text(2, 1, TEXT)).await;
    assert_eq!(a.next().await, text(2, 1, TEXT).bytes());
    let sent = text(1, 2, TEXT);
    assert_eq!(a.metric().await, (2, 78, sent.flow_id as u64));

    let messages = tap.take();
    assert!(messages.iter().any(|m| m.len() == short));
    assert_eq!(hides_the_text(&messages), encrypted);
    let clear = |m: &Vec<u8>| m[..4] == [5, 0x40, 8, 0];
    let bare = |m: &Vec<u8>| m[0] < 5;
    assert!(
        messages
            .iter()
            .all(|m| bare(m) == encrypted && clear(m) != encrypted)
    );

    a.send(text(1, 2, &[1; 1241])).await;
    a.send(text(1, 2, &[2; 1240])).await;
    assert_eq!(b.next().await, text(1, 2, &[2; 1240]).bytes());
    let longest = tap.take().iter().map(Vec::len).max();
    assert_eq!(longest, Some(long));
}

#[tokio::test]
async fn without_encryption_the_largest_packet_arrives_after_small_ones() {
    let a = &mut Node::sized(Home::workers(), 1, &direct(1), false, 9000).await;
    let mut b = Node::sized(Home::workers(), 2, &direct(2), false, 9000).await;
    a.know(2, b.key, Some(b.socket)).await;
    b.know(1, a.key, Some(a.socket)).await;
    // More than one receive buffer in total, so it has to be refilled.
    for size in [1360, 1360, 8960, 20, 8960].repeat(8) {
        let sent = text(1, 2, &vec![7; size]);
        a.send(sent.clone()).await;
        assert_eq!(b.next().await, sent.bytes());
    }
}

fn chain(node: NodeId) -> Vec<RoutingTableEntry> {
    let next = |to: NodeId| {
        if to > node {
            node + 1
        } else {
            to.max(node - 1)
        }
    };
    let hop = |to| if to == node { node } else { next(to) };
    vec![path(7, [1, 3], hop(3)), path(8, [3, 1], hop(1))]
}

/// Nodes 1 and 3 with node 2 as their relay.
async fn line(encrypted: bool) -> ([Node; 3], [Tap; 2]) {
    let mut a = Node::on(Home::workers(), 1, &chain(1), encrypted).await;
    let relay = Node::on(Home::workers(), 2, &chain(2), encrypted).await;
    let mut b = Node::on(Home::workers(), 3, &chain(3), encrypted).await;
    let mut first = Tap::link(&a, &relay).await;
    a.know(3, b.key, None).await;
    if encrypted {
        a.send(text(1, 3, b"on the old route")).await;
        // Its handshake with node 3 goes to the relay, so the packet waits by now.
        while first.seen.recv().await.unwrap()[0] != 5 {}
    }
    a.updates.update(Update::Routes(chain(1))).await;
    b.know(1, a.key, None).await;
    let second = Tap::link(&relay, &b).await;
    b.send(text(3, 1, TEXT)).await;
    assert_eq!(a.next().await, text(3, 1, TEXT).bytes());
    ([a, relay, b], [first, second])
}

#[tokio::test]
async fn a_relay_forwards_packets_that_it_cannot_read() {
    let ([mut a, mut relay, mut b], [mut first, mut second]) = line(true).await;
    a.send(text(1, 3, TEXT)).await;
    assert_eq!(b.next().await, text(1, 3, TEXT).bytes());

    // The source knows the packet. The relay sees its padded length and no ports.
    assert_eq!(a.metric().await, (2, 78, text(1, 3, TEXT).flow_id as u64));
    assert_eq!(b.metric().await, (2, 78, text(3, 1, TEXT).flow_id as u64));
    let DataplaneToController::Metrics { mut metrics } = relay.reports.recv().await.unwrap() else {
        panic!()
    };
    metrics.sort_by_key(|m| m.remote_node_id);
    let seen: Vec<_> = metrics
        .iter()
        .map(|m| (m.remote_node_id, m.bytes, m.flow_id))
        .collect();
    let flow = |src, dst| packet::Packet::lossless_flow_id(address(src), address(dst), 0);
    let [back, there] = [flow(3, 1), flow(1, 3)].map(u128::to_be_bytes);
    assert_eq!(seen, [(1, 80, back), (3, 80, there)]);
    assert!(relay.delivered.try_recv().is_err());

    let messages = [first.take(), second.take()].concat();
    let sealed = |m: &&Vec<u8>| m.len() == 28 + 80 + 32 && m[..4] == [5, 0x40, 0x7a, 0x12];
    let labels: Vec<_> = messages.iter().filter(sealed).map(|m| &m[20..28]).collect();
    assert_eq!(labels.len(), 4);
    // A label must not come from the flow alone, or a relay could test guesses.
    let ([mut a, _relay, mut b], [mut first, _second]) = line(true).await;
    a.send(text(1, 3, TEXT)).await;
    b.next().await;
    let again = first.take();
    let mut again = again.iter().filter(sealed).map(|m| &m[20..28]);
    assert!(
        again
            .next_back()
            .is_some_and(|label| !labels.contains(&label))
    );
    assert!(hides_the_text(&messages));
}

/// A message as nodes without encryption send it.
fn clear(path: u32, ends: [u32; 2], packet: &packet::Packet) -> Vec<u8> {
    let [source, destination] = ends;
    let header = Header {
        path,
        source,
        destination,
        ..TEST_HEADER
    };
    [&header.to_bytes()[..], packet.bytes()].concat()
}

#[tokio::test]
async fn neither_mode_takes_or_forwards_messages_of_the_other() {
    for encrypted in [true, false] {
        let ([mut a, mut relay, mut b], [mut first, mut second]) = line(encrypted).await;
        a.send(text(1, 3, TEXT)).await;
        b.next().await;
        let forged = text(1, 3, b"forged");
        let mut foreign = vec![];
        if encrypted {
            foreign.push(clear(7, [1, 3], &forged));
            foreign.push(clear(7, [1, 2], &text(1, 2, b"forged")));
            foreign.push(forged.bytes().to_vec());
        } else {
            // With encryption, node 3 would answer this request.
            let mut peer = super::Peers::new(StaticSecret::random(), vec![], 1280, 100);
            b.know(1, peer.public.to_bytes(), None).await;
            peer.install(3, b.key.into(), None, vec![]);
            let request = peer.tunnel(3).format_handshake_initiation(true);
            let request: Packet = request.unwrap().into();
            for message in [&request[..], &[4, 0, 0, 0].repeat(24)] {
                let mut wrapped = [&clear(7, [1, 3], &forged)[..Header::LEN], message].concat();
                wrapped[2..4].copy_from_slice(&WIREGUARD.to_be_bytes());
                foreign.extend([message.to_vec(), wrapped]);
            }
        }
        let _ = (first.take(), second.take());
        // They come from the address of the neighbour that the session belongs to.
        for message in &foreign {
            first.right.send_to(message, relay.socket).await.unwrap();
            second.right.send_to(message, b.socket).await.unwrap();
        }
        a.send(text(1, 3, b"behind them")).await;
        assert_eq!(b.next().await, text(1, 3, b"behind them").bytes());
        assert!(b.delivered.try_recv().is_err() && relay.delivered.try_recv().is_err());
        // Nobody answered or passed them on, and nobody changed the mode.
        let sent = [first.take(), second.take()].concat();
        assert_eq!(sent.len(), 2, "{sent:?}");
        let kind = if encrypted { WIREGUARD } else { IPV4 }.to_be_bytes();
        assert!(sent.iter().all(|m| m[..2] == [5, 0x40] && m[2..4] == kind));
    }
}

#[tokio::test]
async fn without_encryption_a_relay_reports_the_exact_flow_and_size() {
    let (mut nodes, _taps) = line(false).await;
    let flow = text(3, 1, TEXT).flow_id as u64;
    assert_eq!(nodes[1].metric().await, (1, 78, flow));
}

#[tokio::test]
async fn without_encryption_only_whole_packets_from_a_neighbour_on_its_path_arrive() {
    let a = Node::on(Home::workers(), 1, &direct(1), false).await;
    let mut b = Node::on(Home::workers(), 2, &direct(2), false).await;
    let tap = Tap::link(&a, &b).await;
    let bad = clear(1, [1, 2], &text(1, 2, b"bad"));
    let mut messages: Vec<_> = [0, 1, 27, 28, 47, bad.len() - 1]
        .map(|len| bad[..len].to_vec())
        .into();
    messages.push([&bad[..], &[0]].concat());
    // Version, critical option, hops, inner version, header length, total length.
    for (index, value) in [(0, 0x45), (8, 0), (12, 0), (28, 0x65), (28, 0x44), (31, 99)] {
        let mut message = bad.clone();
        message[index] = value;
        messages.push(message);
    }
    messages.push(clear(99, [1, 2], &text(1, 2, b"bad")));
    messages.push(clear(1 << 23, [1, 2], &text(1, 2, b"bad")));
    messages.push(clear(1, [3, 2], &text(1, 2, b"bad")));
    messages.push(clear(1, [1, 2], &text(3, 2, b"bad")));
    messages.push(clear(1, [1, 2], &text(1, 2, &[0; 1241])));
    for message in messages {
        tap.right.send_to(&message, b.socket).await.unwrap();
    }
    let stranger = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    stranger.send_to(&bad, b.socket).await.unwrap();
    let good = text(1, 2, TEXT);
    let message = clear(1, [1, 2], &good);
    tap.right.send_to(&message, b.socket).await.unwrap();
    assert_eq!(b.next().await, good.bytes());
    assert!(b.delivered.try_recv().is_err());
}

#[tokio::test]
async fn a_restarted_neighbour_replaces_its_old_key_at_the_same_address() {
    for encrypted in [true, false] {
        restart(encrypted).await;
    }
}

async fn restart(encrypted: bool) {
    let mut a = Node::on(Home::workers(), 1, &direct(1), encrypted).await;
    let old = Node::on(Home::workers(), 2, &direct(2), encrypted).await;
    let tap = Tap::link(&a, &old).await;
    let mut new = Node::on(Home::workers(), 2, &direct(2), encrypted).await;
    let moved = Tap::new(a.socket, new.socket).await;
    new.know(1, a.key, Some(moved.ends[1])).await;
    a.know(2, new.key, Some(moved.ends[0])).await;
    drop((tap, old));
    a.send(text(1, 2, TEXT)).await;
    assert_eq!(new.next().await, text(1, 2, TEXT).bytes());
    new.send(text(2, 1, TEXT)).await;
    assert_eq!(a.next().await, text(2, 1, TEXT).bytes());
    if !encrypted {
        return; // Nothing proves which node sends from an address.
    }
    // Node 2 left, and its key registered again under a free ID.
    a.know(3, new.key, Some(moved.ends[0])).await;
    new.send(text(2, 1, TEXT)).await;
    a.send(text(1, 2, TEXT)).await;
    a.updates.update(Update::Routes(direct(1))).await;
    assert!(a.delivered.try_recv().is_err() && new.delivered.try_recv().is_err());
}

const CLIENT: NodeId = 200;

async fn entry() -> Node {
    let config = LocalConfig {
        node_id: 1,
        entry: Some(1),
        local_address: address(1),
        local_netmask: Ipv4Addr::new(255, 255, 255, 0),
        num_packet_processors: 1,
        public_network_port: "0".into(),
        private_network_port: "0".into(),
        ..Default::default()
    };
    Node::with(Home::workers(), config, &[]).await
}

fn tailnet_client(number: NodeId, key: [u8; 32], endpoint: Option<SocketAddr>) -> TailnetClient {
    TailnetClient {
        number,
        node_key: format!("nodekey:{}", hex::encode(key)),
        disco_key: None,
        endpoint: endpoint.map(|e| e.to_string()),
    }
}

/// They may open port 443 of node 1.
fn clients(clients: Vec<TailnetClient>) -> ControllerToDataplane {
    let access = Access {
        clients: clients.iter().map(|c| c.number).collect(),
        private: vec![],
        internet: None,
        nodes: vec![NodeAccess {
            first: 1,
            last: 1,
            services: vec![(6, 443, 443)],
        }],
    };
    ControllerToDataplane::SetClients {
        clients,
        access: Some(vec![access]),
    }
}

/// The first packet of a TCP connection, which only a rule lets pass.
fn connect(from: NodeId, to: NodeId, port: u16) -> packet::Packet {
    let packet = packet::Packet::build_ipv4_tcp_packet(address(from), 9, address(to), port, b"");
    let mut bytes = packet.bytes().to_vec();
    bytes[33] = 2; // SYN
    packet::Packet::from_vec(bytes)
}

#[tokio::test]
async fn an_entry_applies_the_rules_of_the_controller_in_both_directions() {
    let mut entry = entry().await;
    let ways = [path(1, [CLIENT, 1], 1), path(2, [1, CLIENT], CLIENT)];
    let mut client = Node::new(CLIENT, &ways).await;
    let message = clients(vec![tailnet_client(
        CLIENT,
        client.key,
        Some(client.socket),
    )]);
    ControllerInterfaceHandle::receive(entry.updates.clone(), message).await;
    // The first handshake comes at once, and the entry must know the client by then. Like
    // Tailscale's client, this one takes packets of all nodes from the entry.
    let peer = Update::Peer {
        id: 1,
        key: entry.key,
        allowed: vec![address(1), address(2)],
        neighbour: Some(entry.socket),
    };
    client.updates.update(peer).await;
    // The refused packet goes first, so it would also arrive first.
    client.send(connect(CLIENT, 1, 80)).await;
    client.send(connect(CLIENT, 1, 443)).await;
    assert_eq!(entry.next().await, connect(CLIENT, 1, 443).bytes());
    // Node 2 shares no grant with the client.
    entry.send(connect(2, CLIENT, 9)).await;
    entry.send(connect(1, CLIENT, 9)).await;
    assert_eq!(client.next().await, connect(1, CLIENT, 9).bytes());
}

/// A Tailscale client that has only the relay.
struct Relayed {
    peers: super::Peers,
    stream: derp::tests::Stream,
}

impl Relayed {
    fn key(&self) -> [u8; 32] {
        self.peers.public.to_bytes()
    }

    async fn send(&mut self, message: &[u8]) {
        let key = self.key();
        derp::tests::send(&mut self.stream, 5, &[&key, message]).await;
    }

    async fn read(&mut self) -> Packet {
        let (kind, body) = derp::tests::read(&mut self.stream).await;
        assert_eq!((kind, &body[..32]), (4, &self.key()[..]));
        Packet::copy_from(&body[32..])
    }

    async fn handshake(&mut self) {
        let init = self.peers.tunnel(1).format_handshake_initiation(true);
        let init = init.unwrap();
        self.peers.indices.insert(init.sender_idx.get(), (1, true));
        self.send(&Packet::from(init)).await;
        let reply = self.read().await;
        self.peers.start_turn();
        let from = (0, (Ipv4Addr::LOCALHOST, 0).into());
        let confirm = match self.peers.receive(from, None, reply).unwrap().1 {
            gotatun_noise::TunnResult::WriteToNetwork(confirm) => Packet::from(confirm),
            _ => panic!("no session"),
        };
        self.send(&confirm).await;
    }

    async fn send_ip(&mut self, packet: &packet::Packet) {
        let sealed = self.peers.seal(1, Packet::copy_from(packet.bytes()));
        self.send(&sealed.unwrap()).await;
    }

    async fn next_ip(&mut self) -> Vec<u8> {
        let message = self.read().await;
        let from = (0, (Ipv4Addr::LOCALHOST, 0).into());
        match self.peers.receive(from, None, message).unwrap().1 {
            gotatun_noise::TunnResult::WriteToTunnel(ip) => ip.to_vec(),
            _ => panic!("no packet"),
        }
    }
}

/// An entry with its relay, and a client that reaches it only there.
async fn relayed_client(others: Vec<TailnetClient>) -> (Node, TestRelay, Relayed) {
    let entry = entry().await;
    let mut peers = super::Peers::new(StaticSecret::random(), vec![address(CLIENT)], 1280, 100);
    let way = Some((0, entry.socket));
    peers.install(1, entry.key.into(), way, vec![address(1)]);
    let list = [
        others,
        vec![tailnet_client(CLIENT, peers.public.to_bytes(), None)],
    ]
    .concat();
    ControllerInterfaceHandle::receive(entry.updates.clone(), clients(list)).await;
    let relay = TestRelay::new().await;
    let message = || ControllerToDataplane::SetRelay {
        servers: vec![relay.server.clone()],
    };
    ControllerInterfaceHandle::receive(entry.updates.clone(), message()).await;
    let (key, stream) = relay.accept().await;
    assert_eq!(key, entry.key);
    // The same servers again leave the connection alone.
    ControllerInterfaceHandle::receive(entry.updates.clone(), message()).await;
    (entry, relay, Relayed { peers, stream })
}

#[tokio::test]
async fn a_client_reaches_the_entry_over_the_relay_and_the_rules_count_there_too() {
    let (mut entry, _relay, mut client) = relayed_client(vec![]).await;
    client.handshake().await;
    client.send_ip(&connect(CLIENT, 1, 80)).await;
    client.send_ip(&connect(CLIENT, 1, 443)).await;
    assert_eq!(entry.next().await, connect(CLIENT, 1, 443).bytes());
    entry.send(connect(2, CLIENT, 9)).await;
    entry.send(connect(1, CLIENT, 9)).await;
    assert_eq!(client.next_ip().await, connect(1, CLIENT, 9).bytes());
    let (hop, bytes, _) = entry.metric().await;
    assert_eq!((hop, bytes), (CLIENT, 40));
}

/// What a client seals its disco messages with.
struct DiscoClient {
    own: crypto_box::PublicKey,
    shared: crypto_box::SalsaBox,
    entry: [u8; 32],
}

impl DiscoClient {
    /// These machines, and no others, are the entry's clients now. Each one is a node key and the
    /// secret of the disco key that it reports.
    async fn known<const N: usize>(entry: &Node, keys: [([u8; 32], u8); N]) -> [Self; N] {
        let mut list = vec![];
        let machines = std::array::from_fn(|i| {
            let secret = crypto_box::SecretKey::from([keys[i].1; 32]);
            let own = secret.public_key();
            let mut client = tailnet_client(CLIENT + i, keys[i].0, None);
            client.disco_key = Some(format!("discokey:{}", hex::encode(own.as_bytes())));
            list.push(client);
            Self {
                own,
                shared: crypto_box::SalsaBox::new(&entry.key.into(), &secret),
                entry: entry.key,
            }
        });
        ControllerInterfaceHandle::receive(entry.updates.clone(), clients(list)).await;
        machines
    }

    fn seal(&self, plain: &[u8]) -> Vec<u8> {
        let header = [b"TS\xf0\x9f\x92\xac", &self.own.as_bytes()[..]].concat();
        [header, disco::seal(&self.shared, plain)].concat()
    }

    fn open(&self, message: &[u8]) -> Vec<u8> {
        assert_eq!(message[6..38], self.entry);
        disco::open(&self.shared, &message[38..]).unwrap()
    }
}

async fn datagram(socket: &tokio::net::UdpSocket) -> (Vec<u8>, SocketAddr) {
    let mut bytes = [0; 200];
    let received = timeout(Duration::from_secs(5), socket.recv_from(&mut bytes)).await;
    let (len, from) = received.expect("no datagram").unwrap();
    (bytes[..len].to_vec(), from)
}

#[tokio::test]
async fn until_a_client_answers_over_the_relay_its_known_address_gets_a_copy() {
    let (mut entry, _relay, mut client) = relayed_client(vec![]).await;
    let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let known = tailnet_client(CLIENT, client.key(), udp.local_addr().ok());
    ControllerInterfaceHandle::receive(entry.updates.clone(), clients(vec![known])).await;
    let start = tokio::time::Instant::now();
    entry.send(connect(1, CLIENT, 9)).await;
    let relayed = client.read().await;
    let mut copy = [0; 200];
    let len = timeout(Duration::from_secs(5), udp.recv(&mut copy)).await;
    let len = len.expect("no copy").unwrap();
    assert_eq!((copy[0], &copy[..len]), (1, &relayed[..]));
    // Concurrent copies can give a stock client two different pending sessions.
    assert!(start.elapsed() >= Duration::from_millis(100));
}

#[tokio::test]
async fn a_silent_direct_client_gets_a_probe_over_the_relay_when_it_moves_without_a_report() {
    let (mut entry, _relay, mut client) = relayed_client(vec![]).await;
    let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client.handshake().await;
    let request = connect(CLIENT, 1, 443);
    client.send_ip(&request).await;
    assert_eq!(entry.next().await, request.bytes());
    let sealed = client
        .peers
        .seal(1, Packet::copy_from(request.bytes()))
        .unwrap();
    udp.send_to(&sealed, entry.socket).await.unwrap();
    assert_eq!(entry.next().await, request.bytes());

    // The last good address no longer works. The set of reported addresses hasn't changed.
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(250)).await;
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(1250)).await;
    tokio::task::yield_now().await;
    tokio::time::resume();
    entry.send(connect(1, CLIENT, 9)).await;
    let direct = datagram(&udp).await.0;
    assert_eq!(direct[0], 4);
    let backup = timeout(Duration::from_secs(1), client.read())
        .await
        .unwrap();
    assert_eq!(direct, &backup[..]);
}

#[tokio::test]
async fn a_client_of_the_relay_gets_its_packets_directly_while_there_is_no_relay() {
    for closed in [true, false] {
        let (mut entry, _relay, mut client) = relayed_client(vec![]).await;
        let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let known = tailnet_client(CLIENT, client.key(), udp.local_addr().ok());
        ControllerInterfaceHandle::receive(entry.updates.clone(), clients(vec![known])).await;
        client.handshake().await;
        client.send_ip(&connect(CLIENT, 1, 443)).await;
        assert_eq!(entry.next().await, connect(CLIENT, 1, 443).bytes());
        // Neither relay admits the entry from here on.
        let other = TestRelay::new().await;
        if closed {
            drop(client);
        } else {
            let servers = vec![other.server.clone()];
            let message = ControllerToDataplane::SetRelay { servers };
            ControllerInterfaceHandle::receive(entry.updates.clone(), message).await;
        }
        let arrives = async {
            let mut message = [0; 200];
            loop {
                entry.send(connect(1, CLIENT, 9)).await;
                let wait = timeout(Duration::from_millis(50), udp.recv(&mut message));
                if wait.await.is_ok() {
                    break;
                }
            }
        };
        let arrived = timeout(Duration::from_secs(5), arrives).await;
        assert!(arrived.is_ok(), "closed: {closed}");
    }
}

#[tokio::test]
async fn pings_are_answered_on_the_way_they_came() {
    let (entry, _relay, mut client) = relayed_client(vec![]).await;
    let [disco] = DiscoClient::known(&entry, [(client.key(), 8)]).await;
    let ping = |number| disco.seal(&[&[1, 0][..], &[number; 12]].concat());
    let pong = |number| [&[2, 0][..], &[number; 12]].concat();
    let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    udp.send_to(&ping(5), entry.socket).await.unwrap();
    assert_eq!(disco.open(&datagram(&udp).await.0)[..14], pong(5));
    client.send(&ping(6)).await;
    assert_eq!(disco.open(&client.read().await)[..14], pong(6));
}

/// The relay tells the entry that its address is 203.0.113.5:7000.
async fn answer_stun(socket: &tokio::net::UdpSocket, entry: SocketAddr) {
    let (question, from) = datagram(socket).await;
    assert_eq!(from, entry);
    // Under the mask of STUN.
    let address = [0, 1, 0x3a, 0x4a, 0xea, 0x12, 0xd5, 0x47];
    let head = [&[1, 1, 0, 12], &question[4..20], &[0, 0x20, 0, 8]].concat();
    let answer = [&head[..], &address].concat();
    socket.send_to(&answer, from).await.unwrap();
}

#[tokio::test]
async fn a_client_that_calls_hears_the_outer_address_of_the_socket_for_clients() {
    let (entry, relay, mut client) = relayed_client(vec![]).await;
    let machines = [(client.key(), 8), ([4; 32], 9)];
    let [disco, second] = DiscoClient::known(&entry, machines).await;
    client.send(&disco.seal(&[3, 0])).await;
    answer_stun(&relay.stun, entry.socket).await;
    let call = disco.open(&client.read().await);
    assert_eq!(call[..2], [3, 0]);
    assert_eq!(call[12..], [255, 255, 203, 0, 113, 5, 0x1b, 0x58]);

    // The entry knows its address now, and has no question for the next client.
    let message = second.seal(&[3, 0]);
    derp::tests::send(&mut client.stream, 5, &[&[4; 32], &message]).await;
    let (_, message) = derp::tests::read(&mut client.stream).await;
    let (to, message) = message.split_at(32);
    assert_eq!((to, second.open(message)), (&[4; 32][..], call));
}

#[tokio::test]
async fn a_client_that_reports_the_disco_key_of_another_gets_no_answer_in_its_place() {
    for position in [0, 1] {
        let (entry, relay, mut client) = relayed_client(vec![]).await;
        let mut machines = [([4; 32], 8); 2];
        machines[position].0 = client.key();
        let [disco, _] = DiscoClient::known(&entry, machines).await;
        client.send(&disco.seal(&[3, 0])).await;
        answer_stun(&relay.stun, entry.socket).await;
        assert_eq!(disco.open(&client.read().await)[..2], [3, 0]);
    }
}

#[tokio::test]
async fn a_relay_that_never_reads_holds_up_neither_the_entry_nor_clients_on_udp() {
    const NEAR: NodeId = 201;
    let ways = [path(1, [NEAR, 1], 1), path(2, [1, NEAR], NEAR)];
    let mut near = Node::new(NEAR, &ways).await;
    let known = tailnet_client(NEAR, near.key, None);
    let (mut entry, _relay, mut client) = relayed_client(vec![known]).await;
    near.know(1, entry.key, Some(entry.socket)).await;
    client.handshake().await;
    client.send_ip(&connect(CLIENT, 1, 443)).await;
    assert_eq!(entry.next().await, connect(CLIENT, 1, 443).bytes());

    // From here on nobody reads the relay's side. This is more than all buffers hold.
    let large = text(1, CLIENT, &[0; 1200]);
    for i in 0..40_000 {
        entry.send(large.clone()).await;
        if i % 1000 == 0 {
            near.send(connect(NEAR, 1, 443)).await;
            assert_eq!(entry.next().await, connect(NEAR, 1, 443).bytes());
            entry.send(connect(1, NEAR, 9)).await;
            assert_eq!(near.next().await, connect(1, NEAR, 9).bytes());
        }
    }
    // The connection still stands, so the client was cut off by nothing but the relay.
    client.send_ip(&connect(CLIENT, 1, 443)).await;
    assert_eq!(entry.next().await, connect(CLIENT, 1, 443).bytes());
}

#[tokio::test]
async fn unusable_keys_and_a_silent_neighbour_leave_the_other_link_alone() {
    let mut a = Node::new(1, &direct(1)).await;
    let mut b = Node::new(3, &direct(3)).await;
    let silent = UdpSocket::bind("127.0.0.1:0").unwrap();
    let to = silent.local_addr().unwrap();
    let mut low_order = [0; 32];
    for first in [0, 1] {
        low_order[0] = first;
        a.know(2, low_order, Some(to)).await;
    }
    a.know(2, a.key, Some(to)).await;
    silent.set_nonblocking(true).unwrap();
    assert!(silent.recv(&mut [0; 200]).is_err(), "answered a bad key");

    let key = PublicKey::from(&StaticSecret::random()).to_bytes();
    a.know(2, key, Some(to)).await;
    let _tap = Tap::link(&a, &b).await;
    for _ in 0..5000 {
        a.send(text(1, 2, TEXT)).await;
        tokio::task::yield_now().await;
    }
    a.send(text(1, 3, TEXT)).await;
    assert_eq!(b.next().await, text(1, 3, TEXT).bytes());
}

#[tokio::test]
async fn relayed_messages_need_a_neighbour_and_an_installed_path_that_ends_here() {
    let mut routes = chain(3);
    routes.push(path(9, [1, 3], 2)); // Not for this node.
    let b = Node::new(3, &routes).await;
    let relay = Node::new(2, &chain(2)).await;
    let mut tap = Tap::link(&relay, &b).await;
    let mut a = super::Peers::new(StaticSecret::random(), vec![address(1)], 1280, 100);
    b.know(1, a.public.to_bytes(), None).await;
    a.install(3, b.key.into(), None, vec![address(3)]);

    let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let answers = async |a: &mut super::Peers, tap: &mut Tap, path, hops, neighbour: bool| {
        a.start_turn();
        let init: Packet = a
            .tunnel(3)
            .format_handshake_initiation(true)
            .unwrap()
            .into();
        let header = Header {
            kind: WIREGUARD,
            path,
            hops,
            source: 1,
            destination: 3,
            label: 0,
        };
        let message = [&header.to_bytes()[..], &init].concat();
        tap.take();
        if neighbour {
            // The relay itself would refuse the bad ones, so take its place on the wire.
            tap.right.send_to(&message, b.socket).await.unwrap();
        } else {
            udp.send_to(&message, b.socket).await.unwrap();
        }
        // The fence shows that the owner has read the message.
        udp.send_to(&[9; 9], b.socket).await.unwrap();
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
        let answers = tap.take();
        answers
            .iter()
            .any(|m| m.len() == 28 + 92 && m[..2] == [5, 0x40])
    };
    assert!(!answers(&mut a, &mut tap, 7, 1, false).await);
    assert!(!answers(&mut a, &mut tap, 9, 1, true).await);
    assert!(!answers(&mut a, &mut tap, 6, 1, true).await);
    assert!(!answers(&mut a, &mut tap, 7, 0, true).await);
    assert!(answers(&mut a, &mut tap, 7, 1, true).await);
}

#[tokio::test]
async fn a_link_with_only_relayed_packets_renews_its_session_in_time() {
    let ([mut a, _relay, mut b], _taps) = line(true).await;
    a.send(text(1, 3, TEXT)).await;
    b.next().await;
    tokio::time::pause();
    for second in 0..430 {
        mock_instant::thread_local::MockClock::advance(Duration::from_secs(1));
        tokio::time::advance(Duration::from_secs(1)).await;
        a.send(text(1, 3, TEXT)).await;
        let arrived = async {
            for _ in 0..20_000 {
                if b.delivered.try_recv().is_ok() {
                    return true;
                }
                tokio::task::yield_now().await;
            }
            false
        };
        assert!(arrived.await, "nothing arrived in second {second}");
    }
}

/// A request that a new neighbour of the hub sends from this address.
async fn request(hub: &Node, id: NodeId, from: SocketAddr) -> Packet {
    let mut peer = super::Peers::new(StaticSecret::random(), vec![address(id)], 1280, 100);
    hub.know(id, peer.public.to_bytes(), Some(from)).await;
    peer.install(1, hub.key.into(), None, vec![address(1)]);
    let request = peer.tunnel(1).format_handshake_initiation(true);
    Packet::from(request.unwrap())
}

#[tokio::test]
async fn requests_that_arrive_together_are_all_answered() {
    let hub = Node::new(1, &direct(1)).await;
    let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut requests = vec![];
    for id in 2..12 {
        requests.push(request(&hub, id, udp.local_addr().unwrap()).await);
    }
    for request in requests {
        udp.send_to(&request, hub.socket).await.unwrap();
    }
    let answers = async {
        let mut left = 10;
        while left > 0 {
            let mut message = [0; 200];
            udp.recv(&mut message).await.unwrap();
            left -= usize::from(message[0] == 2);
        }
    };
    timeout(Duration::from_secs(5), answers)
        .await
        .expect("no answer");
}

#[tokio::test]
async fn rubbish_does_not_hold_up_the_requests_behind_it() {
    let hub = Node::new(1, &direct(1)).await;
    let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let from = udp.local_addr().unwrap();
    let mut requests = vec![];
    for id in 2..5 {
        requests.push(request(&hub, id, from).await);
    }
    let mut rubbish = requests[0][..].to_vec();
    rubbish[147] ^= 1;
    rubbish[120] ^= 1;
    // The hub reads these 16 in one turn, and that turn affords only the first.
    udp.try_send_to(&requests[0], hub.socket).unwrap();
    for _ in 0..14 {
        udp.try_send_to(&rubbish, hub.socket).unwrap();
    }
    udp.try_send_to(&requests[1], hub.socket).unwrap();
    let answers = async {
        for (i, request) in requests.iter().enumerate() {
            let mut answer = [0; 200];
            while answer[0] != 2 {
                udp.recv(&mut answer).await.unwrap(); // The hub sends requests too.
            }
            assert_eq!(answer[8..12], request[4..8], "answer {i}");
            if i == 0 {
                udp.send_to(&requests[2], hub.socket).await.unwrap();
            }
        }
    };
    timeout(Duration::from_secs(5), answers).await.unwrap();
}

fn own_thread() -> Home {
    Home::start_until("wireguard", std::future::pending()).unwrap()
}

/// Returns when the thread's runtime is gone.
async fn ended(thread: tokio::runtime::Handle) {
    let task = thread.spawn(std::future::pending::<()>());
    let result = timeout(Duration::from_secs(5), task).await.unwrap();
    assert!(result.unwrap_err().is_cancelled());
}

#[test]
fn the_owner_has_its_own_thread_and_frees_its_port_with_the_node() {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_all().build().unwrap();
    let udp = UdpSocket::bind("127.0.0.1:0").unwrap();
    let from = udp.local_addr().unwrap();
    let (hub, request) = runtime.block_on(async {
        let hub = Node::on(own_thread(), 1, &direct(1), true).await;
        let request = request(&hub, 2, from).await;
        (hub, request)
    });
    // Nothing runs the node's own tasks now.
    udp.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    udp.send_to(&request, hub.socket).unwrap();
    let mut answer = [0; 200];
    while answer[0] != 2 {
        udp.recv(&mut answer).expect("no answer");
    }
    drop(runtime);
    UdpSocket::bind(("0.0.0.0", hub.socket.port())).unwrap();
}

#[tokio::test]
async fn the_thread_ends_with_its_owner() {
    for aborted in [true, false] {
        let home = own_thread();
        let thread = home.runtime.clone();
        let hub = Node::on(home, 1, &direct(1), true).await;
        if aborted {
            drop(hub.task);
        } else {
            drop(hub.updates);
        }
        ended(thread).await;
        UdpSocket::bind(("0.0.0.0", hub.socket.port())).unwrap();
    }
}

#[tokio::test]
async fn a_socket_that_cannot_be_set_up_is_an_error_and_ends_the_thread() {
    let file = std::fs::File::open("Cargo.toml").unwrap();
    let not_a_socket = UdpSocket::from(std::os::fd::OwnedFd::from(file));
    let config = LocalConfig::default();
    let processors = ProcessorHandle::new(config.clone());
    let reporter = ControllerReporterHandle::new(ControllerInterfaceHandle::test_handle().0, 1);
    let home = own_thread();
    let thread = home.runtime.clone();
    let secret = StaticSecret::random();
    let result = start(
        home,
        config,
        secret,
        vec![not_a_socket],
        processors,
        reporter,
    );
    assert!(result.err().unwrap().starts_with("cannot set up WireGuard"));
    ended(thread).await;
}
