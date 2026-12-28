use ahash::AHashMap;
#[cfg(not(target_os = "linux"))]
use tokio::io::copy_bidirectional;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;
#[cfg(target_os = "linux")]
use tokio_splice::zero_copy_bidirectional;
use tracing::{debug, error, info, warn};

use nextmini_messages::RoutingTableEntry;

use crate::node::config::LocalConfig;
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::header::Header;
use crate::node::network::flow_stream::{self, FlowLink};
use crate::node::network::framing::Drops;
use crate::node::network::tcp_max::TcpMaxClient;
use crate::node::packet::Packet;
use crate::node::processor::ProcessorPacket;
use crate::node::route::RoutingTable;
use crate::node::{FlowId, FlowIdExt, NodeId};

/// How many packets the connector handles before it looks at its messages again.
const PACKET_BATCH: usize = 64;

pub enum FlowRoute {
    Here,
    Next(NodeId, watch::Receiver<Option<FlowLink>>),
    None,
}

pub enum ConnectorMessage {
    AddNodeAddress(NodeId, String),
    UpdateRoutingTable(Vec<RoutingTableEntry>),
    ConnectTcpMaxClient(Box<TcpMaxClient>),
    InboundMaxRequest(FlowId, TcpStream),
    RouteFlow {
        flow_id: FlowId,
        reply: oneshot::Sender<(FlowRoute, Option<NodeId>)>,
    },
    SetFlowStatsReporter(Box<FlowStatsReporterHandle>),
}

struct FlowQueue {
    sender: mpsc::Sender<Packet>,
    // A relayed packet cannot join a connection opened for another path.
    route: Option<(Header, NodeId)>,
}

/// Assigns packets and incoming connections to flows in max mode. Each flow has a task that owns
/// its connection. The connector never waits for the network, except for the queue of a connected
/// flow when backpressure is on.
pub struct Connector {
    /// receives packets from the processor handle at the src node in max mode
    packet_receiver: mpsc::Receiver<ProcessorPacket>,

    /// receives messages from the processor handle
    message_receiver: mpsc::Receiver<ConnectorMessage>,

    /// the TCP max client
    tcp_max_client: Option<TcpMaxClient>,

    /// the routing table
    routing_table: RoutingTable,

    /// the remote node addresses
    node_addresses: AHashMap<NodeId, String>,

    /// One pending or established dial per neighbour, shared by the flows routed there.
    flow_links: AHashMap<NodeId, watch::Receiver<Option<FlowLink>>>,

    /// the queues of the flows that start or end at this node
    flows: AHashMap<FlowId, FlowQueue>,
    drops: Drops,

    /// one task for each connection, which returns the flow that it served
    tasks: JoinSet<FlowId>,

    /// if true, waits for space in the queue of a flow instead of dropping the packet
    backpressure: bool,

    /// optional flow stats reporter for route reporting
    flowstats_reporter: Option<FlowStatsReporterHandle>,
}

impl Connector {
    pub fn new(
        packet_receiver: mpsc::Receiver<ProcessorPacket>,
        message_receiver: mpsc::Receiver<ConnectorMessage>,
        config: LocalConfig,
    ) -> Self {
        Self {
            packet_receiver,
            message_receiver,
            tcp_max_client: None,
            backpressure: config.channel_backpressure,
            routing_table: RoutingTable::new(config),
            node_addresses: AHashMap::new(),
            flow_links: AHashMap::new(),
            flows: AHashMap::new(),
            drops: Drops::default(),
            tasks: JoinSet::new(),
            flowstats_reporter: None,
        }
    }

    pub async fn run(&mut self) {
        let mut batch = Vec::with_capacity(PACKET_BATCH);
        loop {
            tokio::select! {
                1.. = self.packet_receiver.recv_many(&mut batch, PACKET_BATCH) => {
                    for message in batch.drain(..) {
                        if let ProcessorPacket::ProcessPacket(packet) = message {
                            self.process_packet(packet).await;
                        }
                    }
                }
                Some(msg) = self.message_receiver.recv() => {
                    self.handle_message(msg);
                }
                Some(ended) = self.tasks.join_next() => {
                    // A newer connection may carry the same flow by now.
                    if let Ok(flow_id) = ended
                        && self.flows.get(&flow_id).is_some_and(|queue| queue.sender.is_closed())
                    {
                        self.flows.remove(&flow_id);
                    }
                }
                else => {
                    info!("Connector channels closed; connector task exiting.");
                    break;
                }
            }
        }
    }

    fn handle_message(&mut self, msg: ConnectorMessage) {
        match msg {
            ConnectorMessage::ConnectTcpMaxClient(tcp_max_client) => {
                self.tcp_max_client = Some(*tcp_max_client);
            }
            ConnectorMessage::AddNodeAddress(node_id, address) => {
                // Even an unchanged address can be a restart. Old streams keep their handles.
                self.flow_links.remove(&node_id);
                self.node_addresses.insert(node_id, address);
            }
            ConnectorMessage::UpdateRoutingTable(routes) => {
                self.routing_table.install_routes(routes);
            }
            ConnectorMessage::InboundMaxRequest(flow_id, stream) => {
                self.handle_inbound_request(flow_id, stream);
            }
            ConnectorMessage::RouteFlow { flow_id, reply } => {
                let _ = reply.send(self.route_flow(flow_id));
            }
            ConnectorMessage::SetFlowStatsReporter(flowstats_reporter) => {
                self.flowstats_reporter = Some(*flowstats_reporter);
            }
        }
    }

    fn route_flow(&mut self, flow_id: FlowId) -> (FlowRoute, Option<NodeId>) {
        let reporter = self.flowstats_reporter.as_ref();
        let Ok(next) = self.routing_table.get_next_hop_by_flow(flow_id, reporter) else {
            return (FlowRoute::None, None);
        };
        // Replies use the incoming stream. Look up their route for reporting only.
        let previous = self
            .routing_table
            .get_next_hop_by_flow(flow_id.reverse(), reporter)
            .ok()
            .filter(|&id| id != self.routing_table.local_id);
        if next == self.routing_table.local_id {
            return (FlowRoute::Here, previous);
        }
        let Some(address) = self.node_addresses.get(&next) else {
            return (FlowRoute::None, None);
        };
        let link = self
            .flow_links
            .entry(next)
            .or_insert_with(|| flow_stream::dial(address.clone()));
        if link.has_changed().is_err() {
            *link = flow_stream::dial(address.clone());
        }
        (FlowRoute::Next(next, link.clone()), previous)
    }

    /// Validate every arriving packet before it can reach an established flow.
    async fn process_packet(&mut self, mut packet: Packet) {
        let flow_id = packet.flow_id;
        let route = if let Some(header) = &mut packet.envelope.header {
            let hops = match self.routing_table.follow(*header, &mut packet.flow_id) {
                Ok(hops) => hops,
                Err(reason) => {
                    self.drops.add(1, reason, Some(*header), Some(flow_id));
                    return;
                }
            };
            let next = hops[(header.label % hops.len() as u64) as usize];
            if next == self.routing_table.local_id || !header.advance() {
                self.drops
                    .add(1, "cannot relay max packet", Some(*header), Some(flow_id));
                return;
            }
            Some((*header, next))
        } else {
            None
        };
        let Some(packet) = self.enqueue(packet, route).await else {
            return;
        };

        let next_hop_id = if let Some((_, next)) = route {
            next
        } else {
            match self
                .routing_table
                .get_next_hop_by_flow(flow_id, self.flowstats_reporter.as_ref())
            {
                Ok(next) => next,
                Err(reason) => {
                    self.drops.add(1, &reason, None, Some(flow_id));
                    return;
                }
            }
        };

        if next_hop_id == self.routing_table.local_id {
            error!(
                "Connector received a flow {} destined for the local node; dropping packet.",
                flow_id
            );
            return;
        }

        // obtains the remote address for the next hop node
        let Some(remote_addr) = self.node_addresses.get(&next_hop_id).cloned() else {
            error!("No remote address found for node id: {}", next_hop_id);
            return;
        };

        let connect = async move { TcpMaxClient::connect(flow_id, &remote_addr).await };
        self.start_flow(flow_id, next_hop_id, connect, Some(packet));
    }

    /// Returns the packet if its flow has no connection, or only one that has ended.
    async fn enqueue(&self, packet: Packet, route: Option<(Header, NodeId)>) -> Option<Packet> {
        let Some(flow) = self.flows.get(&packet.flow_id).filter(|f| f.route == route) else {
            return Some(packet);
        };
        let queue = &flow.sender;
        if self.backpressure {
            return queue.send(packet).await.err().map(|error| error.0);
        }
        match queue.try_send(packet) {
            Ok(()) => None,
            Err(mpsc::error::TrySendError::Full(packet)) => {
                debug!(packet.flow_id, "The queue of a max-mode flow is full");
                None
            }
            Err(mpsc::error::TrySendError::Closed(packet)) => Some(packet),
        }
    }

    /// Starts the task of a flow. If the flow already has a connection, that one only receives
    /// from now on: the peer may have opened the new one because the old one is broken.
    fn start_flow(
        &mut self,
        flow_id: FlowId,
        remote_node_id: NodeId,
        connect: impl Future<Output = std::io::Result<TcpStream>> + Send + 'static,
        first: Option<Packet>,
    ) {
        let Some(client) = self.tcp_max_client.clone() else {
            error!(
                "TCP Max client not yet connected; dropping packet for {}.",
                flow_id
            );
            return;
        };
        let (sender, packets) = client.queue();
        let route = first
            .as_ref()
            .and_then(|p| p.envelope.header)
            .map(|h| (h, remote_node_id));
        if let Some(packet) = first {
            let _ = sender.try_send(packet);
        }
        self.flows.insert(flow_id, FlowQueue { sender, route });
        self.tasks.spawn(async move {
            client
                .carry(flow_id, remote_node_id, connect, packets)
                .await;
            flow_id
        });
    }

    /// Handles an inbound request as the destination node or as a relay node.
    fn handle_inbound_request(&mut self, flow_id: FlowId, stream: TcpStream) {
        let next_hop_id = match self
            .routing_table
            .get_next_hop_by_flow(flow_id, self.flowstats_reporter.as_ref())
        {
            Ok(next_hop_id) => next_hop_id,
            Err(e) => {
                error!("Error getting the next hop: {}", e);
                return;
            }
        };

        if next_hop_id == self.routing_table.local_id {
            // The flow ends here. Response packets have the reversed flow ID and go back on the
            // same connection.
            let connected = std::future::ready(Ok(stream));
            self.start_flow(flow_id.reverse(), next_hop_id, connected, None);
        } else {
            // Addresses are stored only for dataplane nodes. Any other next hop is an external
            // server.
            let next_hop_addr = self.node_addresses.get(&next_hop_id).cloned();
            self.tasks.spawn(async move {
                relay(flow_id, stream, next_hop_addr).await;
                flow_id
            });
        }
    }
}

/// Connects to the next hop and joins the two connections until both directions have ended.
async fn relay(flow_id: FlowId, mut inbound: TcpStream, next_hop_addr: Option<String>) {
    let (addr, connected) = match next_hop_addr {
        Some(addr) => {
            let connected = TcpMaxClient::connect(flow_id, &addr).await;
            (addr, connected)
        }
        None => {
            let addr = format!("{}:{}", flow_id.dst_ip(), flow_id.dst_port());
            let connected = TcpMaxClient::connect_external(&addr).await;
            (addr, connected)
        }
    };
    let mut outbound = match connected {
        Ok(stream) => stream,
        // Closing the inbound connection tells the previous hop.
        Err(error) => return warn!(flow_id, addr, %error, "Failed to connect a relayed flow"),
    };
    match splice_bidirectional(&mut inbound, &mut outbound).await {
        Ok((upstream_bytes, downstream_bytes)) => {
            info!(
                "Spliced connection for flow {} to {} (upstream: {} bytes, downstream: {} bytes).",
                flow_id, addr, upstream_bytes, downstream_bytes
            );
        }
        Err(e) => {
            error!("Error during splicing for flow {}: {}.", flow_id, e);
        }
    }
}

#[cfg(target_os = "linux")]
async fn splice_bidirectional(
    inbound_stream: &mut TcpStream,
    outbound_stream: &mut TcpStream,
) -> std::io::Result<(u64, u64)> {
    zero_copy_bidirectional(inbound_stream, outbound_stream).await
}

#[cfg(not(target_os = "linux"))]
async fn splice_bidirectional(
    inbound_stream: &mut TcpStream,
    outbound_stream: &mut TcpStream,
) -> std::io::Result<(u64, u64)> {
    copy_bidirectional(inbound_stream, outbound_stream).await
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};
    use std::time::Duration;

    use nextmini_messages::RouteForwardingMode;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    use super::*;
    use crate::node::controller::interface::ControllerInterfaceHandle;
    use crate::node::controller::reporter::ControllerReporterHandle;
    use crate::node::network::framing;
    use crate::node::processor::ProcessorHandle;

    const WAIT: Duration = Duration::from_secs(5);
    const FIN: u8 = 0x11;
    const ACK: u8 = 0x10;
    const RST: u8 = 0x04;

    /// Node 1 in max mode. The other nodes are sockets of the test.
    struct Node {
        packets: mpsc::Sender<ProcessorPacket>,
        messages: mpsc::Sender<ConnectorMessage>,
        delivered: mpsc::Receiver<ProcessorPacket>,
    }

    impl Node {
        /// Each neighbour is the next hop for its own address.
        async fn new(config: LocalConfig, neighbours: &[(NodeId, SocketAddr)]) -> Self {
            let config = LocalConfig {
                node_id: 1,
                ..config
            };
            let (packets, packet_receiver) = mpsc::channel(config.channel_capacity);
            let (messages, message_receiver) = mpsc::channel(config.channel_capacity);
            let mut connector = Connector::new(packet_receiver, message_receiver, config.clone());
            tokio::spawn(async move { connector.run().await });

            let (processors, delivered) =
                ProcessorHandle::new_sequential_stub_for_test(config.clone());
            let (controller, _reports) = ControllerInterfaceHandle::test_handle();
            let reporter = ControllerReporterHandle::new(controller, 60);
            let client = TcpMaxClient::new(config, processors, reporter);
            let mut setup = vec![ConnectorMessage::ConnectTcpMaxClient(Box::new(client))];
            let route = |route_id, src_node_id, dst_node_id, next_hop| RoutingTableEntry {
                route_id,
                next_hops: vec![next_hop],
                src_node_id,
                dst_node_id,
                forward_mode: RouteForwardingMode::Unicast,
            };
            let mut routes = Vec::new();
            for &(id, address) in neighbours {
                setup.push(ConnectorMessage::AddNodeAddress(id, address.to_string()));
                routes.push(route(10 * id, 1, id, id));
                routes.push(route(10 * id + 1, 9, id, id));
                routes.push(route(10 * id + 2, id, 1, 1));
            }
            setup.push(ConnectorMessage::UpdateRoutingTable(routes));
            for message in setup {
                messages.send(message).await.unwrap();
            }
            // The connector takes packets and messages in any order.
            while messages.capacity() < messages.max_capacity() {
                tokio::task::yield_now().await;
            }
            Self {
                packets,
                messages,
                delivered,
            }
        }

        async fn send(&self, packet: Packet) {
            self.packets
                .send(ProcessorPacket::ProcessPacket(packet))
                .await
                .unwrap();
        }

        async fn delivered(&mut self) -> Packet {
            match timeout(WAIT, self.delivered.recv()).await {
                Ok(Some(ProcessorPacket::ProcessPacket(packet))) => packet,
                _ => panic!("no packet was delivered"),
            }
        }

        /// Hands over a connection that a peer opened for this flow, and returns the peer's end.
        async fn inbound(&self, flow_id: FlowId) -> TcpStream {
            let (peer, stream) = connected().await;
            self.messages
                .send(ConnectorMessage::InboundMaxRequest(flow_id, stream))
                .await
                .unwrap();
            peer
        }
    }

    async fn listen() -> (TcpListener, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        (listener, address)
    }

    async fn connected() -> (TcpStream, TcpStream) {
        let (listener, address) = listen().await;
        let (peer, stream) = tokio::join!(TcpStream::connect(address), listener.accept());
        (peer.unwrap(), stream.unwrap().0)
    }

    /// Nothing listens here.
    async fn dead_address() -> SocketAddr {
        listen().await.1
    }

    fn packet(src: u8, dst: u8, flags: u8, data: &[u8]) -> Packet {
        let packet = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, src),
            4000,
            Ipv4Addr::new(10, 0, 0, dst),
            5000,
            data,
        );
        let mut bytes = packet.bytes().to_vec();
        bytes[33] = flags;
        Packet::from_vec(bytes)
    }

    /// The reply to `packet(dst, src)`.
    fn reply(src: u8, dst: u8, flags: u8) -> Packet {
        let mut bytes = packet(src, dst, flags, b"").bytes().to_vec();
        bytes[20..24].copy_from_slice(&[0x13, 0x88, 0x0f, 0xa0]); // port 5000 to 4000
        Packet::from_vec(bytes)
    }

    async fn accept(listener: &TcpListener) -> (FlowId, TcpStream) {
        let (mut stream, _) = timeout(WAIT, listener.accept())
            .await
            .expect("no connection for the flow")
            .unwrap();
        assert_eq!(timeout(WAIT, stream.read_u8()).await.unwrap().unwrap(), 6);
        let flow_id = timeout(WAIT, stream.read_u128()).await.unwrap().unwrap();
        (flow_id, stream)
    }

    async fn expect_packet(stream: &mut TcpStream, packet: &Packet) {
        let received = timeout(WAIT, framing::read_packet(stream))
            .await
            .expect("no packet arrived")
            .unwrap();
        assert_eq!(received.bytes(), packet.bytes());
    }

    async fn expect_closed(stream: &mut TcpStream) {
        let read = timeout(WAIT, stream.read(&mut [0]))
            .await
            .expect("the connection stays open");
        assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
    }

    async fn write(stream: &mut TcpStream, packet: Packet) {
        framing::write_packets(stream, &[packet]).await.unwrap();
    }

    fn flow_connector() -> Connector {
        let config = LocalConfig {
            node_id: 1,
            ..Default::default()
        };
        let mut connector = Connector::new(mpsc::channel(1).1, mpsc::channel(1).1, config);
        let route = |src, dst, next| RoutingTableEntry {
            route_id: src * 10 + dst,
            src_node_id: src,
            dst_node_id: dst,
            next_hops: vec![next],
            forward_mode: RouteForwardingMode::Unicast,
        };
        connector.handle_message(ConnectorMessage::UpdateRoutingTable(vec![
            route(1, 2, 2),
            route(2, 1, 1),
            route(1, 3, 4),
        ]));
        connector
    }

    #[tokio::test]
    async fn route_flow_shares_a_pending_dial_but_retries_after_failure_or_an_address_message() {
        let mut connector = flow_connector();
        // A bad address fails deterministically. Both requests arrive before the task runs.
        let address = || ConnectorMessage::AddNodeAddress(2, "bad address".into());
        connector.handle_message(address());
        let ask = |connector: &mut Connector, port| {
            let (reply, mut result) = oneshot::channel();
            let flow_id =
                Packet::flow_id_from_parts([10, 0, 0, 1].into(), port, [10, 0, 0, 2].into(), 80);
            connector.handle_message(ConnectorMessage::RouteFlow { flow_id, reply });
            let (FlowRoute::Next(2, link), _) =
                result.try_recv().expect("connector waited for a dial")
            else {
                panic!("expected a flow to node 2")
            };
            link
        };
        let mut first = ask(&mut connector, 1000);
        let second = ask(&mut connector, 1001);
        assert!(first.same_channel(&second));
        assert!(timeout(WAIT, first.changed()).await.unwrap().is_err());
        let retry = ask(&mut connector, 1002);
        assert!(!first.same_channel(&retry));
        connector.handle_message(address());
        let restarted = ask(&mut connector, 1003);
        assert!(!retry.same_channel(&restarted));
    }

    #[tokio::test]
    async fn route_flow_delivers_locally_and_rejects_unknown_or_external_next_hops() {
        let mut connector = flow_connector();
        let mut ask = |src, dst| {
            let flow_id = packet(src, dst, ACK, b"").flow_id;
            let (reply, mut result) = oneshot::channel();
            connector.handle_message(ConnectorMessage::RouteFlow { flow_id, reply });
            result.try_recv().unwrap().0
        };
        assert!(matches!(ask(2, 1), FlowRoute::Here));
        assert!(matches!(ask(1, 2), FlowRoute::None));
        assert!(matches!(ask(1, 3), FlowRoute::None));
        assert!(matches!(ask(1, 7), FlowRoute::None));
    }

    #[tokio::test]
    async fn a_dead_next_hop_does_not_delay_a_flow_to_another_node() {
        let (alive, address) = listen().await;
        let node = Node::new(
            LocalConfig::default(),
            &[(2, dead_address().await), (3, address)],
        )
        .await;
        node.send(packet(1, 2, ACK, b"")).await;
        let first = packet(1, 3, ACK, b"hello");
        node.send(first.clone()).await;
        let (flow_id, mut stream) = accept(&alive).await;
        assert_eq!(flow_id, first.flow_id);
        expect_packet(&mut stream, &first).await;
    }

    #[tokio::test]
    async fn packets_for_a_dead_next_hop_do_not_block_the_connector_with_backpressure() {
        let (alive, address) = listen().await;
        let config = LocalConfig {
            channel_backpressure: true,
            queue_capacity: 4,
            channel_capacity: 4,
            ..Default::default()
        };
        let node = Node::new(config, &[(2, dead_address().await), (3, address)]).await;
        for _ in 0..100 {
            timeout(WAIT, node.send(packet(1, 2, ACK, b"")))
                .await
                .expect("the connector waits for the dead node");
        }
        node.send(packet(1, 3, ACK, b"")).await;
        accept(&alive).await;
    }

    #[tokio::test]
    async fn a_relay_opens_other_flows_while_one_next_hop_is_dead() {
        let (alive, address) = listen().await;
        let node = Node::new(
            LocalConfig::default(),
            &[(2, dead_address().await), (3, address)],
        )
        .await;
        let _stuck = node.inbound(packet(9, 2, 0, b"").flow_id).await;
        let flow_id = packet(9, 3, 0, b"").flow_id;
        let mut peer = node.inbound(flow_id).await;
        let (forwarded, mut stream) = accept(&alive).await;
        assert_eq!(forwarded, flow_id);
        peer.write_all(b"ping").await.unwrap();
        let mut data = [0; 4];
        timeout(WAIT, stream.read_exact(&mut data))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&data, b"ping");
        // The relay closes both sides when one end does.
        drop(stream);
        expect_closed(&mut peer).await;
    }

    #[tokio::test]
    async fn a_finished_flow_closes_and_the_same_ports_work_again() {
        let (peer, address) = listen().await;
        let mut node = Node::new(LocalConfig::default(), &[(2, address)]).await;
        for _ in 0..2 {
            let first = packet(1, 2, ACK, b"hello");
            node.send(first.clone()).await;
            let (_, mut stream) = accept(&peer).await;
            expect_packet(&mut stream, &first).await;
            for flags in [ACK, FIN] {
                write(&mut stream, reply(2, 1, flags)).await;
                node.delivered().await;
            }
            let last = packet(1, 2, FIN, b"");
            node.send(last.clone()).await;
            expect_packet(&mut stream, &last).await;
            expect_closed(&mut stream).await;
        }
    }

    #[tokio::test]
    async fn a_refused_connection_closes_its_flow() {
        let (peer, address) = listen().await;
        let node = Node::new(LocalConfig::default(), &[(2, address)]).await;
        node.send(packet(1, 2, ACK, b"")).await;
        let (_, mut stream) = accept(&peer).await;
        framing::read_packet(&mut stream).await.unwrap();
        write(&mut stream, reply(2, 1, RST)).await;
        expect_closed(&mut stream).await;
    }

    #[tokio::test]
    async fn a_broken_flow_opens_a_new_connection() {
        let (peer, address) = listen().await;
        let node = Node::new(LocalConfig::default(), &[(2, address)]).await;
        node.send(packet(1, 2, ACK, b"")).await;
        drop(accept(&peer).await);
        // The connector learns about the end on its own time. The application sends again.
        let accepted = timeout(WAIT, async {
            tokio::select! {
                accepted = accept(&peer) => accepted,
                () = async {
                    loop {
                        node.send(packet(1, 2, ACK, b"again")).await;
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                } => unreachable!(),
            }
        })
        .await
        .expect("the flow never recovered");
        assert_eq!(accepted.0, packet(1, 2, 0, b"").flow_id);
    }

    #[tokio::test]
    async fn a_destination_replies_on_the_newest_connection_and_reads_from_both() {
        let mut node = Node::new(LocalConfig::default(), &[(2, dead_address().await)]).await;
        let flow_id = packet(2, 1, 0, b"").flow_id;
        let mut old = node.inbound(flow_id).await;
        write(&mut old, packet(2, 1, ACK, b"old")).await;
        node.delivered().await;
        let mut new = node.inbound(flow_id).await;
        write(&mut new, packet(2, 1, ACK, b"new")).await;
        node.delivered().await;

        let answer = reply(1, 2, ACK);
        node.send(answer.clone()).await;
        expect_packet(&mut new, &answer).await;
        write(&mut old, packet(2, 1, ACK, b"late")).await;
        assert_eq!(node.delivered().await.tcp_payload(), Some(&b"late"[..]));
        // The destination lets go of a connection that its peer closed.
        new.shutdown().await.unwrap();
        expect_closed(&mut new).await;
    }

    #[tokio::test]
    async fn a_max_flow_only_accepts_ip_packets_for_this_node() {
        let mut node = Node::new(LocalConfig::default(), &[(2, dead_address().await)]).await;
        let incoming = packet(2, 1, ACK, b"here");
        let mut peer = node.inbound(incoming.flow_id).await;
        write(&mut peer, packet(2, 3, ACK, b"elsewhere")).await;
        write(&mut peer, incoming.clone()).await;
        assert_eq!(node.delivered().await.bytes(), incoming.bytes());
        assert!(node.delivered.is_empty());
    }

    #[tokio::test]
    async fn max_relay_checks_a_path_even_for_an_established_flow() {
        use crate::node::header::{Header, TEST_HEADER};
        let (listener, addr) = listen().await;
        let node = Node::new(LocalConfig::default(), &[(2, addr)]).await;
        let mut request = packet(9, 2, Packet::TCP_SYN, b"start");
        let header = Header {
            path: 21,
            source: 9,
            hops: 2,
            ..TEST_HEADER
        };
        request.envelope.header = Some(header);
        node.send(request.clone()).await;
        let (_, mut stream) = accept(&listener).await;
        expect_packet(&mut stream, &request).await;
        for bad in [
            Header { path: 0, ..header },
            Header {
                source: 8,
                ..header
            },
            Header { hops: 1, ..header },
        ] {
            let mut wrong = packet(9, 2, ACK, b"dropped");
            wrong.envelope.header = Some(bad);
            node.send(wrong).await;
        }
        let mut good = packet(9, 2, ACK, b"kept");
        good.envelope.header = Some(header);
        node.send(good.clone()).await;
        expect_packet(&mut stream, &good).await;
    }
}
