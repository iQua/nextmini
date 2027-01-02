use std::collections::VecDeque;
use std::sync::Arc;

use ahash::AHashMap;
#[cfg(not(target_os = "linux"))]
use tokio::io::copy_bidirectional;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout_at};
#[cfg(target_os = "linux")]
use tokio_splice::zero_copy_bidirectional;
use tracing::{debug, error, info, warn};

use nextmini_messages::{
    ExitRoutes, GroupDirectoryEntry, GroupRoutingTableEntry, RoutingTableEntry, TokenBucketSpec,
};

use crate::node::config::{CongestionControl, LocalConfig, QuicIdentity};
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::header::Header;
use crate::node::home::Home;
use crate::node::network::flow_stream::{self, DENIED, FAILED, FlowLink, REFUSED, UNREACHABLE};
use crate::node::network::framing::Drops;
use crate::node::network::interface::NetworkStream;
use crate::node::network::socks5;
use crate::node::network::tcp_max::{CONNECT_TIMEOUT, PACKETS, STREAM, TcpMaxClient};
use crate::node::packet::{Envelope, Packet};
use crate::node::processor::ProcessorPacket;
use crate::node::route::{HopBuffer, RoutingTable};
use crate::node::transfer::{self, Limiter, Link, Opening, Options, Peer, Route, actor::Actor};
use crate::node::{FlowId, FlowIdExt, NodeId};

/// How many packets the connector handles before it looks at its messages again.
const PACKET_BATCH: usize = 64;

pub enum FlowRoute {
    Here,
    Denied,
    Next(NodeId, Header, watch::Receiver<Option<FlowLink>>),
    None,
}

pub enum ConnectorMessage {
    AddNodeAddress(NodeId, String, String),
    UpdateRoutingTable(Vec<RoutingTableEntry>),
    SplitExit(ExitRoutes),
    GroupDirectory(Vec<GroupDirectoryEntry>),
    GroupRoutes(usize, NodeId, Vec<GroupRoutingTableEntry>),
    ConnectTcpMaxClient(Box<TcpMaxClient>),
    InboundMaxRequest(FlowId, Option<(Header, u8)>, TcpStream),
    // With the runtime that the connection lives on.
    InboundTransfer(Opening, NetworkStream, Handle),
    ExpectTransfer(u64, u64),
    TransferActor(oneshot::Sender<Actor>),
    RouteTransfer(
        FlowId,
        Option<usize>,
        Option<u16>,
        oneshot::Sender<Result<Route, String>>,
    ),
    RouteFlow(
        FlowId,
        Envelope,
        oneshot::Sender<(FlowRoute, Option<NodeId>)>,
    ),
    SetFlowStatsReporter(Box<FlowStatsReporterHandle>, ControllerReporterHandle),
    LimitRate(NodeId, TokenBucketSpec),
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
    exits: ExitRoutes,
    transfers: Actor,
    relay_writers: Option<[Home; 2]>,
    waiting: VecDeque<(Instant, Opening, NetworkStream, Handle)>,

    /// Max and split TCP use the max port. Transfers use the link port.
    node_addresses: AHashMap<NodeId, String>,
    link_addresses: AHashMap<NodeId, String>,

    /// One pending or established dial per neighbour, shared by the flows routed there.
    flow_links: AHashMap<NodeId, watch::Receiver<Option<FlowLink>>>,
    transfer_links: AHashMap<NodeId, watch::Receiver<Option<FlowLink>>>,
    options: Options,
    limits: AHashMap<NodeId, Limiter>,
    metrics: Option<(NodeId, ControllerReporterHandle)>,
    quic: Option<Arc<QuicIdentity>>,
    congestion: CongestionControl,

    /// the queues of the flows that start or end at this node
    flows: AHashMap<FlowId, mpsc::Sender<Packet>>,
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
            quic: config.quic.clone(),
            congestion: config.quic_congestion_control,
            options: Options::new(&config),
            waiting: VecDeque::new(),
            transfers: Actor::new(config.node_id as u32),
            relay_writers: None,
            routing_table: RoutingTable::new(config),
            exits: ExitRoutes::default(),
            node_addresses: AHashMap::new(),
            link_addresses: AHashMap::new(),
            flow_links: AHashMap::new(),
            transfer_links: AHashMap::new(),
            limits: AHashMap::new(),
            metrics: None,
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
                _ = async { tokio::time::sleep_until(self.waiting[0].0).await },
                    if !self.waiting.is_empty() && !self.message_receiver.is_closed() => {
                    self.waiting.pop_front();
                }
                Some(ended) = self.tasks.join_next() => {
                    // A newer connection may carry the same flow by now.
                    if let Ok(flow_id) = ended
                        && self.flows.get(&flow_id).is_some_and(mpsc::Sender::is_closed)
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
        use ConnectorMessage::*;
        let routes_changed = matches!(
            msg,
            UpdateRoutingTable(_) | GroupDirectory(_) | GroupRoutes(..)
        );
        self.dispatch(msg, None);
        if routes_changed {
            for (deadline, open, stream, runtime) in std::mem::take(&mut self.waiting) {
                if Instant::now() < deadline {
                    self.dispatch(InboundTransfer(open, stream, runtime), Some(deadline));
                }
            }
        }
    }

    fn dispatch(&mut self, msg: ConnectorMessage, deadline: Option<Instant>) {
        match msg {
            ConnectorMessage::ConnectTcpMaxClient(tcp_max_client) => {
                self.tcp_max_client = Some(*tcp_max_client);
            }
            ConnectorMessage::AddNodeAddress(node_id, address, link) => {
                // Even an unchanged address can be a restart. Old streams keep their handles.
                self.flow_links.remove(&node_id);
                self.transfer_links.remove(&node_id);
                self.node_addresses.insert(node_id, address);
                self.link_addresses.insert(node_id, link);
            }
            ConnectorMessage::UpdateRoutingTable(routes) => {
                self.routing_table.install_routes(routes);
            }
            ConnectorMessage::GroupDirectory(groups) => {
                self.routing_table.install_group_directory(groups)
            }
            ConnectorMessage::GroupRoutes(group, source, routes) => {
                self.routing_table
                    .install_group_routes(group, source, routes);
            }
            ConnectorMessage::InboundMaxRequest(flow_id, opening, stream) => {
                self.handle_inbound_request(flow_id, opening, stream);
            }
            ConnectorMessage::RouteTransfer(id, pin, tree, reply) => {
                let _ = reply.send(self.route_transfer(id, pin, tree));
            }
            ConnectorMessage::TransferActor(reply) => {
                let _ = reply.send(self.transfers.clone());
            }
            ConnectorMessage::ExpectTransfer(key, total_bytes) => {
                let actor = self.transfers.clone();
                tokio::spawn(async move {
                    let end = actor.register(key, total_bytes, tokio::io::sink()).await;
                    drop(actor);
                    if let Ok(end) = end
                        && let Ok(Ok(transfer)) = end.await
                    {
                        info!(transfer, total_bytes, "Lossless transfer received");
                    }
                });
            }
            ConnectorMessage::InboundTransfer(open, stream, runtime) => {
                let id = self.routing_table.local_id;
                let Ok(mut hops) = open.follow(&self.routing_table) else {
                    // The controller can install this route after the opening.
                    if self.waiting.len() < 1024 {
                        let until =
                            deadline.unwrap_or_else(|| Instant::now() + self.options.silence);
                        self.waiting.push_back((until, open, stream, runtime));
                    }
                    return;
                };
                let here = hops.contains(&id);
                if !open.group()
                    && (open.header.destination as usize == id) != (hops.as_slice() == [id])
                {
                    return;
                }
                let actor = self.transfers.clone();
                hops.retain(|hop| *hop != id);
                let mut next = self.transfer_hops(hops);
                let opts = self.options;
                if !opts.quic {
                    for (peer, _) in &mut next {
                        match self.relay_writer() {
                            Ok(writer) => peer.runtime = Some(writer),
                            Err(error) => {
                                warn!(node_id = id, transfer = open.header.label, %error, "Failed to start TCP relay writers");
                                return;
                            }
                        }
                    }
                }
                tokio::spawn(async move {
                    let pair = match stream {
                        NetworkStream::Tcp(stream) => transfer::tcp(stream),
                        NetworkStream::Quic(stream) => transfer::quic(stream, None, runtime),
                    };
                    let next = transfer::dial(next, opts);
                    let local = here.then_some(actor);
                    let result = transfer::forward(id as u32, open, pair, next, opts, local).await;
                    if let Err(error) = result {
                        debug!(node_id = id, transfer = open.header.label, %error, "Transfer ended");
                    }
                });
            }
            ConnectorMessage::SplitExit(exits) => self.exits = exits,
            ConnectorMessage::RouteFlow(flow_id, origin, reply) => {
                let _ = reply.send(self.route_flow(flow_id, origin));
            }
            ConnectorMessage::LimitRate(peer, spec) => {
                let limit = self
                    .limits
                    .entry(peer)
                    .or_insert_with(|| Limiter::new(spec.clone()));
                if *limit.changes.borrow() != spec {
                    limit.changes.send_replace(spec);
                }
            }
            ConnectorMessage::SetFlowStatsReporter(flowstats_reporter, metrics) => {
                self.flowstats_reporter = Some(*flowstats_reporter);
                self.metrics = Some((self.routing_table.local_id, metrics));
            }
        }
    }

    // Keep the runtimes alive only as long as this node. Hops get handles,
    // so neither a stalled writer nor a stream in the dial queue owns a thread.
    fn relay_writer(&mut self) -> std::io::Result<Handle> {
        let start = || Home::start_until("tcp-relay", std::future::pending());
        let writers = match &mut self.relay_writers {
            Some(writers) => writers,
            None => self.relay_writers.insert([start()?, start()?]),
        };
        writers.swap(0, 1);
        Ok(writers[0].runtime.clone())
    }

    fn route_transfer(
        &mut self,
        mut id: FlowId,
        pin: Option<usize>,
        tree: Option<u16>,
    ) -> Result<Route, String> {
        let table = &mut self.routing_table;
        if let Some(path) = pin {
            table.pin_route_for_flow(id, path)?;
        }
        let (header, hops) = table.choose_lossless_path(&mut id, tree).map_err(|error| {
            let ip = id.dst_ip();
            if ip.is_multicast() {
                format!("no route for group {ip} yet, call wait_for_group_routes ({error})")
            } else {
                error
            }
        })?;
        Ok(Route {
            id,
            header,
            next: self.transfer_hops(hops),
        })
    }

    // Only reachable branches participate in admission. The source names
    // missing receivers even when no branch can be opened.
    fn transfer_hops(&mut self, hops: HopBuffer) -> Vec<(Peer, Link)> {
        hops.into_iter()
            .filter_map(|id| {
                let addr = self.link_addresses.get(&id)?;
                let link = if self.options.quic {
                    let dial = || {
                        flow_stream::dial_with(
                            addr.clone(),
                            transfer::WINDOW,
                            transfer::STREAMS,
                            id,
                            self.congestion,
                            self.quic.clone(),
                        )
                    };
                    let link = self.transfer_links.entry(id).or_insert_with(dial);
                    if link.has_changed().is_err() {
                        *link = dial();
                    }
                    Link::Quic(link.clone())
                } else {
                    Link::Tcp(addr.clone())
                };
                let peer = Peer {
                    id: id as u32,
                    runtime: None,
                    pacing: None,
                    rate: self.limits.get(&id).map(|limit| limit.grants.clone()),
                    metrics: self.metrics.clone(),
                };
                Some((peer, link))
            })
            .collect()
    }

    fn next_hop(&mut self, id: FlowId, incoming: Envelope) -> Result<(Header, NodeId), String> {
        let table = &mut self.routing_table;
        let (mut header, next) = table.opening(id, incoming, self.flowstats_reporter.as_ref())?;
        if next == table.local_id {
            if !table.matches_inner(header, id) {
                return Err("flow outside path".into());
            }
        } else if self.node_addresses.contains_key(&next) {
            if incoming.header().is_some() && !header.advance() {
                return Err("opening hop limit reached".into());
            }
        } else if !table.external_server(header, id, next) {
            return Err(format!("no address for next hop {next}"));
        }
        Ok((header, next))
    }

    fn route_flow(&mut self, flow_id: FlowId, incoming: Envelope) -> (FlowRoute, Option<NodeId>) {
        let Ok((header, next)) = self.next_hop(flow_id, incoming) else {
            return (FlowRoute::None, None);
        };
        // matches_inner has already checked the entry and client against the installed path.
        if next == self.routing_table.local_id
            && self.routing_table.config.to_exit(flow_id)
            && (!self.exits.split_tcp || !self.exits.permits(flow_id.dst_ip()))
        {
            return (FlowRoute::Denied, None);
        }
        // Replies use the incoming stream. Look up their route for reporting only.
        let previous = self
            .routing_table
            .opening(
                flow_id.reverse(),
                Envelope::Local,
                self.flowstats_reporter.as_ref(),
            )
            .ok()
            .map(|(_, id)| id)
            .filter(|&id| id != self.routing_table.local_id);
        if next == self.routing_table.local_id {
            return (FlowRoute::Here, previous);
        }
        let Some(address) = self.node_addresses.get(&next) else {
            return (FlowRoute::None, None);
        };
        let dial = || flow_stream::dial(address.clone(), next, self.congestion, self.quic.clone());
        let link = self.flow_links.entry(next).or_insert_with(dial);
        if link.has_changed().is_err() {
            *link = dial();
        }
        (FlowRoute::Next(next, header, link.clone()), previous)
    }

    async fn process_packet(&mut self, packet: Packet) {
        let flow_id = packet.flow_id;
        let Some(packet) = self.enqueue(packet).await else {
            return;
        };

        let (header, next_hop_id) = match self.next_hop(flow_id, Envelope::Local) {
            Ok(next) => next,
            Err(reason) => {
                self.drops.add(1, &reason, None, Some(flow_id));
                return;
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

        let connect =
            async move { TcpMaxClient::connect(&remote_addr, header, PACKETS, flow_id).await };
        self.start_flow(flow_id, next_hop_id, connect, Some(packet));
    }

    /// Returns the packet if its flow has no connection, or only one that has ended.
    async fn enqueue(&self, packet: Packet) -> Option<Packet> {
        let Some(queue) = self.flows.get(&packet.flow_id) else {
            return Some(packet);
        };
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
        if let Some(packet) = first {
            let _ = sender.try_send(packet);
        }
        self.flows.insert(flow_id, sender);
        self.tasks.spawn(async move {
            client
                .carry(flow_id, remote_node_id, connect, packets)
                .await;
            flow_id
        });
    }

    fn handle_inbound_request(
        &mut self,
        id: FlowId,
        opening: Option<(Header, u8)>,
        stream: TcpStream,
    ) {
        let form = opening.map_or(STREAM, |(_, form)| form);
        let target = match self.next_hop(
            id,
            opening.map_or(Envelope::Local, |(header, _)| Envelope::Link(header)),
        ) {
            Ok((_, next)) if next == self.routing_table.local_id => {
                if form == PACKETS {
                    let connected = std::future::ready(Ok(stream));
                    return self.start_flow(id.reverse(), next, connected, None);
                }
                Target::Reject(DENIED)
            }
            Ok((header, next)) => match self.node_addresses.get(&next) {
                Some(addr) => Target::Node(header, addr.clone()),
                None if form == PACKETS => return,
                None => Target::Server,
            },
            Err(reason) => {
                self.drops.add(1, &reason, None, Some(id));
                Target::Reject(UNREACHABLE)
            }
        };
        self.tasks.spawn(async move {
            relay(id, stream, target, form, opening.is_none()).await;
            id
        });
    }
}

enum Target {
    Node(Header, String),
    Server,
    Reject(u8),
}

/// Only the proxy consumes the answer. On intervening hops it passes through the splice.
async fn relay(flow_id: FlowId, mut inbound: TcpStream, target: Target, form: u8, proxy: bool) {
    let deadline = Instant::now() + CONNECT_TIMEOUT;
    let forward = matches!(target, Target::Node(..));
    let mut connected = match target {
        Target::Node(header, addr) => TcpMaxClient::connect(&addr, header, form, flow_id)
            .await
            .map_err(|error| {
                warn!(flow_id, addr, %error, "Failed to connect a relayed flow");
                UNREACHABLE
            }),
        Target::Server => {
            let addr = format!("{}:{}", flow_id.dst_ip(), flow_id.dst_port());
            TcpMaxClient::connect_external(&addr)
                .await
                .map_err(|error| {
                    warn!(flow_id, addr, %error, "Failed to connect to the outside server");
                    if error.kind() == std::io::ErrorKind::ConnectionRefused {
                        REFUSED
                    } else {
                        FAILED
                    }
                })
        }
        Target::Reject(code) => Err(code),
    };
    let code = match &mut connected {
        Err(code) => *code,
        Ok(out) if proxy && forward => match timeout_at(deadline, out.read_u8()).await {
            Ok(Ok(code @ (0 | FAILED | DENIED | UNREACHABLE | REFUSED))) => code,
            Ok(Err(_)) => UNREACHABLE,
            _ => FAILED,
        },
        Ok(_) => 0,
    };
    if proxy {
        if socks5::reply(&mut inbound, code).await.is_err() || code != 0 {
            return;
        }
    } else if form == STREAM && (!forward || code != 0) && inbound.write_u8(code).await.is_err() {
        return;
    }
    let Ok(mut outbound) = connected else { return };
    match splice_bidirectional(&mut inbound, &mut outbound).await {
        Ok((upstream_bytes, downstream_bytes)) => {
            info!(
                "Spliced connection for flow {} (upstream: {} bytes, downstream: {} bytes).",
                flow_id, upstream_bytes, downstream_bytes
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
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    use super::*;
    use crate::node::controller::interface::ControllerInterfaceHandle;
    use crate::node::controller::reporter::ControllerReporterHandle;
    use crate::node::header::MAX_HOPS;
    use crate::node::network::{framing, tcp_max};
    use crate::node::processor::ProcessorHandle;

    const WAIT: Duration = Duration::from_secs(5);
    const FIN: u8 = 0x11;
    const ACK: u8 = 0x10;
    const RST: u8 = 0x04;

    /// Node 1 in max mode. The other nodes are sockets of the test.
    struct Node {
        source: RoutingTable,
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

            let (processors, delivered) = ProcessorHandle::new_stub_for_test(config.clone());
            let (controller, _reports) = ControllerInterfaceHandle::test_handle();
            let reporter = ControllerReporterHandle::new(controller, 60);
            let mut source = RoutingTable::new(config.clone());
            let client = TcpMaxClient::new(config, processors, reporter);
            let mut setup = vec![ConnectorMessage::ConnectTcpMaxClient(Box::new(client))];
            let route = |route_id, src_node_id, dst_node_id, next_hop| RoutingTableEntry {
                route_id,
                next_hops: vec![next_hop],
                src_node_id,
                dst_node_id,
                forward_mode: RouteForwardingMode::Unicast,
            };
            let mut routes = vec![route(92, 9, 1, 1)];
            for &(id, address) in neighbours {
                setup.push(ConnectorMessage::AddNodeAddress(
                    id,
                    address.to_string(),
                    address.to_string(),
                ));
                routes.push(route(10 * id, 1, id, id));
                routes.push(route(10 * id + 1, 9, id, id));
                routes.push(route(10 * id + 2, id, 1, 1));
            }
            source.install_routes(routes.clone());
            setup.push(ConnectorMessage::UpdateRoutingTable(routes));
            for message in setup {
                messages.send(message).await.unwrap();
            }
            // The connector takes packets and messages in any order.
            while messages.capacity() < messages.max_capacity() {
                tokio::task::yield_now().await;
            }
            Self {
                source,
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
        async fn inbound(&mut self, flow_id: FlowId) -> TcpStream {
            let (peer, stream) = connected().await;
            let (header, _) = self.source.opening(flow_id, Envelope::Local, None).unwrap();
            let opening = Some((header, PACKETS));
            let msg = ConnectorMessage::InboundMaxRequest(flow_id, opening, stream);
            self.messages.send(msg).await.unwrap();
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
        let (header, form, flow_id) = timeout(WAIT, tcp_max::read_opening(&mut stream))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(form, PACKETS);
        assert_eq!(header.hops, MAX_HOPS - u8::from(header.source == 9));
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
        connector_with(LocalConfig::default())
    }

    fn connector_with(mut config: LocalConfig) -> Connector {
        config.node_id = 1;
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

    fn group_routes(next_hops: Vec<usize>) -> ConnectorMessage {
        ConnectorMessage::GroupRoutes(
            7,
            1,
            vec![GroupRoutingTableEntry {
                route_id: nextmini_messages::FIRST_TREE_PATH + 7 * 256,
                tree_id: 0,
                next_hops,
                src_node_id: 1,
                group_id: 7,
            }],
        )
    }

    #[tokio::test]
    async fn a_late_group_update_delivers_the_waiting_opening() {
        use crate::node::config::{test_identity, test_signer};
        use crate::node::network::quic::test_server;
        for quic in [false, true] {
            timeout(WAIT, async {
                let mut src = flow_connector();
                let mut dst = Connector::new(
                    mpsc::channel(1).1,
                    mpsc::channel(1).1,
                    LocalConfig {
                        node_id: 2,
                        ..Default::default()
                    },
                );
                let group_ip = Ipv4Addr::new(239, 1, 1, 1);
                let directory = || {
                    ConnectorMessage::GroupDirectory(vec![GroupDirectoryEntry {
                        group_id: 7,
                        group_ip,
                    }])
                };
                let id = Packet::lossless_flow_id([192, 168, 0, 1].into(), group_ip, 123);
                let error = src.route_transfer(id, None, None).err().unwrap();
                assert!(error.contains("wait_for_group_routes") && error.contains("239.1.1.1"));
                src.handle_message(directory());
                src.handle_message(group_routes(vec![2]));
                let stream = if quic {
                    let ca = test_signer();
                    let mut server =
                        test_server(&test_identity(&ca, 2), None, transfer::limits().unwrap());
                    src.options.quic = true;
                    src.quic = Some(test_identity(&ca, 1).into());
                    dst.options.quic = true;
                    src.link_addresses
                        .insert(2, server.local_addr().unwrap().to_string());
                    tokio::spawn(async move {
                        let mut peer = server.accept().await.unwrap();
                        let mut stream = peer.accept_bidirectional_stream().await.unwrap().unwrap();
                        let open = Opening::read(&mut stream, WAIT).await.unwrap();
                        (open, NetworkStream::Quic(stream))
                    })
                } else {
                    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    src.link_addresses
                        .insert(2, server.local_addr().unwrap().to_string());
                    tokio::spawn(async move {
                        let mut tcp = server.accept().await.unwrap().0;
                        let open = Opening::read(&mut tcp, WAIT).await.unwrap();
                        (open, NetworkStream::Tcp(tcp))
                    })
                };
                let route = src.route_transfer(id, None, None).unwrap();
                let open = Opening::plain(route.header, route.id, 77, 65, 16);
                let done = dst
                    .transfers
                    .register(open.key, open.total, tokio::io::sink())
                    .await
                    .unwrap();
                let links = transfer::dial(route.next, src.options).await.unwrap();
                let sender = tokio::spawn(transfer::source(
                    open,
                    &[2],
                    links,
                    src.options,
                    transfer::synthetic(open),
                    std::future::pending::<()>(),
                ));
                let (incoming, stream) = stream.await.unwrap();
                assert_eq!(incoming, open);
                dst.handle_message(ConnectorMessage::InboundTransfer(
                    incoming,
                    stream,
                    Handle::current(),
                ));
                if quic {
                    dst.handle_message(group_routes(vec![2]));
                    dst.handle_message(directory());
                } else {
                    dst.handle_message(directory());
                    dst.handle_message(group_routes(vec![2]));
                }
                assert_eq!(
                    sender
                        .await
                        .unwrap()
                        .unwrap()
                        .done
                        .into_iter()
                        .collect::<Vec<_>>(),
                    [2]
                );
                assert_eq!(done.await.unwrap().unwrap(), 123);
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn an_unrouted_opening_expires_at_silence_even_after_an_unrelated_update() {
        let mut src = flow_connector();
        let id = Packet::lossless_flow_id([192, 168, 0, 1].into(), [192, 168, 0, 2].into(), 45);
        let route = src.route_transfer(id, None, None).unwrap();
        let open = Opening::plain(route.header, route.id, 7, 11, 11);
        let (messages, rx) = mpsc::channel(1);
        let mut dst = Connector::new(
            mpsc::channel(1).1,
            rx,
            LocalConfig {
                node_id: 2,
                ..Default::default()
            },
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let stream = listener.accept().await.unwrap().0;
        tokio::time::pause();
        dst.handle_message(ConnectorMessage::InboundTransfer(
            open,
            NetworkStream::Tcp(stream),
            Handle::current(),
        ));
        let task = tokio::spawn(async move { dst.run().await });
        assert!(
            timeout(Duration::from_secs(6), client.read_u8())
                .await
                .is_err()
        );
        messages
            .send(ConnectorMessage::UpdateRoutingTable(vec![]))
            .await
            .unwrap();
        assert!(
            timeout(Duration::from_secs(3), client.read_u8())
                .await
                .is_err()
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::time::resume();
        timeout(Duration::from_secs(1), expect_closed(&mut client))
            .await
            .unwrap();
        drop(messages);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn quic_transfers_lose_a_closed_hop_and_redial_with_512_streams() {
        use crate::node::config::{test_identity, test_signer};
        use crate::node::network::quic::test_server;
        let ca = test_signer();
        let mut server = test_server(&test_identity(&ca, 2), None, transfer::limits().unwrap());
        let mut node = flow_connector();
        node.options.quic = true;
        node.quic = Some(test_identity(&ca, 1).into());
        node.link_addresses
            .insert(2, server.local_addr().unwrap().to_string());
        let id = Packet::lossless_flow_id([192, 168, 0, 1].into(), [192, 168, 0, 2].into(), 9);
        let route = node.route_transfer(id, None, None).unwrap();
        let open = Opening::plain(route.header, id, 8, 1, 1);
        let task = tokio::spawn(transfer::send(open, route.next, node.options));
        let mut peer = timeout(WAIT, server.accept()).await.unwrap().unwrap();
        let mut stream = timeout(WAIT, peer.accept_bidirectional_stream())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(Opening::read(&mut stream, WAIT).await.unwrap(), open);
        let mut old = node.transfer_links[&2].clone();
        old.mark_unchanged();
        peer.close(1u8.into());
        assert!(timeout(WAIT, old.changed()).await.unwrap().is_err());
        assert!(task.await.unwrap().unwrap().lost.contains(&2));

        let next = node.route_transfer(id, None, None).unwrap().next;
        let _peer = timeout(WAIT, server.accept()).await.unwrap().unwrap();
        let all = vec![next[0].clone(); 512];
        let held = transfer::dial(all, node.options).await.unwrap();
        assert_eq!(held.len(), 512);
        let current = node.transfer_links[&2].clone();
        let extra = node.route_transfer(id, None, None).unwrap().next;
        assert!(current.same_channel(&node.transfer_links[&2]));
        tokio::time::pause();
        let start = Instant::now();
        assert!(
            transfer::dial(extra, node.options)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(start.elapsed().as_secs(), 10);
    }

    #[tokio::test]
    async fn split_tcp_and_transfers_send_with_the_chosen_congestion_control() {
        use crate::node::config::{test_identity, test_signer};
        use crate::node::network::quic::test_server;
        let ca = test_signer();
        let server = test_server(&test_identity(&ca, 2), None, transfer::limits().unwrap());
        let address = server.local_addr().unwrap().to_string();
        for choice in [CongestionControl::Cubic, CongestionControl::Bbr] {
            let bbr = choice == CongestionControl::Bbr;
            let mut node = connector_with(LocalConfig {
                protocol: nextmini_messages::Protocol::Quic,
                quic: Some(test_identity(&ca, 1).into()),
                quic_congestion_control: choice,
                ..Default::default()
            });
            let add = ConnectorMessage::AddNodeAddress(2, address.clone(), address.clone());
            node.handle_message(add);
            let (src, dst) = ([10, 0, 0, 1].into(), [10, 0, 0, 2].into());
            node.route_flow(
                Packet::flow_id_from_parts(src, 1000, dst, 80),
                Envelope::Local,
            );
            node.transfer_hops([2].into_iter().collect());
            for (kind, links) in [
                ("split TCP", &node.flow_links),
                ("transfers", &node.transfer_links),
            ] {
                let mut dial = links[&2].clone();
                let link = timeout(WAIT, dial.wait_for(Option::is_some)).await.unwrap();
                let link = link.unwrap().clone().unwrap();
                assert_eq!(link.sends_with_bbr(), bbr, "{kind}");
            }
        }
    }

    #[tokio::test]
    async fn route_flow_shares_a_pending_dial_but_retries_after_failure_or_an_address_message() {
        let mut connector = flow_connector();
        // A bad address fails deterministically. Both requests arrive before the task runs.
        let address =
            || ConnectorMessage::AddNodeAddress(2, "bad address".into(), "bad link".into());
        connector.handle_message(address());
        let ask = |connector: &mut Connector, port| {
            let (reply, mut result) = oneshot::channel();
            let flow_id =
                Packet::flow_id_from_parts([10, 0, 0, 1].into(), port, [10, 0, 0, 2].into(), 80);
            connector.handle_message(ConnectorMessage::RouteFlow(flow_id, Envelope::Local, reply));
            let (FlowRoute::Next(2, _, link), _) =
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
            connector.handle_message(ConnectorMessage::RouteFlow(flow_id, Envelope::Local, reply));
            result.try_recv().unwrap().0
        };
        assert!(matches!(ask(2, 1), FlowRoute::Here));
        assert!(matches!(ask(1, 2), FlowRoute::None));
        assert!(matches!(ask(1, 3), FlowRoute::None));
        assert!(matches!(ask(1, 7), FlowRoute::None));
    }

    #[tokio::test]
    async fn website_streams_need_controller_permission_even_at_a_willing_exit() {
        let mut exit = connector_with(LocalConfig {
            entry: Some(2),
            allow_exit: true,
            virtual_base_addr: [10, 0, 0, 0].into(),
            local_netmask: [255, 255, 0, 0].into(),
            ..Default::default()
        });
        let id =
            Packet::flow_id_from_parts([10, 0, 128, 1].into(), 1234, [203, 0, 113, 7].into(), 443);
        let header = Header {
            source: 2,
            destination: 1,
            path: 21,
            ..crate::node::header::TEST_HEADER
        };
        let permitted = |exit: &mut Connector, id| {
            matches!(
                exit.route_flow(id, Envelope::Link(header)).0,
                FlowRoute::Here
            )
        };
        assert!(!permitted(&mut exit, id));
        let mut grant = ExitRoutes {
            split_tcp: true,
            ..Default::default()
        };
        exit.handle_message(ConnectorMessage::SplitExit(grant.clone()));
        assert!(permitted(&mut exit, id));
        let private = Packet::flow_id_from_parts(id.src_ip(), 1234, [10, 20, 1, 7].into(), 443);
        assert!(!permitted(&mut exit, private));
        grant.private.push("10.20.1.0/24".parse().unwrap());
        exit.handle_message(ConnectorMessage::SplitExit(grant.clone()));
        assert!(permitted(&mut exit, private));
        exit.handle_message(ConnectorMessage::SplitExit(Default::default()));
        assert!(!permitted(&mut exit, id));
        assert!(!permitted(&mut exit, private));
        exit.routing_table.config.allow_exit = false;
        exit.handle_message(ConnectorMessage::SplitExit(grant));
        assert!(!permitted(&mut exit, id));
    }

    #[tokio::test]
    async fn the_last_node_rejects_openings_with_inner_addresses_outside_the_path() {
        let mut connector = flow_connector();
        let id = packet(2, 1, ACK, b"").flow_id;
        let (header, _) = connector.next_hop(id, Envelope::Local).unwrap();
        assert_eq!(connector.next_hop(id, Envelope::Link(header)).unwrap().1, 1);
        for (src, dst) in [(3, 1), (2, 3)] {
            let other = packet(src, dst, ACK, b"").flow_id;
            assert!(connector.next_hop(other, Envelope::Link(header)).is_err());
        }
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
            queue_capacity: Some(4),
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
        let mut node = Node::new(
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
    async fn a_max_flow_only_accepts_local_packets_and_replies_without_a_reverse_route() {
        let mut node = Node::new(LocalConfig::default(), &[]).await;
        let incoming = packet(9, 1, ACK, b"here");
        let mut peer = node.inbound(incoming.flow_id).await;
        write(&mut peer, packet(9, 3, ACK, b"elsewhere")).await;
        write(&mut peer, incoming.clone()).await;
        assert_eq!(node.delivered().await.bytes(), incoming.bytes());
        assert!(node.delivered.is_empty());
        let answer = reply(1, 9, ACK);
        node.send(answer.clone()).await;
        expect_packet(&mut peer, &answer).await;
    }
}
