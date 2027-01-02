//! The task that owns the node's secret key, its peers, their sessions and the sockets.
use std::collections::VecDeque;
use std::net::{Ipv6Addr, SocketAddr, UdpSocket};
use std::time::Duration;

use blake2::Blake2sMac;
use blake2::digest::{KeyInit, Mac, consts::U16};
use bytes::{Buf, BytesMut};
use futures_util::FutureExt;
use gotatun_noise::TunnResult;
use gotatun_packet::Packet;
use nextmini_messages::{
    Access, ExitRoutes, FIRST_TREE_PATH, Protocol, RelayServer, RoutingTableEntry, TailnetClient,
    TunnelPeer,
};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep_until};
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, error, info, warn};
use x25519_dalek::{PublicKey, StaticSecret};

use super::{
    Endpoint, Peers, RELAY, Website, charge, dns, filter, ipv4, node_key, public_key,
    socket::Socket, well_formed,
};
use crate::node::config::{LocalConfig, WIREGUARD_QUEUE};
use crate::node::controller::reporter::{ControllerReporterHandle, FlowMetric};
use crate::node::header::{Header, IPV4, WIREGUARD};
use crate::node::home::Home;
use crate::node::network::derp::{Event, Relay};
use crate::node::network::disco::{self, Answer, Disco};
use crate::node::network::framing::Drops;
use crate::node::network::stun::{self, Outer};
use crate::node::packet::{Envelope, Packet as IpPacket, PacketBuf};
use crate::node::processor::ProcessorHandle;
use crate::node::route::RoutingTable;
use crate::node::scheduler::wireguard::{Batch, Hops};
use crate::node::{FlowId, FlowIdExt, MAX_MTU, NodeId};

/// Messages that a port may hold before its next hops have to wait in their own queues.
const OUTGOING: usize = 256;
/// Packets that may wait for the first handshake with a node behind a relay.
const WAITING: usize = 256;
/// Handshake requests that may wait for a later turn. A turn affords only one key exchange.
const REQUESTS: usize = 256;
/// Messages from the relay in one turn.
const RELAYED: usize = 64;

pub(crate) enum Update {
    Peer {
        id: NodeId,
        key: [u8; 32],
        allowed: Vec<std::net::Ipv4Addr>,
        /// Only a neighbour has an address. Relays reach the other nodes.
        neighbour: Option<SocketAddr>,
    },
    Routes(Vec<RoutingTableEntry>),
    Clients(Vec<TailnetClient>, Option<Vec<Access>>, bool),
    Exits(ExitRoutes),
    Listen(u16, mpsc::Sender<Website>),
    Answer(FlowId, u64, u8),
    /// The servers of the relay through which clients without a direct way reach the entry.
    Relay(Vec<RelayServer>),
}

impl Update {
    pub(crate) fn peer(id: NodeId, peer: TunnelPeer, address: Option<&str>) -> Option<Self> {
        Some(Self::Peer {
            id,
            key: node_key(&peer.node_key)?,
            allowed: vec![peer.virtual_addr, peer.user_space_addr],
            neighbour: address.map(str::parse).transpose().ok()?,
        })
    }
}

#[derive(Clone)]
pub struct Tunnel(mpsc::Sender<(Update, oneshot::Sender<()>)>);

impl Tunnel {
    /// Returns when the links and the processors use what the update brought.
    pub(crate) async fn update(&self, update: Update) {
        let (done, wait) = oneshot::channel();
        if self.0.send((update, done)).await.is_ok() {
            let _ = wait.await;
        }
    }

    pub(crate) async fn closed(&self) {
        self.0.closed().await;
    }
}

/// The sender, the source of a relayed message, and the message without the outer header.
type Received = (Endpoint, Option<NodeId>, Packet);
/// The flow, next hop and bytes that a sent message counts for. Handshakes count for nothing.
type Account = Option<(FlowId, NodeId, usize)>;

struct Port {
    socket: Socket,
    buffers: [BytesMut; 8],
    received: Vec<(SocketAddr, Packet)>,
    outgoing: Vec<(SocketAddr, Packet)>,
    accounts: Vec<Account>, // of the outgoing messages
}

impl Port {
    async fn ready(&mut self) {
        let received = &mut self.received;
        let deliver = |from, message| received.push((from, message));
        tokio::select! {
            biased;
            result = self.socket.receive(&mut self.buffers, deliver) => if let Err(error) = result {
                debug!(%error, "Failed to receive WireGuard messages");
            },
            _ = self.socket.writable(), if !self.outgoing.is_empty() => {}
        }
    }

    /// What the socket cannot take stays here for the next turn.
    fn flush(&mut self, node_id: NodeId, drops: &mut Drops, sent: &mut Vec<FlowMetric>) {
        let mut done = 0;
        while done < self.outgoing.len() {
            let mut accounts = self.accounts[done..].iter();
            let result = self.socket.send(&self.outgoing[done..], |result| {
                let account = accounts.next().copied().flatten();
                match (result, account) {
                    (Err(error), _) => {
                        if let Some(drops) = drops.record_count(1) {
                            warn!(drops, %error, "Failed to send a WireGuard message. If it is too \
                                long, lower `mtu` or raise the MTU of the network below");
                        }
                    }
                    (Ok(()), account) => count(sent, node_id, account),
                }
            });
            match result.now_or_never() {
                Some(Ok(n)) if n > 0 => done += n,
                _ => break,
            }
        }
        self.outgoing.drain(..done);
        self.accounts.drain(..done);
    }
}

fn count(sent: &mut Vec<FlowMetric>, node_id: NodeId, account: Account) {
    let Some((flow_id, hop, bytes)) = account else {
        return;
    };
    match sent.last_mut() {
        Some(m) if (m.flow_id, m.remote_node_id) == (flow_id, hop) => m.bytes += bytes,
        _ => sent.push(FlowMetric {
            flow_id,
            local_node_id: node_id,
            remote_node_id: hop,
            bytes,
        }),
    }
}

pub(crate) fn bind(config: &LocalConfig) -> Result<Vec<UdpSocket>, String> {
    let mut ports = vec![
        config.public_network_port.clone(),
        config.private_network_port.clone(),
    ];
    if let Some(port) = config.entry_port {
        ports = vec![port.to_string()];
    }
    ports.dedup();
    let open = |port: String| {
        UdpSocket::bind(format!("0.0.0.0:{port}"))
            .map_err(|e| format!("cannot open UDP port {port} for WireGuard: {e}"))
    };
    ports.into_iter().map(open).collect()
}

/// The task ends when its handle or the last sender of updates is dropped, and a thread that was
/// started for it ends too. Linux needs one: on the node's workers the task would move from core
/// to core, and none of them would be busy enough to raise its clock.
pub(crate) fn start(
    home: Home,
    mut config: LocalConfig,
    secret: StaticSecret,
    sockets: Vec<UdpSocket>,
    processors: ProcessorHandle,
    reporter: ControllerReporterHandle,
) -> Result<(Tunnel, AbortOnDropHandle<()>), String> {
    let (sender, updates) = mpsc::channel(64);
    let workers = Handle::current();
    let context = home.runtime.enter(); // The sockets register with the thread that polls them.
    let mut ports = Vec::new();
    for socket in sockets {
        ports.push(Port {
            socket: Socket::new(socket).map_err(|e| format!("cannot set up WireGuard: {e}"))?,
            buffers: Default::default(),
            received: Vec::new(),
            outgoing: Vec::new(),
            accounts: Vec::new(),
        });
    }
    let local = vec![config.local_address, config.user_space_address];
    let mtu = usize::from(config.mtu()).min(MAX_MTU);
    let disco = Disco::new(secret.to_bytes(), &config);
    let mut peers = Peers::new(secret, local, mtu, 100);
    if config.protocol != Protocol::WireGuard {
        // For the queue of the clients.
        config.queue_capacity.get_or_insert(WIREGUARD_QUEUE);
    }
    peers.config = config.clone();
    if !config.wireguard_encryption {
        warn!(
            node_id = config.node_id,
            "WireGuard links run without encryption. Anyone on the way can read, change and forge \
             the packets"
        );
    }
    let owner = Owner {
        peers,
        routes: RoutingTable::new(config.clone()),
        // This key never leaves the node, so nobody can guess a flow from its label.
        labels: Blake2sMac::new_from_slice(StaticSecret::random().as_bytes()).unwrap(),
        label: (0, 0),
        hops: Hops::default(),
        drops: Drops::default(),
        arrived: Vec::new(),
        requests: VecDeque::new(),
        next_tick: Instant::now(),
        config,
        ports,
        sent: Vec::new(),
        relay: None,
        disco,
        outer: Outer::default(),
        workers,
        updates,
        processors,
        reporter,
    };
    drop(context);
    let task = AbortOnDropHandle::new(home.spawn(owner.run()));
    Ok((Tunnel(sender), task))
}

struct Owner {
    config: LocalConfig,
    ports: Vec<Port>,
    sent: Vec<FlowMetric>,
    relay: Option<Relay>,
    disco: Disco,
    outer: Outer,
    workers: Handle, // for the relay, whose encryption must not use this task's thread
    updates: mpsc::Receiver<(Update, oneshot::Sender<()>)>,
    peers: Peers,
    /// Handshakes, answers and keepalives need a route, but no processor sees them.
    routes: RoutingTable,
    labels: Blake2sMac<U16>,
    label: (FlowId, u64), // the latest
    hops: Hops,
    drops: Drops,
    arrived: Vec<IpPacket>,
    requests: VecDeque<Received>,
    next_tick: Instant,
    processors: ProcessorHandle,
    reporter: ControllerReporterHandle,
}

fn log_choices<T: Eq + std::fmt::Display>(
    previous: &[(T, Option<NodeId>)],
    new: &[(T, Option<NodeId>)],
) {
    for pair @ (dest, node) in new {
        if !previous.contains(pair) {
            match node {
                Some(id) => info!("Selected exit {id} for {dest}"),
                None => warn!("No connected exit for {dest}"),
            }
        }
    }
    for (dest, _) in previous {
        if !new.iter().any(|(d, _)| d == dest) {
            warn!("Removed exit destination {dest}");
        }
    }
}

impl Owner {
    async fn run(mut self) {
        // The queue of all clients has the entry's own number, so an idle client needs no task.
        if self.config.is_entry() {
            self.link(self.config.node_id).await;
        }
        loop {
            self.peers.start_turn();
            let mut update = None;
            let mut batch = None;
            let mut relayed = None;
            {
                let relay = async {
                    match &mut self.relay {
                        Some(relay) => relay.recv().await,
                        None => std::future::pending().await,
                    }
                };
                let ready = eligible(&self.peers, &self.ports);
                let (first, second) = self.ports.split_first_mut().unwrap();
                let second = async {
                    match second.first_mut() {
                        Some(port) => port.ready().await,
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    next = self.updates.recv() => match next {
                        Some(next) => update = Some(next),
                        None => break,
                    },
                    Some(next) = self.hops.recv(&ready) => batch = Some(next),
                    _ = first.ready() => {}
                    _ = second => {}
                    Some(event) = relay => relayed = Some(event),
                    _ = sleep_until(self.next_tick) => {}
                    _ = std::future::ready(()), if !self.requests.is_empty() => {}
                }
            }
            if let Some((update, done)) = update {
                self.update(update).await;
                let _ = done.send(());
            }
            while self.peers.incoming_budget > 0
                && let Some(request) = self.requests.pop_front()
            {
                if let Err(reason) = self.open(request) {
                    self.drops.record(reason, None);
                }
            }
            // Every turn reads and sends, also if the other side has always work.
            for port in 0..self.ports.len() {
                if self.ports[port].received.is_empty() {
                    let _ = self.ports[port].ready().now_or_never();
                }
                let mut received = std::mem::take(&mut self.ports[port].received);
                for (from, message) in received.drain(..) {
                    if let Err(reason) = self.accept((port, from), message) {
                        self.drops.record(reason, None);
                    }
                }
                self.ports[port].received = received;
            }
            for _ in 0..RELAYED {
                let next = || self.relay.as_mut()?.try_recv();
                match relayed.take().or_else(next) {
                    Some(Event::Packet(key, message)) => {
                        if let Err(reason) = self.accept_relayed(key, message) {
                            self.drops.record(reason, None);
                        }
                    }
                    Some(Event::Connected(stun)) => {
                        self.peers.relay = true;
                        self.outer = Outer::new(Some(stun));
                    }
                    Some(Event::Disconnected) => self.peers.relay = false,
                    None => break,
                }
            }
            if !self.arrived.is_empty() {
                let arrived = std::mem::take(&mut self.arrived);
                self.processors.process_packets(arrived).await;
            }
            for _ in 0..5 {
                let ready = eligible(&self.peers, &self.ports);
                let next = || self.hops.recv(ready).now_or_never().flatten();
                let Some((hop, packets)) = batch.take().or_else(next) else {
                    break;
                };
                self.transmit(hop, packets);
            }
            if self.next_tick <= Instant::now() {
                let mut messages = Vec::new();
                self.next_tick = self
                    .peers
                    .tick(|id, message, to| messages.push((id, message, to)));
                for (id, message, to) in messages {
                    if let Some(to) = to {
                        let _ = self.emit(id, to, message, None);
                    } else {
                        self.control(id, message);
                    }
                }
            }
            let expired = std::mem::take(&mut self.peers.expired);
            if expired > 0 {
                self.drops
                    .add(expired, "no session with the destination", None, None);
            }
            let mut sent = std::mem::take(&mut self.sent);
            for port in &mut self.ports {
                port.flush(self.config.node_id, &mut self.drops, &mut sent);
            }
            self.reporter.send(sent);
            tokio::task::yield_now().await;
        }
        self.hops.shutdown().await;
    }

    async fn update(&mut self, update: Update) {
        let (id, key, allowed, neighbour) = match update {
            Update::Peer {
                id,
                key,
                allowed,
                neighbour,
            } => (id, PublicKey::from(key), allowed, neighbour),
            Update::Routes(routes) => {
                self.routes.install_routes(routes);
                // They were sent for the old next hops.
                for peer in self.peers.peers.values_mut() {
                    self.peers.expired += peer.waiting.drain(..).count();
                }
                return;
            }
            Update::Listen(port, requests) => {
                self.peers.connections.listen(port, requests);
                return;
            }
            Update::Answer(id, order, code) => {
                if let Some(client) = self.config.client(id.src_ip())
                    && let Some(peer) = self.peers.peers.get(&client)
                    && let Some(packet) = self.peers.connections.answer(
                        id,
                        order,
                        code,
                        self.config.local_address,
                        peer.rules.as_ref(),
                    )
                {
                    self.arrived.push(packet);
                }
                return;
            }
            Update::Exits(exits) => {
                log_choices(&self.peers.exits.choices, &exits.choices);
                log_choices(self.peers.exits.names(), exits.names());
                for (id, peer) in &mut self.peers.peers {
                    peer.exit = exits.connected.binary_search(id).is_ok();
                }
                self.peers.connections.update(&exits);
                self.peers.exits = exits;
                return;
            }
            Update::Clients(clients, access, renew) => {
                let keys = clients
                    .iter()
                    .filter_map(|client| public_key(client.disco_key.as_deref()?, "discokey:"));
                self.disco.set_clients(keys.collect());
                self.peers.set_clients(clients, access);
                if renew {
                    self.peers.renew_clients();
                }
                self.next_tick = Instant::now();
                return;
            }
            Update::Relay(servers) => {
                // The controller repeats it at each reconnect.
                if self.relay.as_ref().map_or(&[][..], Relay::servers) != servers {
                    self.peers.relay = false;
                    let secret = self.peers.secret.to_bytes();
                    self.relay =
                        (!servers.is_empty()).then(|| Relay::start(&self.workers, servers, secret));
                }
                return;
            }
        };
        if !self.peers.usable(&key) {
            error!(
                node_id = id,
                "Ignored a node with an unusable WireGuard key"
            );
            return;
        }
        // The controller hands out a free ID again. Its messages must count for one node.
        if let Some(old) = self.peers.holder(key.as_bytes()).filter(|old| *old != id) {
            self.peers.remove(old);
            self.hops.remove(old).await;
        }
        let hint = neighbour.map(|address| (0, address));
        let known = self.peers.peers.get(&id).is_some_and(|p| p.hint.is_some());
        let fresh = self.peers.install(id, key, hint, allowed);
        if !self.config.wireguard_encryption {
            self.peers.open(id);
        }
        if neighbour.is_none() {
            self.hops.remove(id).await;
        } else if fresh || !known {
            self.link(id).await;
            info!(node_id = id, "Added a WireGuard neighbour");
            self.next_tick = Instant::now();
        }
    }

    async fn link(&mut self, id: NodeId) {
        let scheduler = self.hops.replace(id, &self.config).await;
        if self.processors.add_node(id, scheduler).is_err() {
            error!(node_id = id, "No packet processor took the WireGuard link");
        }
    }

    /// The key tells senders apart like an address, and proves as little.
    fn accept_relayed(&mut self, key: [u8; 32], message: Packet) -> Result<(), &'static str> {
        if disco::is_disco(&message) {
            return match self.disco.answer(None, &message)? {
                Some(Answer::Pong(pong)) => self.relay_disco(key, &pong),
                Some(Answer::Call(client, addresses)) => self.open_way((client, key), addresses),
                None => Ok(()),
            };
        }
        let ip = Ipv6Addr::from(*key.first_chunk::<16>().unwrap());
        self.accept((RELAY, (ip, 0).into()), message)
    }

    fn relay_disco(&self, key: [u8; 32], message: &[u8]) -> Result<(), &'static str> {
        let relay = self.relay.as_ref().ok_or("no relay")?;
        relay.send(key, Packet::copy_from(message))
    }

    /// First the pings open the router in front of this node for the client. Then the client
    /// hears of the outer address, and its own pings open the router in front of it.
    fn open_way(
        &mut self,
        client: stun::Caller,
        addresses: Vec<SocketAddr>,
    ) -> Result<(), &'static str> {
        let ping = self.disco.ping(&client.0).unwrap_or_default();
        for address in addresses {
            self.send_disco(0, address, &ping);
        }
        if let Some(address) = self.outer.address() {
            return self.call(client, address);
        }
        if let Some((server, question)) = self.outer.ask(client) {
            self.send_disco(0, server, &question);
        }
        Ok(())
    }

    fn call(&self, (client, key): stun::Caller, address: SocketAddr) -> Result<(), &'static str> {
        match self.disco.call(&client, address) {
            Some(message) => self.relay_disco(key, &message),
            None => Ok(()), // It has just lost its access.
        }
    }

    fn send_disco(&mut self, port: usize, to: SocketAddr, message: &[u8]) {
        let port = &mut self.ports[port];
        if port.outgoing.len() < OUTGOING {
            port.outgoing.push((to, Packet::copy_from(message)));
            port.accounts.push(None);
        }
    }

    /// Anybody can send these bytes. A relay reads only the outer header, and checks that it
    /// comes from a neighbour. Everything else needs a tag from the peer's session. Without
    /// encryption, the neighbour's address is the only check. Clients are always encrypted, and
    /// the first byte tells their messages from the packets of a neighbour.
    fn accept(&mut self, from: Endpoint, mut message: Packet) -> Result<(), &'static str> {
        if disco::is_disco(&message) {
            if let Some(Answer::Pong(pong)) = self.disco.answer(Some(from.1), &message)? {
                self.send_disco(from.0, from.1, &pong);
            }
            return Ok(());
        }
        if stun::is_answer(&message) {
            let (address, clients) = self.outer.learn(from.1, &message)?;
            return clients
                .into_iter()
                .try_for_each(|client| self.call(client, address));
        }
        let mut source = None;
        let encrypted = self.config.wireguard_encryption;
        if message.first() == Some(&5) || !encrypted && !self.config.is_entry() {
            let kind = if encrypted { WIREGUARD } else { IPV4 };
            let header = Header::parse(&message)
                .filter(|h| h.kind == kind && h.hops > 0)
                .filter(|h| (h.path as usize) < FIRST_TREE_PATH)
                .ok_or("invalid header, or not the same wireguard_encryption everywhere")?;
            if !self.peers.neighbours.contains_key(&from) {
                return Err("message from an unknown neighbour");
            }
            message.buf_mut().advance(Header::LEN);
            if !encrypted {
                let len = ipv4(&message).map(|ip| usize::from(ip.header.total_len.get()));
                if len != Some(message.len()) || message.len() > self.peers.mtu {
                    return Err("malformed or oversized packet");
                }
                // The processors check the path and its two ends, as on QUIC links.
                let bytes = std::mem::take(message.buf_mut()).freeze();
                self.arrived.push(IpPacket::from_link(header, bytes));
                return Ok(());
            }
            if !well_formed(&message, MAX_MTU) {
                return Err("malformed WireGuard message");
            }
            if header.destination as NodeId != self.config.node_id {
                let flow_id = self.routes.sealed_flow_id(header)?;
                let bytes = std::mem::take(message.buf_mut()).freeze();
                let packet = IpPacket::of_flow(flow_id, Envelope::Link(header), bytes);
                self.arrived.push(packet);
                return Ok(());
            }
            if !self.routes.ends_here(header) {
                return Err("relayed message outside its path");
            }
            source = Some(header.source as NodeId);
        }
        if message.len() != 148 || message[0] != 1 || self.peers.incoming_budget > 0 {
            return self.open((from, source, message));
        } else if self.requests.len() == REQUESTS {
            return Err("too many handshake requests");
        }
        let request = (from, source, Packet::copy_from(&message[..]));
        self.requests.push_back(request);
        Ok(())
    }

    fn open(&mut self, (from, source, message): Received) -> Result<(), &'static str> {
        let (id, result, envelope) = self
            .peers
            .receive(from, source, message)
            .ok_or("WireGuard message refused")?;
        let mut arrived = None;
        match result {
            TunnResult::WriteToTunnel(ip) if !ip.is_empty() => arrived = Some(ip),
            TunnResult::WriteToNetwork(reply) if source.is_none() => {
                self.emit(id, from, reply.into(), None)?;
            }
            TunnResult::WriteToNetwork(reply) => self.relay_control(id, reply.into())?,
            _ => {}
        }
        let Some(peer) = self.peers.peers.get_mut(&id) else {
            return Ok(());
        };
        if let Some(mut ip) = arrived {
            let base = self.config.virtual_base_addr;
            let allowed = matches!(envelope, Envelope::Exit(_))
                || peer
                    .rules
                    .as_ref()
                    .is_none_or(|rules| rules.client_sends(base, &ip));
            if !allowed {
                filter::record(&mut self.drops, &ip);
            } else {
                let bytes = PacketBuf::from_bytes_mut(std::mem::take(ip.buf_mut()));
                let mut packet = IpPacket::new(bytes.len(), bytes);
                packet.envelope = envelope;
                self.arrived.push(packet);
            }
        }
        if peer.confirmed {
            for (hop, packet) in std::mem::take(&mut peer.waiting) {
                self.transmit(hop, Batch::from_iter([packet]));
            }
        }
        Ok(())
    }

    fn transmit(&mut self, hop: NodeId, packets: Batch) {
        let clients = hop == self.config.node_id;
        if !clients && self.peers.peers.get(&hop).is_none_or(|p| p.retry.is_some()) {
            let reason = "no session with the next hop";
            return self.drops.add(packets.len(), reason, None, None);
        }
        for packet in packets {
            let (flow_id, header) = (packet.flow_id, packet.envelope.header());
            let client = header.filter(|_| clients).map(|h| h.destination as NodeId);
            let hop = client.unwrap_or(hop);
            if let Err(reason) = self.send(hop, packet) {
                self.drops.add(1, reason, header, Some(flow_id));
            }
        }
    }

    fn send(&mut self, hop: NodeId, mut packet: IpPacket) -> Result<(), &'static str> {
        let header = packet.envelope.header().ok_or("packet without a path")?;
        let bytes = charge(&packet);
        if header.kind == WIREGUARD {
            // The lower half of the flow ID is the label. The relay cannot know the ports.
            let flow_id = packet.flow_id >> 64 << 64;
            let account = (bytes > 0).then_some((flow_id, hop, bytes));
            let message = Packet::copy_from(packet.bytes());
            return self.post(hop, Some(header), message, account);
        }
        if header.path as usize >= FIRST_TREE_PATH {
            return Err("WireGuard links carry no multicast. Use TCP or QUIC");
        }
        if bytes > self.peers.mtu {
            return Err("packet larger than the MTU");
        }
        // Only packets for clients have path 0.
        if !self.config.wireguard_encryption && header.path != 0 {
            let account = Some((packet.flow_id, hop, bytes));
            let message = Packet::from_bytes(packet.into_buffer());
            return self.post(hop, Some(header), message, account);
        }
        let to = header.destination as NodeId;
        let peer = self.peers.peers.get_mut(&to).ok_or("unknown destination")?;
        let mut answer = false;
        if self.config.split_tcp == nextmini_messages::SplitTcp::All
            && peer.client
            && header.source as NodeId == self.config.node_id
            && packet.flow_id.src_ip() == self.config.local_address
            && self.peers.connections.listener(packet.flow_id.src_port())
            && packet.tcp_flags().is_some()
        {
            // Queue an unconfirmed client's packet unchanged. We check it again on delivery.
            if peer.confirmed {
                let Some(reply) = self.peers.connections.restore(packet) else {
                    return Ok(());
                };
                packet = reply;
                if filter::exit_packet(peer.rules.as_ref(), packet.bytes(), true).is_none() {
                    filter::record(&mut self.drops, packet.bytes());
                    return Ok(());
                }
            }
        } else if peer.client && self.config.is_outside(packet.flow_id.src_ip()) {
            let source = header.source as NodeId;
            let exits = &self.peers.exits;
            answer = packet.flow_id.src_port() == 53
                && exits
                    .dns
                    .as_ref()
                    .is_some_and(|d| d.resolver == packet.flow_id.src_ip())
                && peer.may_resolve()
                && exits.connected.binary_search(&source).is_ok()
                && (!peer.confirmed || self.peers.connections.dns.answer(source, packet.bytes()));
            if !answer {
                let Some(segment) = filter::exit_packet(peer.rules.as_ref(), packet.bytes(), true)
                else {
                    filter::record(&mut self.drops, packet.bytes());
                    return Ok(());
                };
                self.peers
                    .connections
                    .route(exits, packet.bytes(), segment, Some(source))
                    .ok_or("no matching connection for exit reply")?;
            }
        } else if let Some(rules) = &mut peer.rules
            && !rules.node_sends(self.config.virtual_base_addr, packet.bytes())
        {
            filter::record(&mut self.drops, packet.bytes());
            return Ok(());
        }
        if !peer.confirmed {
            if peer.waiting.len() == WAITING {
                return Err("no session with the destination yet");
            }
            peer.waiting.push((hop, packet));
            if peer.tunnel.is_none() {
                self.peers.tunnel(to);
                self.next_tick = Instant::now();
            }
            return Ok(());
        }
        let probe = peer.client && std::mem::take(&mut peer.probe) && !peer.heard;
        let account = Some((packet.flow_id, hop, bytes));
        let outer = (hop != to).then(|| Header {
            kind: WIREGUARD,
            label: self.label(packet.flow_id),
            ..header
        });
        let mut plain = Packet::from_bytes(packet.into_buffer());
        if answer {
            dns::rewrite(plain.buf_mut(), 12, self.config.local_address);
        }
        let sealed = self.peers.seal(to, plain).map_err(|_| "session used up")?;
        if probe && let Some(relay) = &self.relay {
            let _ = relay.send(self.peers.peers[&to].key, Packet::copy_from(&sealed[..]));
        }
        self.post(hop, outer, sealed, account)
    }

    /// Relays tell flows apart by this number, but cannot find their addresses or ports in it.
    fn label(&mut self, flow_id: FlowId) -> u64 {
        if self.label.0 != flow_id {
            let mac = self.labels.clone().chain_update(flow_id.to_be_bytes());
            let tag = mac.finalize().into_bytes();
            self.label = (flow_id, u64::from_be_bytes(*tag.first_chunk().unwrap()));
        }
        self.label.1
    }

    /// Handshakes and keepalives go straight to a neighbour, unless its packets take a relay.
    fn control(&mut self, id: NodeId, message: Packet) {
        let peer = &self.peers.peers[&id];
        let relayed = peer.waiting.iter().any(|(hop, _)| *hop != id);
        let result = if self.peers.way(id).is_some() && !relayed {
            self.post(id, None, message, None)
        } else {
            self.relay_control(id, message)
        };
        if let Err(reason) = result {
            self.drops.record(reason, None);
        }
    }

    fn relay_control(&mut self, id: NodeId, message: Packet) -> Result<(), &'static str> {
        let peers = &self.peers.peers;
        let usable = |hop| hop != id && peers.get(&hop).is_some_and(|p| p.confirmed);
        let path = self.routes.control_path(id, usable);
        let (header, hop) = path.ok_or("no ready relay on a path to the node")?;
        self.post(hop, Some(header), message, None)
    }

    fn post(
        &mut self,
        hop: NodeId,
        header: Option<Header>,
        mut message: Packet,
        account: Account,
    ) -> Result<(), &'static str> {
        let to = self.peers.way(hop).ok_or("unknown next hop")?;
        if let Some(header) = header {
            let mut bytes = BytesMut::with_capacity(Header::LEN + message.len());
            bytes.extend_from_slice(&header.to_bytes());
            bytes.extend_from_slice(&message);
            message = Packet::from_bytes(bytes);
        }
        if to.0 == RELAY
            && let Some(known) = self.peers.copy_way(hop)
        {
            let copy = Packet::copy_from(&message[..]);
            // Tailscale 1.104.7 can answer simultaneous copies of a handshake
            // with different sessions and discard the one we just accepted.
            if message[0] == 1 {
                let due = Instant::now() + Duration::from_millis(100);
                self.peers.peers.get_mut(&hop).unwrap().fallback = Some((due, copy));
            } else {
                self.emit(hop, known, copy, None)?;
            }
        }
        self.emit(hop, to, message, account)
    }

    fn emit(
        &mut self,
        peer: NodeId,
        (port, to): Endpoint,
        message: Packet,
        account: Account,
    ) -> Result<(), &'static str> {
        if port == RELAY {
            let relay = self.relay.as_ref().ok_or("no relay")?;
            relay.send(self.peers.peers[&peer].key, message)?;
            count(&mut self.sent, self.config.node_id, account);
        } else {
            self.ports[port].outgoing.push((to, message));
            self.ports[port].accounts.push(account);
        }
        Ok(())
    }
}

/// A next hop whose handshake failed is served too, to drop its packets. The queue of the
/// clients has no peer. It waits for both ports.
fn eligible<'a>(peers: &'a Peers, ports: &[Port]) -> impl Fn(NodeId) -> bool + use<'a> {
    let open = [0, 1].map(|i| {
        let port = ports.get(i);
        port.is_some_and(|p| p.outgoing.len() < OUTGOING)
    });
    let all_open = ports.iter().all(|p| p.outgoing.len() < OUTGOING);
    move |id| {
        peers.peers.get(&id).map_or(all_open, |p| {
            p.retry.is_some() || p.confirmed && p.endpoint().is_some_and(|(port, _)| open[port])
        })
    }
}
