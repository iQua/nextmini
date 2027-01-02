//! The registry orders joins and peer announcements. Only the connection task owns its socket.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use futures_util::stream::{FuturesUnordered, StreamExt};
use nextmini_messages::{
    ControllerToDataplane, ExitDns, ExitRoutes, Protocol, SplitTcp, TokenBucketSpec, TunnelPeer,
    first_client,
};
use sqlx::PgPool;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};
use x25519_dalek::{PublicKey, StaticSecret};

use crate::addr::shares_private_network;
use crate::config::{Config, ExitDestination, LinkRate};
use crate::models::Node;
use crate::tailnet::entry::{ClientList, Clients, EntryNode};
use crate::tailnet::keys::NodeKey;

const NODE_QUEUE_CAPACITY: usize = 1024;
const REJOIN: Duration = Duration::from_secs(10);

/// For each destination, nodes in database priority order.
pub type ExitTable = BTreeMap<ExitDestination, Vec<usize>>;

#[derive(Clone)]
pub struct Nodes(mpsc::Sender<Command>);

#[derive(Clone)]
pub struct Key {
    pub id: usize,
    // The registry owns the only strong sender. Eviction must close the receiver.
    queue: mpsc::WeakSender<Message>,
}

pub struct Session {
    pub key: Key,
    pub queue: mpsc::Receiver<Message>,
    pub peers: Vec<ControllerToDataplane>,
    pub topology_ready: bool,
}

/// The session, or the reason to give the node for refusing it.
type Joined = Result<Session, String>;

struct Join {
    node: Node,
    reply: oneshot::Sender<Result<Joined>>,
}

enum Command {
    Join(Join),
    Leave(Key),
    Ready(Key),
    Send(usize, Message),
    Broadcast(Message),
    Exits(ExitTable),
    Ids(oneshot::Sender<Vec<usize>>),
}

pub fn encode(message: &ControllerToDataplane) -> Result<Message> {
    Ok(Message::binary(rmp_serde::to_vec(message)?))
}

pub fn parse_node_key(text: &str) -> Option<NodeKey> {
    let key: NodeKey = text.parse().ok()?;
    // A key of low order gives the same shared secret, all zeroes, with every other key.
    let shared = StaticSecret::from([1; 32]).diffie_hellman(&PublicKey::from(key.0));
    // X25519 ignores the top bit, so a set one would be a second spelling of the same key.
    let canonical = key.0[31] < 0x80 && key.to_string() == text;
    (canonical && shared.was_contributory()).then_some(key)
}

pub fn link_rate(link: &LinkRate) -> ControllerToDataplane {
    ControllerToDataplane::SetLinkRate {
        node_id: link.dst_node_id,
        spec: TokenBucketSpec {
            rate: link.rate,
            bucket_size: link.bucket_size,
        },
    }
}

impl Nodes {
    pub fn start(pool: Arc<PgPool>, config: &Config, clients: Option<Clients>) -> Self {
        let (tx, rx) = mpsc::channel(256);
        let mut registry = Registry::new(config);
        registry.clients = clients;
        tokio::spawn(registry.run(pool, rx));
        Self(tx)
    }

    pub async fn join(&self, node: Node) -> Result<Joined> {
        let (reply, joined) = oneshot::channel();
        self.0.send(Command::Join(Join { node, reply })).await?;
        joined.await?
    }

    pub async fn leave(&self, key: Key) {
        let _ = self.0.send(Command::Leave(key)).await;
    }

    pub async fn ready(&self, key: &Key) -> Result<()> {
        self.0.send(Command::Ready(key.clone())).await?;
        Ok(())
    }

    pub async fn send(&self, id: usize, message: Message) -> Result<()> {
        self.0.send(Command::Send(id, message)).await?;
        Ok(())
    }

    pub async fn broadcast(&self, message: Message) -> Result<()> {
        self.0.send(Command::Broadcast(message)).await?;
        Ok(())
    }

    pub async fn exits(&self, exits: ExitTable) -> Result<()> {
        self.0.send(Command::Exits(exits)).await?;
        Ok(())
    }

    pub async fn ids(&self) -> Result<Vec<usize>> {
        let (reply, ids) = oneshot::channel();
        self.0.send(Command::Ids(reply)).await?;
        Ok(ids.await?)
    }
}

struct Peer {
    node: Node,
    ready: bool,
    advertised: Option<ExitRoutes>,
    queue: mpsc::Sender<Message>,
}

impl Peer {
    fn send(&self, message: Message) -> bool {
        if let Err(error) = self.queue.try_send(message) {
            warn!(node_id = self.node.id, %error, "Closing the control connection so the node can resync");
            return false;
        }
        true
    }
}

struct Registry {
    active: BTreeMap<usize, Peer>,
    neighbors: HashSet<(usize, usize)>,
    /// The nodes with a link in the topology.
    linked: HashSet<usize>,
    /// The first address of the virtual and of the user-space network.
    bases: [Ipv4Addr; 2],
    net_mask: Ipv4Addr,
    all_peers: bool,
    /// WireGuard needs the keys of all nodes, and both ends of a link open it.
    wireguard: bool,
    expected: Option<usize>,
    first_registration: Option<Instant>,
    registration_logged: bool,
    ready_logged: HashSet<usize>,
    /// At most 1024 of the nodes that the topology has no room for.
    extra_logged: HashSet<usize>,
    rates: Vec<LinkRate>,
    topology_ready: bool,
    clients: Option<Clients>,
    exits: Option<ExitTable>,
    split_entry: bool,
    exit_warned: HashSet<usize>,
    rejoin_until: Option<Instant>,
}

impl Registry {
    fn new(config: &Config) -> Self {
        let edges = config.topology.edges.iter();
        let neighbors: HashSet<_> = edges
            .map(|&(a, b)| (a.min(b) as usize, a.max(b) as usize))
            .collect();
        let wireguard = config.protocol == Protocol::WireGuard;
        let entry = config.tailnet.as_ref().and_then(|t| t.entry);
        Self {
            active: BTreeMap::new(),
            linked: neighbors.iter().flat_map(|&(a, b)| [a, b]).collect(),
            neighbors,
            bases: [config.base_addr, config.user_space_base_addr],
            net_mask: config.net_mask,
            all_peers: config.max_server_port != 0 || wireguard,
            wireguard,
            expected: config.topology.n_nodes,
            first_registration: None,
            registration_logged: false,
            ready_logged: HashSet::new(),
            extra_logged: HashSet::new(),
            rates: config.link_rates.clone(),
            topology_ready: false,
            clients: None,
            exits: None,
            split_entry: config
                .nodes
                .iter()
                .find(|n| Some(n.node_id) == entry)
                .is_some_and(|n| n.split_tcp == SplitTcp::All),
            exit_warned: HashSet::new(),
            rejoin_until: None,
        }
    }

    async fn run(mut self, pool: Arc<PgPool>, mut commands: mpsc::Receiver<Command>) {
        // Reserve each ID before writing its address. A slow database write must not
        // delay unrelated deliveries, leaves or duplicate-ID refusals.
        let mut pending = HashMap::new();
        let mut saves = FuturesUnordered::new();
        let mut changed = true;
        loop {
            let count = self.active.len();
            if changed && let Err(error) = self.sync_exits() {
                warn!(%error, "Failed to send the exit list");
            }
            if self.active.len() != count {
                continue; // An exit did not take its update.
            }
            changed = false;
            self.publish_entry();
            tokio::select! {
                Some(()) = async {
                    tokio::time::sleep_until(self.rejoin_until?).await;
                    Some(())
                } => {
                    self.rejoin_until = None;
                    changed = true;
                }
                Some(()) = async { self.clients.as_mut()?.list.changed().await.ok() } => if let Err(error) = self.send_clients() {
                    warn!(%error, "Failed to encode the list of Tailscale clients");
                },
                Some((Join { node, reply }, result)) = saves.next() => {
                    pending.remove(&node.id);
                    if reply.is_closed() {
                        continue;
                    }
                    let result: Result<()> = result;
                    changed = true;
                    let joined = result.and_then(|()| self.register(node).map(Ok));
                    if let Err(Ok(Ok(session))) = reply.send(joined) {
                        self.leave(&session.key);
                    }
                }
                command = commands.recv() => match command {
                    None => return,
                    Some(Command::Join(join)) => {
                        if let Some(reason) = self.conflict(&join.node, &pending) {
                            let _ = join.reply.send(Ok(Err(reason)));
                        } else if pending.len() >= self.expected.unwrap_or_default().max(1024) {
                            let _ = join.reply.send(Err(anyhow::anyhow!("Too many pending registrations")));
                        } else {
                            pending.insert(join.node.id, join.node.node_key);
                            saves.push(save_address(&pool, join));
                        }
                    }
                    Some(Command::Exits(exits)) => {
                        self.exits = Some(exits);
                        changed = true;
                    }
                    Some(Command::Send(id, message)) => self.send(id, message),
                    Some(Command::Broadcast(message)) => self.broadcast(message),
                    Some(Command::Ids(reply)) => {
                        let _ = reply.send(self.active.keys().copied().collect());
                    }
                    Some(Command::Leave(key)) => self.leave(&key),
                    Some(Command::Ready(key)) => {
                        if let Err(error) = self.ready(&key) {
                            warn!(node_id = key.id, %error, "Failed to encode topology update");
                        }
                    }
                }
            }
            changed |= self.active.len() != count;
        }
    }

    fn sync_exits(&mut self) -> Result<()> {
        let (Some(table), Some(link)) = (&self.exits, &self.clients) else {
            return Ok(());
        };
        // Keep the entry's last choices until the listed exits have rejoined.
        if self.rejoin_until.is_some()
            && table
                .values()
                .flatten()
                .all(|id| self.active.contains_key(id))
        {
            self.rejoin_until = None;
        }
        let connected: Vec<_> = self
            .active
            .iter()
            .filter_map(|(&id, p)| p.node.allow_exit.then_some(id))
            .collect();
        let split =
            self.split_entry && link.resolver.is_some() && self.active.contains_key(&link.entry);
        let mut evicted = Vec::new();
        for (&id, peer) in &mut self.active {
            let mut exits = ExitRoutes::default();
            if peer.node.allow_exit {
                exits.split_tcp = split && id != link.entry;
                exits.private = table
                    .iter()
                    .filter_map(|(dest, ids)| {
                        let ExitDestination::Range(range) = dest else {
                            return None;
                        };
                        (range.network.is_private() && ids.contains(&id)).then_some(*range)
                    })
                    .collect();
            } else if !self.exit_warned.contains(&id) && table.values().any(|ids| ids.contains(&id))
            {
                warn!("Set allow_exit = true on node {id} to let it forward exit traffic.");
                self.exit_warned.insert(id);
            }
            if id == link.entry {
                if self.rejoin_until.is_some() {
                    continue;
                }
                exits.connected.clone_from(&connected);
                let mut names = Vec::new();
                for (dest, ids) in table {
                    let node = ids
                        .iter()
                        .copied()
                        .find(|id| connected.binary_search(id).is_ok());
                    match dest {
                        ExitDestination::Range(range) => exits.choices.push((*range, node)),
                        ExitDestination::Name(name) => names.push((name.clone(), node)),
                    }
                }
                names.sort_by_key(|(name, _)| std::cmp::Reverse(name.len()));
                exits.dns = link.resolver.map(|resolver| ExitDns { resolver, names });
                exits
                    .choices
                    .sort_by_key(|(range, _)| std::cmp::Reverse(range.mask));
            } else if !peer.node.allow_exit {
                continue;
            }
            if peer.advertised.as_ref() != Some(&exits) {
                let update = encode(&ControllerToDataplane::SetExits {
                    exits: exits.clone(),
                })?;
                if !peer.send(update) {
                    evicted.push(id);
                }
                peer.advertised = Some(exits);
            }
        }
        for id in evicted {
            self.active.remove(&id);
        }
        Ok(())
    }

    /// Every list is complete, so a node that was away misses nothing.
    fn send_clients(&mut self) -> Result<()> {
        let Some(link) = &mut self.clients else {
            return Ok(());
        };
        let ClientList { clients, access } = link.list.borrow_and_update().clone();
        if let Some(peer) = self.active.get(&link.entry)
            && !peer.send(encode(&ControllerToDataplane::SetClients {
                clients,
                access,
            })?)
        {
            self.active.remove(&link.entry);
        }
        Ok(())
    }

    /// Clients keep the last key and address while the entry is away. A new key waits until the
    /// entry is ready. Its list of clients is then on the way and normally arrives before their
    /// first handshake, which the entry would refuse otherwise.
    fn publish_entry(&self) {
        let Some(link) = &self.clients else {
            return;
        };
        let entry = self.active.get(&link.entry).filter(|peer| peer.ready);
        let current = entry.and_then(|peer| entry_node(&peer.node, link.port));
        let current = current.filter(|node| node.endpoint.is_some() || !link.relay.is_empty());
        link.node.send_if_modified(|last| {
            let away = |last: &EntryNode| EntryNode {
                online: false,
                ..last.clone()
            };
            let next = current.or_else(|| last.as_ref().map(away));
            let modified = *last != next;
            *last = next;
            modified
        });
    }

    fn conflict(&self, node: &Node, pending: &HashMap<i32, Option<NodeKey>>) -> Option<String> {
        let id = node.id;
        let first = first_client(self.net_mask);
        if self.clients.is_some() && id as usize >= first {
            return Some(format!(
                "node ID {id} belongs to a Tailscale client. Use a number below {first}"
            ));
        }
        if self.active.contains_key(&(id as usize)) || pending.contains_key(&id) {
            return Some(format!("node ID {id} is already in use"));
        }
        if self.wireguard {
            if node.node_key.is_none() {
                return Some(format!(
                    "node {id} sent no WireGuard key. Run the same Nextmini release everywhere"
                ));
            }
            let waiting = pending.keys().map(|&id| id as usize);
            let others = self.active.keys().copied().chain(waiting);
            let with_node = others.clone().chain([id as usize]);
            if let Some(expected) = self.expected
                && self.expected_among(with_node) == self.expected_among(others)
            {
                return Some(format!(
                    "node {id} has no place in the topology of {expected} nodes. Compare its node_id with [topology]"
                ));
            }
        }
        // An older node sends no key and gets no tunnel.
        let key = node.node_key?;
        let Some(allowed) = self.allowed_ips(id) else {
            return Some(format!(
                "node ID {id} does not fit the controller's net_mask"
            ));
        };
        let active = self.active.values().map(|peer| &peer.node);
        let active = active.map(|node| (node.id, node.node_key));
        for (other, other_key) in active.chain(pending.iter().map(|(&id, &key)| (id, key))) {
            if other_key == Some(key) {
                return Some(format!("node {id} sent the node_key of node {other}"));
            }
            let other_ips = self.allowed_ips(other);
            if other_ips.is_some_and(|ips| allowed.iter().any(|ip| ips.contains(ip))) {
                return Some(format!(
                    "nodes {id} and {other} get the same address, check user_space_base_addr"
                ));
            }
        }
        None
    }

    /// The virtual and the user-space address of a node.
    fn allowed_ips(&self, id: i32) -> Option<[Ipv4Addr; 2]> {
        let [virtual_addr, user_space_addr] = self.bases.map(|base| {
            let ip = base.to_bits().checked_add(id as u32)?;
            ((ip ^ base.to_bits()) & self.net_mask.to_bits() == 0).then(|| Ipv4Addr::from(ip))
        });
        Some([virtual_addr?, user_space_addr?])
    }

    fn tunnel(&self, node: &Node) -> Option<TunnelPeer> {
        let node_key = node.node_key?.to_string();
        let [virtual_addr, user_space_addr] = self.allowed_ips(node.id)?;
        Some(TunnelPeer {
            node_key,
            virtual_addr,
            user_space_addr,
        })
    }

    /// How many of the expected nodes are among these. The topology doesn't name its nodes without
    /// a link, so others count only as far as it has room for them.
    fn expected_among(&self, nodes: impl Iterator<Item = usize>) -> usize {
        let room = self.expected.unwrap_or_default();
        let (linked, others): (Vec<_>, Vec<_>) = nodes.partition(|id| self.linked.contains(id));
        let others = others.len().min(room.saturating_sub(self.linked.len()));
        linked.len() + others
    }

    fn register(&mut self, node: Node) -> Result<Session> {
        let id = node.id as usize;
        let (sender, queue) = mpsc::channel(NODE_QUEUE_CAPACITY);
        let key = Key {
            id,
            queue: sender.downgrade(),
        };
        let mut peers = Vec::new();
        let mut evicted = Vec::new();
        let tunnel = self.tunnel(&node);
        // Only the later join dials, except with WireGuard. The other end learns its address in the same turn.
        for (&peer_id, peer) in &self.active {
            let neighbor = self.neighbors.contains(&(id.min(peer_id), id.max(peer_id)));
            if !neighbor && !self.all_peers {
                continue;
            }
            let private = shares_private_network(
                node.private_network_name.as_deref(),
                peer.node.private_network_name.as_deref(),
            );
            let address = |node: &Node| {
                if private {
                    node.private_network_addr.clone()
                } else {
                    node.public_network_addr.clone()
                }
            };
            let theirs = tunnel.clone().filter(|_| peer.node.node_key.is_some());
            let both_open = neighbor && self.wireguard;
            if !peer.send(encode(&announce(both_open, id, address(&node), theirs))?) {
                evicted.push(peer_id);
                continue;
            }
            let remote_addr = address(&peer.node);
            let tunnel = self.tunnel(&peer.node).filter(|_| tunnel.is_some());
            peers.push(announce(neighbor, peer_id, remote_addr, tunnel));
        }
        for peer in evicted {
            self.active.remove(&peer);
        }
        self.active.insert(
            id,
            Peer {
                node,
                ready: false,
                advertised: None,
                queue: sender,
            },
        );
        info!(
            node_id = id,
            connected = self.active.len(),
            "Registered node"
        );
        if let Some(link) = self.clients.as_ref().filter(|link| link.entry == id) {
            self.rejoin_until = Some(Instant::now() + REJOIN);
            let peer = &self.active[&id];
            let servers = link.relay.clone();
            let direct = entry_node(&peer.node, None).is_some_and(|node| node.endpoint.is_some());
            let reachable = direct || !servers.is_empty();
            if !servers.is_empty() {
                // If the queue is closed, so is it for the list of clients.
                peer.send(encode(&ControllerToDataplane::SetRelay { servers })?);
            }
            self.send_clients()?;
            if !reachable {
                warn!(
                    node_id = id,
                    "Tailscale clients cannot dial the entry node. Set its public_network_addr to an IP address"
                );
            }
        }
        let connected = self.expected_among(self.active.keys().copied());
        if let Some(expected) = self.expected
            && !self.linked.contains(&id)
            && connected < self.active.len()
            && self.extra_logged.len() < 1024
            && self.extra_logged.insert(id)
        {
            warn!(
                "Node {id} has no place in the topology of {expected} nodes, so the start does not wait for it. Compare its node_id with [topology]."
            );
        }
        if !self.registration_logged
            && let Some(expected) = self.expected
        {
            let first = self.first_registration.get_or_insert_with(Instant::now);
            if connected == expected {
                // examples/namespace/monitor-memory.sh waits for this line and parses the seconds.
                info!(
                    "All dataplane nodes have connected. It takes {:.2} seconds since the first node arrived.",
                    first.elapsed().as_secs_f64()
                );
                self.registration_logged = true;
            }
        }
        Ok(Session {
            key,
            queue,
            peers,
            topology_ready: self.topology_ready,
        })
    }

    fn current(&mut self, key: &Key) -> Option<&mut Peer> {
        let queue = key.queue.upgrade()?;
        self.active
            .get_mut(&key.id)
            .filter(|peer| queue.same_channel(&peer.queue))
    }

    fn leave(&mut self, key: &Key) {
        if self.current(key).is_some() {
            self.active.remove(&key.id);
        }
    }

    fn send(&mut self, id: usize, message: Message) {
        if let Some(peer) = self.active.get(&id) {
            if !peer.send(message) {
                self.active.remove(&id);
            }
        } else {
            warn!("no websocket for node {id}");
        }
    }

    fn broadcast(&mut self, message: Message) {
        self.active.retain(|_, peer| peer.send(message.clone()));
    }

    fn ready(&mut self, key: &Key) -> Result<()> {
        let Some(peer) = self.current(key) else {
            return Ok(());
        };
        if peer.ready {
            return Ok(());
        }
        peer.ready = true;
        // The deployment guides grep for one line per node, even across reconnects.
        // Bound the log history by the expected node count, independent of live readiness.
        if self.ready_logged.len() < self.expected.unwrap_or(1024) + self.extra_logged.len()
            && self.ready_logged.insert(key.id)
        {
            info!(
                "Dataplane node {} reports its local topology is ready.",
                key.id
            );
            // Without an expected count, the signal below never goes out.
            if self.expected.is_none() && self.ready_logged.len() == 1 {
                warn!(
                    "No topology is configured, so no node receives topology-ready and configured flows never start. Set [topology] type, edges or topology.n_nodes."
                );
            }
        }
        let initial = !self.topology_ready;
        let ready = self.active.iter().filter(|(_, peer)| peer.ready);
        if initial && Some(self.expected_among(ready.map(|(&id, _)| id))) != self.expected {
            return Ok(());
        }
        // Rates apply to existing links. Repeat them after the last dial, and
        // again in the reverse direction when a new session finishes dialing.
        for link in &self.rates {
            if (initial || link.dst_node_id == key.id)
                && let Some(peer) = self.active.get(&link.src_node_id)
                && !peer.send(encode(&link_rate(link))?)
            {
                self.active.remove(&link.src_node_id);
            }
        }
        if initial {
            self.topology_ready = true;
            // examples/routes/run.sh waits for this line before starting traffic.
            info!(
                "Broadcasting topology-ready signal to {} dataplane nodes.",
                self.active.len()
            );
            self.broadcast(encode(&ControllerToDataplane::TopologyReady)?);
        }
        Ok(())
    }
}

/// The entry as clients dial it. They need a numeric address, or the relay.
fn entry_node(node: &Node, port: Option<u16>) -> Option<EntryNode> {
    let public = node.public_network_addr.parse::<SocketAddr>();
    let endpoint = public.or_else(|_| node.private_network_addr.parse()).ok();
    let endpoint = endpoint.map(|address| (address.ip(), port.unwrap_or(address.port())).into());
    Some(EntryNode {
        key: node.node_key?,
        endpoint,
        online: true,
    })
}

fn announce(
    dial: bool,
    remote_node_id: usize,
    remote_addr: String,
    tunnel: Option<TunnelPeer>,
) -> ControllerToDataplane {
    if dial {
        ControllerToDataplane::AddNode {
            remote_node_id,
            remote_addr,
            tunnel,
        }
    } else {
        ControllerToDataplane::AddNodeAddress {
            remote_node_id,
            remote_addr,
            tunnel,
        }
    }
}

async fn save_address(pool: &PgPool, mut join: Join) -> (Join, Result<()>) {
    let node = &join.node;
    let save = sqlx::query(
        "INSERT INTO nodes (id, private_network_name, private_network_addr, public_network_addr)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (id) DO UPDATE SET
            private_network_name = EXCLUDED.private_network_name,
            private_network_addr = EXCLUDED.private_network_addr,
            public_network_addr = EXCLUDED.public_network_addr",
    )
    .bind(node.id)
    .bind(&node.private_network_name)
    .bind(&node.private_network_addr)
    .bind(&node.public_network_addr)
    .execute(pool);
    // A timed-out join must release its reservation even if the database stalls.
    let result = tokio::select! {
        result = save => result.map(|_| ()).map_err(Into::into),
        _ = join.reply.closed() => Err(anyhow::anyhow!("Registration cancelled")),
    };
    (join, result)
}

#[cfg(test)]
mod tests {
    use nextmini_messages::{Destination, RelayServer, TailnetClient};

    use super::*;
    use crate::tailnet::entry::{Network, channels};

    fn node(id: i32) -> Node {
        Node {
            id,
            private_network_name: None,
            private_network_addr: format!("192.0.2.{id}:1"),
            public_network_addr: format!("192.0.2.{id}:2"),
            node_key: None,
            allow_exit: false,
        }
    }

    fn keyed(id: i32, secret: u8) -> Node {
        let key = PublicKey::from(&StaticSecret::from([secret; 32]));
        Node {
            node_key: Some(NodeKey(key.to_bytes())),
            ..node(id)
        }
    }

    fn registry() -> Registry {
        let mut config = Config {
            max_server_port: 0,
            ..Config::default()
        };
        config.topology.edges = vec![(1, 2), (2, 3)];
        Registry::new(&config)
    }

    fn tunnel(node: &Node) -> TunnelPeer {
        TunnelPeer {
            node_key: node.node_key.unwrap().to_string(),
            virtual_addr: [10, 0, 0, node.id as u8].into(),
            user_space_addr: [192, 168, 0, node.id as u8].into(),
        }
    }

    fn address(node: Node, tunnel: Option<TunnelPeer>) -> ControllerToDataplane {
        ControllerToDataplane::AddNodeAddress {
            remote_node_id: node.id as usize,
            remote_addr: node.public_network_addr,
            tunnel,
        }
    }

    fn queued(session: &mut Session) -> ControllerToDataplane {
        rmp_serde::from_slice(&session.queue.try_recv().unwrap().into_data()).unwrap()
    }

    #[test]
    fn neighbors_learn_keys_and_addresses_once_both_are_connected_and_the_later_one_dials() {
        let mut nodes = registry();
        let mut first = nodes.register(keyed(1, 1)).unwrap();
        assert!(first.peers.is_empty() && first.queue.try_recv().is_err());
        let second = nodes.register(keyed(2, 2)).unwrap();
        assert!(
            matches!(&second.peers[..], [ControllerToDataplane::AddNode { remote_node_id: 1, tunnel: Some(peer), .. }]
            if *peer == tunnel(&keyed(1, 1)))
        );
        let known = |node: Node| address(node.clone(), Some(tunnel(&node)));
        assert_eq!(queued(&mut first), known(keyed(2, 2)));

        // Node 3 must not hear of its only neighbor while that is away.
        nodes.leave(&second.key);
        let mut third = nodes.register(keyed(3, 3)).unwrap();
        assert!(third.peers.is_empty());

        // A restart brings a new key at the same address. A reconnect repeats the key.
        let mut moved = keyed(2, 4);
        moved.public_network_addr = "198.51.100.2:2".into();
        for node in [keyed(2, 4), keyed(2, 4), moved] {
            let second = nodes.register(node.clone()).unwrap();
            assert_eq!(queued(&mut first), known(node.clone()));
            assert_eq!(queued(&mut third), known(node));
            nodes.leave(&second.key);
        }
    }

    #[test]
    fn wireguard_tells_every_node_of_all_others_and_both_ends_of_a_link_open_it() {
        let mut config = Config {
            protocol: Protocol::WireGuard,
            max_server_port: 0,
            ..Config::default()
        };
        config.topology.edges = vec![(1, 2), (2, 3)];
        config.topology.n_nodes = Some(3);
        let mut nodes = Registry::new(&config);
        let mut first = nodes.register(keyed(1, 1)).unwrap();
        let mut second = nodes.register(keyed(2, 2)).unwrap();
        let pending = HashMap::new();
        assert!(nodes.conflict(&node(3), &pending).unwrap().contains("key"));
        assert_eq!(nodes.conflict(&keyed(3, 3), &pending), None);
        // Nobody takes the place of node 3, also while it isn't there.
        let refusal = nodes.conflict(&keyed(4, 4), &pending).unwrap();
        assert!(refusal.contains("node 4 has no place in the topology of 3 nodes"));
        nodes.expected = Some(4);
        assert_eq!(nodes.conflict(&keyed(4, 4), &pending), None);
        let full = HashMap::from([(9, None)]);
        assert!(nodes.conflict(&keyed(4, 4), &full).is_some());
        assert_eq!(nodes.conflict(&keyed(3, 3), &full), None);
        nodes.expected = Some(3);

        let third = nodes.register(keyed(3, 3)).unwrap();
        let links = |messages: &[ControllerToDataplane]| {
            let link = |m: &ControllerToDataplane| match m {
                ControllerToDataplane::AddNode {
                    remote_node_id: id, ..
                } => (true, *id),
                ControllerToDataplane::AddNodeAddress {
                    remote_node_id: id, ..
                } => (false, *id),
                _ => panic!(),
            };
            messages.iter().map(link).collect::<Vec<_>>()
        };
        assert_eq!(links(&third.peers), [(false, 1), (true, 2)]);
        assert_eq!(links(&second.peers), [(true, 1)]);
        let heard = [queued(&mut first), queued(&mut first)];
        assert_eq!(links(&heard), [(true, 2), (false, 3)]);
        assert_eq!(links(&[queued(&mut second)]), [(true, 3)]);
        assert_eq!(nodes.conflict(&keyed(4, 4), &pending), Some(refusal));
        nodes.leave(&first.key);
        assert_eq!(nodes.conflict(&keyed(1, 1), &pending), None);
    }

    #[test]
    fn the_entry_gets_every_client_list_and_reports_its_address_until_it_leaves() {
        let mut config = Config {
            protocol: Protocol::WireGuard,
            ..Config::default()
        };
        config.topology.edges = vec![(1, 2)];
        config.topology.n_nodes = Some(3);
        let (clients, tailnet) = channels(
            Network {
                entry: 1,
                user: None,
                resolver: None,
                private: vec![],
                base_addr: config.base_addr,
                net_mask: config.net_mask,
                port: None,
                others: vec![2],
            },
            vec![],
        );
        let mut nodes = Registry::new(&config);
        nodes.clients = Some(clients);
        let client = |number| TailnetClient {
            number,
            node_key: String::new(),
            disco_key: None,
            endpoint: None,
        };
        // The second list comes with rules.
        let rules = |number| (number == 6).then(Vec::new);
        let sent = |number| ControllerToDataplane::SetClients {
            clients: vec![client(number)],
            access: rules(number),
        };
        let list = |number| ClientList {
            clients: vec![client(number)],
            access: rules(number),
        };
        let refusal = nodes.conflict(&keyed(32_768, 9), &HashMap::new()).unwrap();
        assert!(refusal.contains("below 32768"), "{refusal}");
        assert_eq!(nodes.conflict(&keyed(32_767, 9), &HashMap::new()), None);

        // Clients can change while the entry is away. It gets the latest list when it joins.
        tailnet.clients.send_replace(list(5));
        nodes.send_clients().unwrap();
        let mut other = nodes.register(keyed(2, 2)).unwrap();
        nodes.publish_entry();
        assert!(tailnet.node.borrow().is_none());
        let mut entry = nodes.register(keyed(1, 1)).unwrap();
        assert_eq!(queued(&mut entry), sent(5));
        // Before that list arrives, the entry refuses the clients' handshakes.
        nodes.publish_entry();
        assert!(tailnet.node.borrow().is_none());
        nodes.ready(&entry.key).unwrap();
        nodes.publish_entry();
        let seen = tailnet.node.borrow().clone().unwrap();
        assert_eq!(seen.key, keyed(1, 1).node_key.unwrap());
        assert_eq!(
            (seen.endpoint, seen.online),
            ("192.0.2.1:2".parse().ok(), true)
        );
        tailnet.clients.send_replace(list(6));
        nodes.send_clients().unwrap();
        assert_eq!(queued(&mut entry), sent(6));
        assert!(matches!(
            queued(&mut other),
            ControllerToDataplane::AddNode { .. }
        ));
        assert!(other.queue.try_recv().is_err());
        nodes.leave(&entry.key);
        nodes.publish_entry();
        let away = tailnet.node.borrow().clone().unwrap();
        assert!(away.key == seen.key && !away.online);

        // Without a public address, clients dial the private one. They use `entry_port` if set.
        let mut private = keyed(1, 3);
        private.public_network_addr = "".into();
        let session = nodes.register(private).unwrap();
        nodes.ready(&session.key).unwrap();
        nodes.publish_entry();
        let endpoint = tailnet.node.borrow().clone().unwrap().endpoint;
        assert_eq!(endpoint, "192.0.2.1:1".parse().ok());
        nodes.clients.as_mut().unwrap().port = Some(9);
        nodes.publish_entry();
        let endpoint = tailnet.node.borrow().clone().unwrap().endpoint;
        assert_eq!(endpoint, "192.0.2.1:9".parse().ok());
        nodes.leave(&session.key);

        // Nobody can dial this one. With a relay, it is of use all the same.
        let relay = vec![RelayServer {
            name: "relay.example".into(),
            address: "192.0.2.9".into(),
            port: 443,
            pin: Some([7; 32]),
        }];
        for (relay, key) in [(vec![], 4), (relay, 5)] {
            nodes.clients.as_mut().unwrap().relay = relay.clone();
            let mut hidden = keyed(1, key);
            hidden.public_network_addr = ":1".into();
            hidden.private_network_addr = ":1".into();
            let mut entry = nodes.register(hidden).unwrap();
            nodes.ready(&entry.key).unwrap();
            nodes.publish_entry();
            let seen = tailnet.node.borrow().clone().unwrap();
            assert_eq!(seen.online, !relay.is_empty());
            if !relay.is_empty() {
                assert!(seen.endpoint.is_none());
                let message = ControllerToDataplane::SetRelay { servers: relay };
                assert_eq!(queued(&mut entry), message);
            }
            assert_eq!(queued(&mut entry), sent(6));
            nodes.leave(&entry.key);
        }
    }

    #[test]
    fn only_the_entry_gets_exits_and_a_missing_opt_in_is_logged_once() {
        let (reader, writer) = std::io::pipe().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.try_clone().unwrap())
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        let config: Config = toml::from_str(
            r#"
            [topology]
            edges = [[1, 2]]
            [tailnet]
            entry = 1
            entry_user = 'alice'
            listen = '127.0.0.1:0'
            server_url = 'http://127.0.0.1'
            key_file = 'tailnet.key'
            resolver = '9.9.9.9'
            [[tailnet.exits]]
            node = 2
            to = ['internet']
        "#,
        )
        .unwrap();
        let mut registry = Registry::new(&config);
        let (clients, _entry) = channels(config.entry().unwrap(), vec![]);
        registry.clients = Some(clients);
        registry.exits = Some(BTreeMap::from([("internet".parse().unwrap(), vec![2])]));
        let mut entry = registry.register(keyed(1, 1)).unwrap();
        registry.sync_exits().unwrap();
        // Only the client list may be replaced before the exit has had a chance to rejoin.
        assert!(matches!(
            queued(&mut entry),
            ControllerToDataplane::SetClients { .. }
        ));
        for _ in 0..2 {
            let mut exit = registry.register(keyed(2, 2)).unwrap();
            registry.sync_exits().unwrap();
            assert!(exit.queue.try_recv().is_err());
            registry.leave(&exit.key);
        }
        assert_eq!(
            snapshot(&mut entry).unwrap().choices,
            [(Destination::INTERNET, None)]
        );
        drop(guard);
        let log = std::io::read_to_string(reader).unwrap();
        assert_eq!(
            log.matches("Set allow_exit = true on node 2").count(),
            1,
            "{log}"
        );
    }

    fn exit(id: i32) -> Node {
        Node {
            allow_exit: true,
            ..node(id)
        }
    }

    fn with_exits() -> Registry {
        let mut nodes = registry();
        nodes.clients = Some(
            channels(
                Network {
                    entry: 1,
                    user: Some("alice".into()),
                    resolver: Some([8, 8, 8, 8].into()),
                    base_addr: nodes.bases[0],
                    net_mask: nodes.net_mask,
                    port: None,
                    others: vec![2, 3],
                    private: vec![],
                },
                vec![],
            )
            .0,
        );
        nodes.exits = Some(BTreeMap::from([
            ("internet".parse().unwrap(), vec![3, 2]),
            ("10.20.0.0/16".parse().unwrap(), vec![3]),
            ("203.0.113.4".parse().unwrap(), vec![2]),
            ("203.0.113.0/24".parse().unwrap(), vec![3]),
        ]));
        nodes
    }

    fn snapshot(node: &mut Session) -> Option<ExitRoutes> {
        while let Ok(msg) = node.queue.try_recv() {
            if let ControllerToDataplane::SetExits { exits } =
                rmp_serde::from_slice(&msg.into_data()).unwrap()
            {
                return Some(exits);
            }
        }
        None
    }

    #[test]
    fn only_all_at_the_entry_authorizes_website_streams_at_the_exit() {
        for (id, mode, authorized) in [(2, "all", false), (1, "proxy", false), (1, "all", true)] {
            let config: Config = toml::from_str(&format!(
                r#"
                protocol = "quic"
                [[nodes]]
                node_id = {id}
                split_tcp = "{mode}"
                [tailnet]
                entry = 1
                entry_port = 1
                entry_user = "alice"
                listen = "127.0.0.1:0"
                server_url = "http://127.0.0.1"
                key_file = "tailnet.key"
                resolver = "9.9.9.9"
                [[tailnet.exits]]
                node = 2
                to = ["internet"]
            "#
            ))
            .unwrap();
            let mut nodes = Registry::new(&config);
            nodes.clients = Some(channels(config.entry().unwrap(), vec![]).0);
            nodes.exits = Some(BTreeMap::from([("internet".parse().unwrap(), vec![2])]));
            let mut entry = nodes.register(node(1)).unwrap();
            let mut remote = nodes.register(exit(2)).unwrap();
            nodes.sync_exits().unwrap();
            assert!(!snapshot(&mut entry).unwrap().split_tcp);
            assert_eq!(snapshot(&mut remote).unwrap().split_tcp, authorized);
            nodes.leave(&entry.key);
            nodes.sync_exits().unwrap();
            if authorized {
                assert!(!snapshot(&mut remote).unwrap().split_tcp);
            }
        }
    }

    #[test]
    fn a_lost_name_has_only_its_own_substitutes() {
        let mut nodes = with_exits();
        let table = nodes.exits.as_mut().unwrap();
        table.insert("example.org".parse().unwrap(), vec![3, 2]);
        table.insert("img.example.org".parse().unwrap(), vec![3]);
        let mut entry = nodes.register(node(1)).unwrap();
        let mut secondary = nodes.register(exit(2)).unwrap();
        let primary = nodes.register(exit(3)).unwrap();
        nodes.sync_exits().unwrap();
        let dns = |node: &mut Session| serde_json::json!(snapshot(node).unwrap())["dns"].clone();
        assert_eq!(dns(&mut secondary), serde_json::Value::Null);
        assert_eq!(
            dns(&mut entry),
            serde_json::json!({
                "resolver": [8,8,8,8],
                "names": [["img.example.org", 3], ["example.org", 3]]
            })
        );
        nodes.leave(&primary.key);
        nodes.sync_exits().unwrap();
        assert_eq!(
            dns(&mut entry)["names"],
            serde_json::json!([["img.example.org", null], ["example.org", 2]])
        );
    }

    #[test]
    fn a_late_exit_keeps_priority_and_only_its_own_private_ranges() {
        let mut nodes = with_exits();
        let mut entry = nodes.register(node(1)).unwrap();
        let mut secondary = nodes.register(exit(2)).unwrap();
        nodes.sync_exits().unwrap();
        assert!(
            snapshot(&mut entry).is_none(),
            "keep the previous list while node 3 reconnects"
        );
        assert!(snapshot(&mut secondary).unwrap().private.is_empty());
        let mut primary = nodes.register(exit(3)).unwrap();
        nodes.sync_exits().unwrap();
        let first = snapshot(&mut entry).unwrap();
        assert_eq!(first.connected, [2, 3]);
        assert_eq!(
            first.choices,
            [
                ("203.0.113.4".parse().unwrap(), Some(2)),
                ("203.0.113.0/24".parse().unwrap(), Some(3)),
                ("10.20.0.0/16".parse().unwrap(), Some(3)),
                (Destination::INTERNET, Some(3)),
            ]
        );
        assert_eq!(
            snapshot(&mut primary).unwrap(),
            ExitRoutes {
                private: vec!["10.20.0.0/16".parse().unwrap()],
                ..Default::default()
            }
        );
        nodes.sync_exits().unwrap();
        assert!(snapshot(&mut entry).is_none());
        nodes.leave(&primary.key);
        nodes.sync_exits().unwrap();
        let next = snapshot(&mut entry).unwrap();
        assert_eq!(next.connected, [2]);
        assert_eq!(next.choices[1].1, None);
        assert_eq!(next.choices[3].1, Some(2));
        let mut back = nodes.register(exit(3)).unwrap();
        nodes.leave(&primary.key); // old session cannot evict its replacement
        nodes.sync_exits().unwrap();
        assert_eq!(snapshot(&mut entry).unwrap(), first);
        assert_eq!(snapshot(&mut back).unwrap().private.len(), 1);
        nodes.exits.as_mut().unwrap().clear();
        nodes.sync_exits().unwrap();
        assert_eq!(snapshot(&mut back).unwrap(), ExitRoutes::default());
        let empty = snapshot(&mut entry).unwrap();
        assert!(empty.choices.is_empty());
        assert_eq!(
            empty.connected,
            [2, 3],
            "old connections still have their exits"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_returning_entry_waits_only_for_missing_exits_in_the_table() {
        let mut nodes = with_exits();
        let mut entry = nodes.register(node(1)).unwrap();
        let primary = nodes.register(exit(3)).unwrap();
        let secondary = nodes.register(exit(2)).unwrap();
        nodes.sync_exits().unwrap();
        assert_eq!(snapshot(&mut entry).unwrap().connected, [2, 3]);

        // The control network goes away. The same registry sees the entry return first.
        tokio::time::advance(Duration::from_secs(31)).await;
        for session in [entry, primary, secondary] {
            nodes.leave(&session.key);
        }
        let mut entry = nodes.register(node(1)).unwrap();
        let secondary = nodes.register(exit(2)).unwrap();
        nodes.sync_exits().unwrap();
        assert!(snapshot(&mut entry).is_none());

        // Removing node 3 ends the wait. A later loss counts immediately.
        nodes.exits = Some(BTreeMap::from([("internet".parse().unwrap(), vec![2])]));
        nodes.sync_exits().unwrap();
        assert_eq!(snapshot(&mut entry).unwrap().connected, [2]);
        nodes.leave(&secondary.key);
        nodes.sync_exits().unwrap();
        assert_eq!(
            snapshot(&mut entry).unwrap().choices,
            [(Destination::INTERNET, None)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_substitute_takes_over_when_its_primary_never_starts() {
        let mut nodes = with_exits();
        let table = nodes.exits.take().unwrap();
        let start = Instant::now();
        let mut entry = nodes.register(node(1)).unwrap();
        let _secondary = nodes.register(exit(2)).unwrap();
        let pool = Arc::new(
            sqlx::postgres::PgPoolOptions::new()
                .connect_lazy("postgres://localhost/unused")
                .unwrap(),
        );
        let (tx, rx) = mpsc::channel(1);
        let task = tokio::spawn(nodes.run(pool, rx));
        // A late initial table does not restart the entry's ten seconds.
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(tx.send(Command::Exits(table)).await.is_ok());
        loop {
            if let ControllerToDataplane::SetExits { exits } =
                rmp_serde::from_slice(&entry.queue.recv().await.unwrap().into_data()).unwrap()
            {
                assert_eq!(
                    exits.choices.last(),
                    Some(&(Destination::INTERNET, Some(2)))
                );
                assert_eq!(start.elapsed(), REJOIN);
                break;
            }
        }
        task.abort();
    }

    #[test]
    fn an_older_node_gets_and_causes_no_tunnel_fields() {
        let mut nodes = registry();
        let mut first = nodes.register(keyed(1, 1)).unwrap();
        let mut old = nodes.register(node(2)).unwrap();
        let third = nodes.register(keyed(3, 3)).unwrap();
        assert_eq!(queued(&mut first), address(node(2), None));
        assert_eq!(queued(&mut old), address(node(3), None));
        for session in [old, third] {
            assert!(matches!(
                session.peers[..],
                [ControllerToDataplane::AddNode { tunnel: None, .. }]
            ));
        }
    }

    #[test]
    fn a_key_or_address_of_another_connected_node_is_refused_until_that_node_leaves() {
        let mut nodes = registry();
        let refusal = |nodes: &Registry, node| nodes.conflict(&node, &HashMap::new());
        let first = nodes.register(keyed(1, 1)).unwrap();
        assert!(refusal(&nodes, keyed(2, 1)).unwrap().contains("node_key"));
        assert_eq!(refusal(&nodes, keyed(2, 2)), None);
        nodes.leave(&first.key);
        assert_eq!(refusal(&nodes, keyed(2, 1)), None);

        // The virtual address of node 129 is the user-space address of node 1.
        nodes.bases = [[10, 0, 0, 0].into(), [10, 0, 0, 128].into()];
        nodes.register(keyed(1, 1)).unwrap();
        for (id, reason) in [(129, "same address"), (65_536, "net_mask")] {
            assert!(refusal(&nodes, keyed(id, 2)).unwrap().contains(reason));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn two_nodes_log_registration_and_readiness_once_even_across_rejoins() {
        let (reader, writer) = std::io::pipe().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.try_clone().unwrap())
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        let mut config = Config::default();
        config.topology.n_nodes = Some(2);
        let mut registry = Registry::new(&config);
        let first = registry.register(node(1)).unwrap();
        tokio::time::advance(std::time::Duration::from_millis(1250)).await;
        let second = registry.register(node(2)).unwrap();
        registry.ready(&first.key).unwrap();
        registry.ready(&first.key).unwrap();
        registry.leave(&first.key);
        let first = registry.register(node(1)).unwrap();
        registry.ready(&first.key).unwrap();
        // A replacement between registration and readiness must not restart the timer.
        registry.leave(&second.key);
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        let second = registry.register(node(2)).unwrap();
        registry.ready(&second.key).unwrap();
        assert!(registry.topology_ready);
        registry.leave(&first.key);
        let first = registry.register(node(1)).unwrap();
        registry.ready(&first.key).unwrap();
        drop(guard);

        let log = std::io::read_to_string(reader).unwrap();
        let connected = "All dataplane nodes have connected.";
        let ready = "Broadcasting topology-ready signal to 2 dataplane nodes.";
        assert_eq!(log.matches(connected).count(), 1, "{log}");
        assert!(
            log.contains("It takes 1.25 seconds since the first node arrived."),
            "{log}"
        );
        assert_eq!(log.matches(ready).count(), 1, "{log}");
        for id in [1, 2] {
            let local = format!("Dataplane node {id} reports its local topology is ready.");
            assert_eq!(log.matches(&local).count(), 1, "{log}");
            assert!(log.find(connected) < log.find(&local));
            assert!(log.find(&local) < log.find(ready));
        }
    }

    #[test]
    fn a_missing_topology_is_named_once_when_the_first_node_reports_ready() {
        let (reader, writer) = std::io::pipe().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.try_clone().unwrap())
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        let mut registry = Registry::new(&Config::default());
        for id in [1, 2] {
            let session = registry.register(node(id)).unwrap();
            registry.ready(&session.key).unwrap();
        }
        assert!(!registry.topology_ready);
        drop(guard);

        let log = std::io::read_to_string(reader).unwrap();
        assert_eq!(log.matches("No topology is configured").count(), 1, "{log}");
        assert!(log.contains("topology.n_nodes"), "{log}");
    }

    #[test]
    fn a_node_beyond_the_topology_is_named_once_and_does_not_count_towards_the_start() {
        // The second topology has room for one node without a link.
        for (size, early, extra) in [(2, vec![1, 9], 9), (3, vec![1, 7, 9], 9)] {
            let (reader, writer) = std::io::pipe().unwrap();
            let subscriber = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || writer.try_clone().unwrap())
                .finish();
            let guard = tracing::subscriber::set_default(subscriber);
            let mut config = Config::default();
            config.topology.edges = vec![(1, 2)];
            config.topology.n_nodes = Some(size);
            let mut registry = Registry::new(&config);
            let mut join = |id| {
                let session = registry.register(node(id)).unwrap();
                registry.ready(&session.key).unwrap();
                (session, registry.topology_ready)
            };
            let mut sessions: Vec<_> = early.into_iter().map(&mut join).collect();
            assert!(sessions.iter().all(|(_, ready)| !ready), "{size}");
            // A connection that comes back is the same node.
            sessions.push(join(extra));
            tracing::info!("Node 2 follows");
            assert!(join(2).1, "{size}");
            drop(guard);

            let log = std::io::read_to_string(reader).unwrap();
            let warning = format!("Node {extra} has no place in the topology of {size} nodes");
            assert_eq!(log.matches("has no place").count(), 1, "{log}");
            assert!(log.contains(&warning), "{log}");
            assert!(log.contains("node 2 reports its local topology"), "{log}");
            let connected = log.find("All dataplane nodes have connected").unwrap();
            assert!(log.find("Node 2 follows").unwrap() < connected, "{log}");
        }
    }

    #[tokio::test]
    async fn a_full_queue_disconnects_only_its_node_and_a_late_leave_cannot_remove_its_replacement()
    {
        let mut nodes = Registry::new(&Config::default());
        let mut slow = nodes.register(node(1)).unwrap();
        let mut fast = nodes.register(node(2)).unwrap();
        let msg = Message::binary(vec![1]);
        // Drain the peer announcement, then stall only node 1.
        let _ = slow.queue.try_recv();
        for _ in 0..=NODE_QUEUE_CAPACITY {
            nodes.broadcast(msg.clone());
            assert_eq!(fast.queue.recv().await.unwrap(), msg);
        }
        assert!(slow.queue.is_closed());
        assert!(!fast.queue.is_closed());
        assert!(!nodes.active.contains_key(&1));
        let mut new = nodes.register(node(1)).unwrap();
        nodes.leave(&slow.key);
        nodes.send(1, msg.clone());
        assert_eq!(new.queue.recv().await.unwrap(), msg);
        assert_eq!(nodes.active.len(), 2);
    }

    #[test]
    fn only_current_sessions_count_towards_readiness() {
        let mut config = Config::default();
        config.topology.n_nodes = Some(2);
        config.max_server_port = 0;
        let mut registry = Registry::new(&config);
        let old = registry.register(node(1)).unwrap();
        registry.ready(&old.key).unwrap();
        registry.leave(&old.key);
        let mut second = registry.register(node(2)).unwrap();
        registry.ready(&second.key).unwrap();
        let mut first = registry.register(node(1)).unwrap();
        registry.ready(&old.key).unwrap();
        assert!(!registry.topology_ready);
        registry.ready(&first.key).unwrap();
        assert!(registry.topology_ready);
        let ready = encode(&ControllerToDataplane::TopologyReady).unwrap();
        assert_eq!(first.queue.try_recv().unwrap(), ready);
        assert_eq!(second.queue.try_recv().unwrap(), ready);
        registry.ready(&first.key).unwrap();
        assert!(first.queue.try_recv().is_err());
        assert!(second.queue.try_recv().is_err());
    }
}
