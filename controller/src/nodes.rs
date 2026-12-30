//! The registry orders joins and peer announcements. Only the connection task owns its socket.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use anyhow::Result;
use futures_util::stream::{FuturesUnordered, StreamExt};
use nextmini_messages::{ControllerToDataplane, TokenBucketSpec};
use sqlx::PgPool;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

use crate::addr::shares_private_network;
use crate::config::{Config, LinkRate};
use crate::models::Node;

const NODE_QUEUE_CAPACITY: usize = 1024;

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

struct Join {
    node: Node,
    reply: oneshot::Sender<Result<Option<Session>>>,
}

enum Command {
    Join(Join),
    Leave(Key),
    Ready(Key),
    Send(usize, Message),
    Broadcast(Message),
    Ids(oneshot::Sender<Vec<usize>>),
}

pub fn encode(message: &ControllerToDataplane) -> Result<Message> {
    Ok(Message::binary(rmp_serde::to_vec(message)?))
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
    pub fn start(pool: Arc<PgPool>, config: &Config) -> Self {
        let (tx, rx) = mpsc::channel(256);
        let registry = Registry::new(config);
        tokio::spawn(registry.run(pool, rx));
        Self(tx)
    }

    pub async fn join(&self, node: Node) -> Result<Option<Session>> {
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

    pub async fn ids(&self) -> Result<Vec<usize>> {
        let (reply, ids) = oneshot::channel();
        self.0.send(Command::Ids(reply)).await?;
        Ok(ids.await?)
    }
}

struct Peer {
    node: Node,
    ready: bool,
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
    all_peers: bool,
    expected: Option<usize>,
    first_registration: Option<Instant>,
    registration_logged: bool,
    ready_logged: HashSet<usize>,
    rates: Vec<LinkRate>,
    topology_ready: bool,
}

impl Registry {
    fn new(config: &Config) -> Self {
        let neighbors = config
            .topology
            .edges
            .iter()
            .map(|&(a, b)| (a.min(b) as usize, a.max(b) as usize))
            .collect();
        Self {
            active: BTreeMap::new(),
            neighbors,
            all_peers: config.max_server_port != 0,
            expected: config.topology.n_nodes,
            first_registration: None,
            registration_logged: false,
            ready_logged: HashSet::new(),
            rates: config.link_rates.clone(),
            topology_ready: false,
        }
    }

    async fn run(mut self, pool: Arc<PgPool>, mut commands: mpsc::Receiver<Command>) {
        // Reserve each ID before writing its address. A slow database write must not
        // delay unrelated deliveries, leaves or duplicate-ID refusals.
        let mut pending = HashSet::new();
        let mut saves = FuturesUnordered::new();
        loop {
            tokio::select! {
                Some((Join { node, reply }, result)) = saves.next() => {
                    pending.remove(&node.id);
                    if reply.is_closed() {
                        continue;
                    }
                    let result: Result<()> = result;
                    let joined = result.and_then(|()| self.register(node).map(Some));
                    if let Err(Ok(Some(session))) = reply.send(joined) {
                        self.leave(&session.key);
                    }
                }
                command = commands.recv() => match command {
                    None => return,
                    Some(Command::Join(join)) => {
                        let id = join.node.id;
                        if self.active.contains_key(&(id as usize)) || pending.contains(&id) {
                            let _ = join.reply.send(Ok(None));
                        } else if pending.len() >= self.expected.unwrap_or_default().max(1024) {
                            let _ = join.reply.send(Err(anyhow::anyhow!("Too many pending registrations")));
                        } else {
                            pending.insert(id);
                            saves.push(save_address(&pool, join));
                        }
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
        }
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
        // Only the later join dials. The other end learns its address in the same turn.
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
            if !peer.send(encode(&ControllerToDataplane::AddNodeAddress {
                remote_node_id: id,
                remote_addr: address(&node),
            })?) {
                evicted.push(peer_id);
                continue;
            }
            let remote_addr = address(&peer.node);
            peers.push(if neighbor {
                ControllerToDataplane::AddNode {
                    remote_node_id: peer_id,
                    remote_addr,
                }
            } else {
                ControllerToDataplane::AddNodeAddress {
                    remote_node_id: peer_id,
                    remote_addr,
                }
            });
        }
        for peer in evicted {
            self.active.remove(&peer);
        }
        self.active.insert(
            id,
            Peer {
                node,
                ready: false,
                queue: sender,
            },
        );
        info!(
            node_id = id,
            connected = self.active.len(),
            "Registered node"
        );
        if !self.registration_logged
            && let Some(expected) = self.expected
        {
            let first = self.first_registration.get_or_insert_with(Instant::now);
            if self.active.len() == expected {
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
        if self.ready_logged.len() < self.expected.unwrap_or(1024)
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
        if initial && Some(self.active.values().filter(|peer| peer.ready).count()) != self.expected
        {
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
    use super::*;

    fn node(id: i32) -> Node {
        Node {
            id,
            private_network_name: None,
            private_network_addr: format!("192.0.2.{id}:1"),
            public_network_addr: format!("192.0.2.{id}:2"),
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
