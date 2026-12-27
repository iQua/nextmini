//! The registry orders joins and peer announcements. Only the connection task owns its socket.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use anyhow::Result;
use futures_util::stream::{FuturesUnordered, StreamExt};
use nextmini_messages::ControllerToDataplane;
use sqlx::PgPool;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

use crate::addr::shares_private_network;
use crate::config::Config;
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
    pub dispatch: bool,
}

struct Join {
    node: Node,
    reply: oneshot::Sender<Result<Option<Session>>>,
}

enum Command {
    Join(Join),
    Leave(Key),
    Ready(Key),
    Configured,
    Send(usize, Message),
    Broadcast(Message),
    Ids(oneshot::Sender<Vec<usize>>),
}

pub fn encode(message: &ControllerToDataplane) -> Result<Message> {
    Ok(Message::binary(rmp_serde::to_vec(message)?))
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

    pub async fn configured(&self) -> Result<()> {
        self.0.send(Command::Configured).await?;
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
    seen: HashSet<usize>,
    ready: HashSet<usize>,
    config_dispatched: bool,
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
            seen: HashSet::new(),
            ready: HashSet::new(),
            config_dispatched: false,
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
                        if self.current(&key) && self.ready.insert(key.id) {
                            self.maybe_ready();
                        }
                    }
                    Some(Command::Configured) => {
                        self.config_dispatched = true;
                        self.maybe_ready();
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
                queue: sender,
            },
        );
        let dispatch = self.seen.insert(id) && Some(self.seen.len()) == self.expected;
        info!(
            node_id = id,
            connected = self.active.len(),
            "Registered node"
        );
        Ok(Session {
            key,
            queue,
            peers,
            dispatch,
        })
    }

    fn current(&self, key: &Key) -> bool {
        self.active.get(&key.id).is_some_and(|peer| {
            key.queue
                .upgrade()
                .is_some_and(|queue| queue.same_channel(&peer.queue))
        })
    }

    fn leave(&mut self, key: &Key) {
        if self.current(key) {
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

    fn maybe_ready(&mut self) {
        if !self.topology_ready && self.config_dispatched && Some(self.ready.len()) == self.expected
        {
            self.topology_ready = true;
            if let Ok(frame) = encode(&ControllerToDataplane::TopologyReady) {
                self.broadcast(frame);
            }
        }
    }
}

async fn save_address(pool: &PgPool, join: Join) -> (Join, Result<()>) {
    let node = &join.node;
    let result = sqlx::query(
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
    .execute(pool)
    .await;
    (join, result.map(|_| ()).map_err(Into::into))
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
}
