//! What the node registry and the tailnet task tell each other about the entry node, through
//! which Tailscale clients reach Nextmini's nodes. Each side sends only its latest state.

use std::net::{Ipv4Addr, SocketAddr};

use nextmini_messages::{TailnetClient, first_client};
use tokio::sync::watch;

use super::keys::NodeKey;

#[derive(Clone)]
pub struct Network {
    pub entry: usize,
    pub user: String,
    pub port: Option<u16>,
    pub base_addr: Ipv4Addr,
    pub net_mask: Ipv4Addr,
    /// The nodes behind the entry.
    pub others: Vec<usize>,
}

impl Network {
    pub(super) fn address(&self, number: usize) -> Ipv4Addr {
        Ipv4Addr::from_bits(self.base_addr.to_bits() + number as u32)
    }

    /// The lower half of the subnet, with all nodes.
    pub(super) fn nodes(&self) -> String {
        format!(
            "{}/{}",
            self.base_addr,
            self.net_mask.to_bits().count_ones() + 1
        )
    }

    /// How many machines can have a number at once. The first and the last address stay free.
    pub(super) fn capacity(&self) -> i64 {
        first_client(self.net_mask) as i64 - 2
    }

    /// Row IDs only grow, so a number comes back after all others have been used.
    pub(super) fn number(&self, id: i64) -> usize {
        first_client(self.net_mask) + ((id - 1) % self.capacity()) as usize + 1
    }
}

#[derive(Clone, PartialEq)]
pub struct EntryNode {
    pub key: NodeKey,
    pub endpoint: SocketAddr,
    pub online: bool,
}

/// The end of the node registry.
pub struct Clients {
    pub entry: usize,
    pub port: Option<u16>,
    pub node: watch::Sender<Option<EntryNode>>,
    pub list: watch::Receiver<Vec<TailnetClient>>,
}

/// The end of the tailnet task.
pub struct Entry {
    pub network: Network,
    pub node: watch::Receiver<Option<EntryNode>>,
    pub clients: watch::Sender<Vec<TailnetClient>>,
}

pub fn channels(network: Network) -> (Clients, Entry) {
    let (node, node_updates) = watch::channel(None);
    let (clients, list) = watch::channel(Vec::new());
    (
        Clients {
            entry: network.entry,
            port: network.port,
            node,
            list,
        },
        Entry {
            network,
            node: node_updates,
            clients,
        },
    )
}
