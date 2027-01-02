//! What the node registry and the tailnet task tell each other about the entry node, through
//! which Tailscale clients reach Nextmini's nodes. Each side sends only its latest state.

use std::net::{Ipv4Addr, SocketAddr};

use nextmini_messages::{Access, Destination, RelayServer, TailnetClient, first_client};
use tokio::sync::watch;

use super::keys::NodeKey;

#[derive(Clone)]
pub struct Network {
    pub entry: usize,
    /// The one user who may enter. None if the grants of the policy decide.
    pub user: Option<String>,
    /// Present exactly when the network has exits.
    pub resolver: Option<Ipv4Addr>,
    /// Only these configured ranges may appear in private grants.
    pub private: Vec<Destination>,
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

    /// The numbers of the nodes in an address or a prefix. All of it must lie in the lower half.
    pub(super) fn numbers(&self, selector: &str) -> Option<(usize, usize)> {
        let (ip, length) = selector.split_once('/').unwrap_or((selector, "32"));
        let host_bits = 32_u32.checked_sub(length.parse().ok()?)?;
        let size = 1_usize << host_bits;
        let ip = ip.parse::<Ipv4Addr>().ok()?.to_bits();
        let first = ip.checked_sub(self.base_addr.to_bits())? as usize;
        let last = first + size - 1;
        let valid =
            (ip as usize).is_multiple_of(size) && (1..first_client(self.net_mask)).contains(&last);
        // The address of the subnet itself belongs to no node.
        valid.then_some((first.max(1), last))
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
    /// None if nobody can dial it. Clients then need the relay.
    pub endpoint: Option<SocketAddr>,
    pub online: bool,
}

/// The clients that may enter, and what the grants allow them.
#[derive(Clone, Default, PartialEq)]
pub struct ClientList {
    pub clients: Vec<TailnetClient>,
    pub access: Option<Vec<Access>>,
}

/// The end of the node registry.
pub struct Clients {
    pub entry: usize,
    pub resolver: Option<Ipv4Addr>,
    pub port: Option<u16>,
    pub relay: Vec<RelayServer>,
    pub node: watch::Sender<Option<EntryNode>>,
    pub list: watch::Receiver<ClientList>,
}

/// The end of the tailnet task.
pub struct Entry {
    pub network: Network,
    pub node: watch::Receiver<Option<EntryNode>>,
    pub clients: watch::Sender<ClientList>,
}

pub fn channels(network: Network, relay: Vec<RelayServer>) -> (Clients, Entry) {
    let (node, node_updates) = watch::channel(None);
    let (clients, list) = watch::channel(ClientList::default());
    (
        Clients {
            entry: network.entry,
            resolver: network.resolver,
            port: network.port,
            relay,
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
