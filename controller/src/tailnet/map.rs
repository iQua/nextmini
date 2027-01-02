//! The registry keeps a bounded history of changed IDs. Hyper can fetch one
//! answer ahead, so a stalled reader may receive an older map before the latest.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::time::Duration;

use nextmini_messages::{Access, TailnetClient};
use time::format_description::well_known::Rfc3339;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep, sleep_until};

use super::address::user_id;
use super::entry::{ClientList, Entry, Network};
use super::keys::{DiscoKey, MachineKey, NodeKey};
use super::messages::{
    DerpMap, DnsConfig, DnsRecord, FilterRule, MapDebug, MapResponse, Node, Resolver, UserProfile,
};
use super::policy::Policy;
use super::state::Tailnet;
use super::store::Device;

const DOMAIN: &str = "tailnet.internal";
pub(super) const HISTORY: usize = 256;
const BATCH: Duration = Duration::from_millis(25);
const EPHEMERAL: Duration = Duration::from_mins(30);
/// The entry node has no row. Its ID as a peer lies above those of all rows.
const ENTRY: i64 = 1 << 40;

fn node_name(number: usize) -> String {
    format!("nextmini-{number}.{DOMAIN}")
}

#[derive(Clone)]
pub(super) struct StreamKey(i64, mpsc::WeakSender<()>);

pub(super) struct Subscription {
    pub key: StreamKey,
    pub wake: mpsc::Receiver<()>,
    _alive: oneshot::Sender<()>,
    revision: Option<u64>,
    peers: BTreeSet<i64>,
}

impl Subscription {
    pub async fn fetch(&mut self, state: &Tailnet) -> Option<MapResponse> {
        // Drain before the query. A change after it must leave a wake-up pending.
        let _ = self.wake.try_recv();
        let (version, mut map) = state.changes(self.key.clone(), self.revision).await?;
        self.revision = Some(version);
        // A rename also sends Node, but only a full snapshot includes the relay map.
        if map.derp_map.is_some() {
            // An empty full list means "unchanged" on the wire. Even when history
            // rolled over, explicitly remove the last peers this stream saw.
            if map.peers.is_empty() {
                map.peers_removed.extend(&self.peers);
            }
            self.peers = map.peers.iter().map(|p| p.id).collect();
        } else {
            self.peers.extend(map.peers_changed.iter().map(|p| p.id));
            for id in &map.peers_removed {
                self.peers.remove(id);
            }
        }
        Some(map)
    }

    pub async fn next(&mut self, state: &Tailnet) -> Option<MapResponse> {
        // Changes for other users can wake this stream without producing a frame.
        let deadline = Instant::now() + Duration::from_secs(50 + self.key.0.unsigned_abs() % 9);
        loop {
            if self.revision.is_some() {
                tokio::select! {
                    biased;
                    _ = sleep_until(deadline) => return Some(MapResponse {
                        keep_alive: true,
                        ..Default::default()
                    }),
                    changed = self.wake.recv() => changed?,
                }
                sleep(BATCH).await;
            }
            let map = self.fetch(state).await?;
            if map.node.is_some() || !map.peers_changed.is_empty() || !map.peers_removed.is_empty()
            {
                return Some(map);
            }
        }
    }
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
pub(super) enum Deadline {
    Offline,
    Key,
}

pub(super) struct Maps {
    pub nodes: BTreeMap<i64, Device>,
    // Their rows and addresses stay for a new approval. Nothing else may see them.
    lapsed: BTreeMap<i64, Device>,
    keys: HashMap<NodeKey, i64>,
    online: HashMap<i64, mpsc::Sender<()>>,
    deadlines: HashMap<(i64, Deadline), Instant>,
    limit: Duration,
    revision: u64,
    // The previous owner lets a delta hide removals even after the row is gone.
    history: VecDeque<(i64, Option<String>)>,
    relays: DerpMap,
    /// The relay region of the entry node.
    home: Option<i64>,
    policy: Option<Policy>,
    /// Grants by user, before filling in the current machines. Empty without a policy.
    access: HashMap<String, Access>,
    pub key_days: Option<i32>,
    pub entry: Option<Entry>,
}

impl Maps {
    pub fn new(nodes: Vec<Device>, relays: DerpMap, policy: Option<Policy>) -> Self {
        let mut maps = Self {
            nodes: BTreeMap::new(),
            lapsed: BTreeMap::new(),
            keys: HashMap::new(),
            online: HashMap::new(),
            deadlines: HashMap::new(),
            limit: if std::env::var("NEXTMINI_TEST_SHORT_EPHEMERAL").as_deref() == Ok("1") {
                Duration::from_secs(10)
            } else {
                EPHEMERAL
            },
            revision: 0,
            history: VecDeque::with_capacity(HISTORY),
            home: relays.home().map(|(region, _)| region),
            relays,
            policy,
            access: HashMap::new(),
            key_days: None,
            entry: None,
        };
        for node in nodes {
            maps.insert(node);
        }
        maps
    }

    pub fn connect(&mut self, entry: Entry) {
        self.entry = Some(entry);
        self.publish_clients();
    }

    /// The registry knows a new key, address or state of the entry node.
    pub fn entry_changed(&mut self) {
        self.changed(ENTRY, None);
    }

    /// Whether the relay may let this key in.
    pub fn knows(&self, key: NodeKey) -> bool {
        let entry = self.entry.as_ref().map(|entry| entry.node.borrow());
        let entry = entry.as_ref().and_then(|node| node.as_ref());
        self.find(key).is_some() || entry.is_some_and(|node| node.key == key)
    }

    fn may_enter(&self, user: &str, network: &Network) -> bool {
        match &network.user {
            Some(name) => name == user,
            None => self
                .access
                .get(user)
                .is_some_and(|a| !a.nodes.is_empty() || a.internet.is_some()),
        }
    }

    fn resolver(&self, user: &str, network: &Network) -> Option<Resolver> {
        network.resolver?;
        let allowed = match &network.user {
            Some(name) => name == user,
            None => self.access.get(user)?.internet.is_some(),
        };
        allowed.then_some(Resolver {
            addr: network.address(network.entry),
        })
    }

    fn publish_clients(&self) {
        let Some(Entry {
            network, clients, ..
        }) = &self.entry
        else {
            return;
        };
        let mut list = BTreeMap::new();
        let mut users = BTreeMap::<_, Vec<_>>::new();
        for node in self.nodes.values() {
            if !self.may_enter(&node.user_name, network) {
                continue;
            }
            let report = &node.reported;
            let number = network.number(node.id);
            // Rows from before the entry existed can share a number. The oldest keeps it.
            list.entry(number).or_insert_with(|| {
                users.entry(&node.user_name).or_default().push(number);
                TailnetClient {
                    number,
                    node_key: node.node_key.to_string(),
                    disco_key: report.disco_key.map(|key| key.to_string()),
                    endpoint: report
                        .endpoints
                        .iter()
                        .find(|e| e.is_ipv4())
                        .map(|e| e.to_string()),
                }
            });
        }
        let rules = users.into_iter().map(|(user, clients)| Access {
            clients,
            ..self.access[user].clone()
        });
        let new = ClientList {
            clients: list.into_values().collect(),
            access: self.policy.as_ref().map(|_| rules.collect()),
        };
        clients.send_if_modified(|old| {
            let modified = *old != new;
            *old = new;
            modified
        });
    }

    /// The entry node as a peer of this machine.
    fn entry_peer(&self, me: &Device) -> Option<Node> {
        let Entry { network, node, .. } = self.entry.as_ref()?;
        let node = node
            .borrow()
            .clone()
            .filter(|_| self.may_enter(&me.user_name, network))?;
        let entry = network.address(network.entry);
        let mut addresses = vec![format!("{entry}/32"), network.nodes()];
        let mut allowed_ips = Vec::new();
        if self.resolver(&me.user_name, network).is_some() {
            // The CLI needs a Tailscale IP to list and select an exit. Outside
            // its range (including its ChromeOS reservation), give it a ULA
            // for selection so MagicDNS still gives out the real IPv4 address.
            if !matches!(entry.octets(), [100, 64..=127, ..])
                || matches!(entry.octets(), [100, 115, 92 | 93, _])
            {
                addresses.push("fd7a:115c:a1e0::1/128".into());
            }
            allowed_ips.clone_from(&addresses);
            // The app offers an exit only if both default routes are present.
            allowed_ips.extend(["0.0.0.0/0".into(), "::/0".into()]);
        }
        Some(Node {
            id: ENTRY,
            stable_id: format!("n{ENTRY}"),
            name: format!("{}.", node_name(network.entry)),
            user: user_id(&me.user_name),
            key: node.key,
            machine: MachineKey(node.key.0),
            // Clients take routes only if they are told to, but every address of a peer.
            addresses,
            allowed_ips,
            endpoints: node.endpoint.into_iter().collect(),
            online: Some(node.online),
            machine_authorized: true,
            // Clients look for a direct way to a peer with a disco key, and use its relay until
            // they have one. The entry has one key for everything.
            disco_key: self.home.map(|_| DiscoKey(node.key.0)),
            home_derp: self.home.unwrap_or_default(),
            wireguard_only: self.home.is_none(),
            masquerade: Some(network.address(network.number(me.id))),
            ..Default::default()
        })
    }

    pub fn find(&self, key: NodeKey) -> Option<&Device> {
        self.nodes.get(self.keys.get(&key)?)
    }

    pub fn has_lapsed(&self, key: NodeKey, machine: MachineKey) -> bool {
        let id = self.keys.get(&key);
        id.and_then(|id| self.lapsed.get(id))
            .is_some_and(|node| node.machine_key == machine)
    }

    pub fn insert(&mut self, node: Device) {
        let id = node.id;
        if let Some(policy) = &self.policy
            && !self.access.contains_key(&node.user_name)
        {
            let access = policy.access(&node.user_name);
            self.access.insert(node.user_name.clone(), access);
        }
        // A reload may see a rejoin before we learned of the old row's removal.
        if let Some(&old) = self.keys.get(&node.node_key)
            && old != id
        {
            self.remove(old);
        }
        if node.expired() {
            return self.lapse(node);
        }
        if self.lapsed.contains_key(&id) {
            self.remove(id);
        }
        match node.key_limit {
            Some(limit) => self.deadlines.insert((id, Deadline::Key), limit.deadline),
            None => self.deadlines.remove(&(id, Deadline::Key)),
        };
        if let Some(old) = self.nodes.get(&id) {
            if *old == node {
                return;
            }
            if old.node_key != node.node_key || old.user_name != node.user_name {
                self.keys.remove(&old.node_key);
                self.online.remove(&id);
            } else if (old.name != node.name || old.key_limit != node.key_limit)
                && let Some(wake) = self.online.get(&id)
            {
                let _ = wake.try_send(());
            }
        }
        self.keys.insert(node.node_key, id);
        if node.ephemeral && !self.online.contains_key(&id) {
            self.deadlines
                .entry((id, Deadline::Offline))
                .or_insert_with(|| Instant::now() + self.limit);
        }
        let previous = self.nodes.insert(id, node);
        self.changed(id, previous.map(|old| old.user_name));
    }

    pub fn remove(&mut self, id: i64) {
        self.deadlines.remove(&(id, Deadline::Offline));
        self.deadlines.remove(&(id, Deadline::Key));
        if let Some(old) = self.lapsed.remove(&id) {
            self.keys.remove(&old.node_key);
        }
        if let Some(old) = self.nodes.remove(&id) {
            self.keys.remove(&old.node_key);
            self.online.remove(&id);
            self.changed(id, Some(old.user_name));
        }
    }

    pub fn lapse(&mut self, node: Device) {
        let offline = (node.id, Deadline::Offline);
        let limit = self.deadlines.get(&offline).copied();
        self.remove(node.id);
        if node.ephemeral {
            let limit = limit.unwrap_or_else(|| Instant::now() + self.limit);
            self.deadlines.insert(offline, limit);
        }
        self.keys.insert(node.node_key, node.id);
        self.lapsed.insert(node.id, node);
    }

    pub fn reconcile(&mut self, nodes: Vec<Device>) {
        let known = self.nodes.keys().chain(self.lapsed.keys());
        let mut missing: HashSet<_> = known.copied().collect();
        for node in nodes {
            missing.remove(&node.id);
            self.insert(node);
        }
        for id in missing {
            self.remove(id);
        }
    }

    pub fn open(&mut self, id: i64, alive: oneshot::Sender<()>) -> Subscription {
        let (tx, wake) = mpsc::channel(1);
        let key = StreamKey(id, tx.downgrade());
        self.deadlines.remove(&(id, Deadline::Offline));
        if self.online.insert(id, tx).is_none() {
            self.changed(id, Some(self.nodes[&id].user_name.clone()));
        }
        Subscription {
            key,
            wake,
            _alive: alive,
            revision: None,
            peers: BTreeSet::new(),
        }
    }

    pub fn close(&mut self, StreamKey(id, sender): StreamKey) {
        // Only the current stream has a strong sender, held in online.
        if sender.upgrade().is_some() {
            self.online.remove(&id);
            if self.nodes.get(&id).is_some_and(|node| node.ephemeral) {
                self.deadlines
                    .insert((id, Deadline::Offline), Instant::now() + self.limit);
            }
            self.changed(id, Some(self.nodes[&id].user_name.clone()));
        }
    }

    // Only removing an offline machine writes to the database. A key ends without it.
    pub async fn expired(&self, busy: Option<&HashSet<MachineKey>>) -> (Deadline, Device) {
        let find = |id| self.nodes.get(&id).or_else(|| self.lapsed.get(&id));
        let writable = |id| {
            busy.zip(find(id))
                .is_some_and(|(busy, node)| !busy.contains(&node.machine_key))
        };
        // This runs for every command, so look up a machine only where it matters.
        let next = self
            .deadlines
            .iter()
            .filter(|((id, kind), _)| *kind == Deadline::Key || writable(*id))
            .min_by_key(|(_, at)| **at);
        if let Some((&(id, kind), &at)) = next
            && let Some(node) = find(id)
        {
            sleep_until(at).await;
            return (kind, node.clone());
        }
        std::future::pending().await
    }

    pub fn retry_expiry(&mut self, id: i64) {
        if let Some(at) = self.deadlines.get_mut(&(id, Deadline::Offline)) {
            *at = Instant::now() + Duration::from_secs(1);
        }
    }

    fn changed(&mut self, id: i64, previous: Option<String>) {
        self.revision += 1;
        if self.history.len() == HISTORY {
            self.history.pop_front();
        }
        if let Some(policy) = &mut self.policy
            && previous.as_ref() != self.nodes.get(&id).map(|node| &node.user_name)
        {
            policy.membership_changed();
        }
        self.history.push_back((id, previous));
        self.publish_clients();
        for (&peer, wake) in &self.online {
            if peer != id {
                let _ = wake.try_send(());
            }
        }
    }

    pub fn changes(
        &mut self,
        StreamKey(id, sender): StreamKey,
        since: Option<u64>,
    ) -> Option<(u64, MapResponse)> {
        sender.upgrade()?;
        let me = self.nodes.get(&id)?;
        // Only peers receive each other's WireGuard keys. Compare the stored
        // user names directly, before building a node or its profile.
        let inbound = |user: &str| {
            self.policy
                .as_ref()
                .is_some_and(|p| p.allows(user, &me.user_name))
        };
        let is_peer = |user: &str| match &self.policy {
            Some(p) => inbound(user) || p.allows(&me.user_name, user),
            None => user == me.user_name,
        };
        let mut profiles = BTreeMap::new();
        let mut describe = |device: &Device| {
            let owner = profiles
                .entry(device.user_name.clone())
                .or_insert_with(|| UserProfile {
                    id: user_id(&device.user_name),
                    login_name: device.user_name.clone(),
                    display_name: device.user_name.clone(),
                });
            let report = &device.reported;
            Node {
                id: device.id,
                stable_id: format!("n{}", device.id),
                name: format!("{}.{DOMAIN}.", device.name),
                user: owner.id,
                key: device.node_key,
                machine: device.machine_key,
                disco_key: report.disco_key,
                addresses: vec![
                    format!("{}/32", device.addresses.0),
                    format!("{}/128", device.addresses.1),
                ],
                endpoints: report.endpoints.clone(),
                home_derp: report.home_derp(),
                hostinfo: report.hostinfo.clone(),
                created: device.created_at.format(&Rfc3339).unwrap_or_default(),
                key_expiry: device
                    .key_limit
                    .and_then(|limit| limit.at.format(&Rfc3339).ok())
                    .unwrap_or_default(),
                cap: report.cap,
                online: Some(self.online.contains_key(&device.id)),
                machine_authorized: true,
                ..Default::default()
            }
        };
        let mut map = MapResponse::default();
        let mut refresh = false;
        if let Some(delta) = since
            .map(|n| self.revision - n)
            .filter(|&n| n <= self.history.len() as u64)
        {
            // Keep the owner before the first change in the batch. A machine
            // that joined and left between frames never appeared on this stream.
            let mut previous = BTreeMap::new();
            for (peer, owner) in self.history.iter().rev().take(delta as usize) {
                previous.insert(*peer, owner.as_deref());
            }
            for (peer, before) in previous {
                if peer == ENTRY {
                    map.peers_changed.extend(self.entry_peer(me));
                    continue;
                }
                let current = self.nodes.get(&peer);
                let after = current.map(|node| node.user_name.as_str());
                if peer == id {
                    map.node = Some(describe(me));
                } else if let Some(node) = current.filter(|n| is_peer(&n.user_name)) {
                    map.peers_changed.push(describe(node));
                } else if before.is_some_and(is_peer) {
                    map.peers_removed.push(peer);
                } else {
                    continue;
                }
                // Addresses follow the ID. Renames and key renewals with the
                // same owner leave the compiled filter unchanged.
                refresh |=
                    before != after && (before.is_some_and(inbound) || after.is_some_and(inbound));
            }
        } else {
            map.node = Some(describe(me));
            map.peers = self
                .nodes
                .values()
                .filter(|peer| peer.id != id && is_peer(&peer.user_name))
                .map(describe)
                .chain(self.entry_peer(me))
                .collect();
            map.domain = DOMAIN.into();
            // Headscale 0.29.7 routes reverse DNS for 100.64/10 and fd7a:115c:a1e0::/48
            // to the client and leaves ordinary lookups with its existing resolvers.
            let mut routes: BTreeMap<_, _> = (64..128)
                .map(|i| (format!("{i}.100.in-addr.arpa"), []))
                .collect();
            routes.insert("0.e.1.a.c.5.1.1.a.7.d.f.ip6.arpa".into(), []);
            let network = self.entry.as_ref().map(|entry| &entry.network);
            let granted = self.access.get(&me.user_name).map(|a| &a.nodes);
            let network = network.filter(|n| self.may_enter(&me.user_name, n));
            let records = network.map(|network| {
                let named = |node: &&usize| {
                    let mut granted = granted.into_iter().flatten();
                    self.policy.is_none() || granted.any(|n| (n.first..=n.last).contains(*node))
                };
                let nodes = network.others.iter().filter(named);
                let record = |&node| DnsRecord {
                    name: node_name(node),
                    value: network.address(node),
                };
                nodes.map(record).collect()
            });
            map.dns_config = Some(DnsConfig {
                proxied: true,
                fallback_resolvers: network
                    .and_then(|n| self.resolver(&me.user_name, n))
                    .map(|r| [r]),
                domains: vec![DOMAIN.into()],
                routes,
                extra_records: records.unwrap_or_default(),
            });
            map.derp_map = Some(self.relays.clone());
            map.debug = Some(MapDebug {
                disable_log_tail: true,
            });
            refresh = true;
        }
        if refresh {
            let rules = match &mut self.policy {
                None => vec![FilterRule::allow_all()],
                Some(policy) => policy.filters(me, &self.nodes),
            };
            map.packet_filters.insert("base".into(), rules);
        }
        map.user_profiles.extend(profiles.into_values());
        Some((self.revision, map))
    }
}

#[cfg(test)]
impl Default for Maps {
    fn default() -> Self {
        Self::new(Vec::new(), DerpMap::default(), None)
    }
}

#[cfg(test)]
mod tests {
    use nextmini_messages::NodeAccess;
    use serde_json::json;

    use super::super::entry::{EntryNode, Network, channels};
    use super::*;

    fn with_grants(grants: serde_json::Value) -> Maps {
        let policy = Policy::parse(&json!({"grants":grants}).to_string(), None).unwrap();
        Maps::new(Vec::new(), DerpMap::default(), Some(policy))
    }

    fn device(id: i64, user: &str) -> Device {
        Device {
            id,
            addresses: super::super::address::addresses(id).unwrap(),
            machine_key: MachineKey([id as u8; 32]),
            node_key: NodeKey([id as u8; 32]),
            user_name: user.into(),
            name: format!("node{id}"),
            ephemeral: false,
            created_at: time::OffsetDateTime::UNIX_EPOCH,
            key_limit: None,
            reported: Default::default(),
        }
    }

    fn network() -> Network {
        Network {
            entry: 2,
            user: Some("alice".into()),
            resolver: None,
            private: vec![],
            base_addr: [100, 96, 0, 0].into(),
            net_mask: [255, 255, 0, 0].into(),
            port: None,
            others: vec![1, 3],
        }
    }

    #[test]
    fn only_the_entry_user_sees_the_entry_and_the_entry_hears_only_of_its_machines() {
        let (registry, entry) = channels(network(), vec![]);
        let mut maps = Maps::default();
        for (id, user) in [(1, "alice"), (2, "bob")] {
            maps.insert(device(id, user));
        }
        maps.connect(entry);
        let list = || registry.list.borrow().clients.clone();
        assert!(registry.list.borrow().access.is_none());
        assert_eq!(
            list().iter().map(|c| c.number).collect::<Vec<_>>(),
            [32_769]
        );
        let mut streams = [1, 2].map(|id| maps.open(id, oneshot::channel().0));
        let mut fetch = |maps: &mut Maps| {
            streams.each_mut().map(|stream| {
                let (version, map) = maps.changes(stream.key.clone(), stream.revision).unwrap();
                stream.revision = Some(version);
                serde_json::to_value(map).unwrap()
            })
        };
        let [alice, bob] = fetch(&mut maps);
        assert!(alice["Peers"].is_null());
        let records = json!([
            {"Name":"nextmini-1.tailnet.internal", "Value":"100.96.0.1"},
            {"Name":"nextmini-3.tailnet.internal", "Value":"100.96.0.3"},
        ]);
        assert_eq!(alice["DNSConfig"]["ExtraRecords"], records);
        assert!(alice["DNSConfig"].get("FallbackResolvers").is_none());
        assert!(bob["DNSConfig"]["ExtraRecords"].is_null());

        let mut node = EntryNode {
            key: NodeKey([9; 32]),
            endpoint: "192.0.2.2:7".parse().ok(),
            online: true,
        };
        registry.node.send_replace(Some(node.clone()));
        maps.entry_changed();
        let [alice, bob] = fetch(&mut maps);
        assert_eq!(bob, json!({}));
        let peer = &alice["PeersChanged"][0];
        assert!(peer.get("AllowedIPs").is_none());
        assert_eq!(peer["Name"], "nextmini-2.tailnet.internal.");
        assert_eq!(peer["Addresses"], json!(["100.96.0.2/32", "100.96.0.0/17"]));
        assert_eq!(peer["Endpoints"], json!(["192.0.2.2:7"]));
        assert_eq!(peer["SelfNodeV4MasqAddrForThisPeer"], "100.96.128.1");
        assert_eq!(
            (&peer["IsWireGuardOnly"], &peer["Online"]),
            (&json!(true), &json!(true))
        );
        assert!(peer["DiscoKey"].is_null() && peer["HomeDERP"].is_null());
        assert_eq!(peer["User"], user_id("alice"));

        // It stays while it is away. The clients' packets don't need the controller.
        node.online = false;
        registry.node.send_replace(Some(node));
        maps.entry_changed();
        assert_eq!(fetch(&mut maps)[0]["PeersChanged"][0]["Online"], false);
        let mut full = maps.open(1, oneshot::channel().0);
        let (_, map) = maps
            .changes(full.key.clone(), full.revision.take())
            .unwrap();
        assert_eq!(map.peers.len(), 1);
    }

    #[test]
    fn with_a_relay_the_entry_needs_no_address_and_the_relay_may_let_it_in() {
        let region = |id: i64, stun_only| {
            let node = json!({"Name":id.to_string(), "RegionID":id, "HostName":"relay.example",
                "STUNOnly":stun_only});
            json!({"RegionID":id, "RegionCode":"a", "RegionName":"b", "Nodes":[node]})
        };
        let relays = json!({"Regions":{"3":region(3, true), "5":region(5, false)}});
        let mut maps = Maps::new(vec![], serde_json::from_value(relays).unwrap(), None);
        let (registry, entry) = channels(network(), vec![]);
        maps.connect(entry);
        maps.insert(device(1, "alice"));
        let key = NodeKey([9; 32]);
        assert!(maps.knows(NodeKey([1; 32])) && !maps.knows(key));
        registry.node.send_replace(Some(EntryNode {
            key,
            endpoint: None,
            online: true,
        }));
        let stream = maps.open(1, oneshot::channel().0);
        let (_, map) = maps.changes(stream.key, None).unwrap();
        let peer = serde_json::to_value(&map.peers[0]).unwrap();
        assert_eq!(peer["DiscoKey"], DiscoKey(key.0).to_string());
        assert_eq!(peer["HomeDERP"], 5);
        assert!(peer["IsWireGuardOnly"].is_null() && peer["Endpoints"].is_null());
        assert_eq!(peer["Addresses"], json!(["100.96.0.2/32", "100.96.0.0/17"]));
        assert_eq!(peer["SelfNodeV4MasqAddrForThisPeer"], "100.96.128.1");
        assert!(maps.knows(key) && maps.find(key).is_none());
        assert!(!maps.knows(NodeKey([8; 32])));
    }

    #[test]
    fn only_users_with_public_or_private_exit_access_get_the_defaults_and_resolver() {
        for entry_user in [true, false] {
            let network = Network {
                user: entry_user.then(|| "alice".into()),
                resolver: Some([203, 0, 113, 53].into()),
                private: vec!["10.20.0.0/16".parse().unwrap()],
                ..network()
            };
            let grants = json!({"grants":[
                {"src":["alice"], "dst":["autogroup:internet"], "ip":["tcp:443", "udp:50-53"]},
                {"src":["bob"], "dst":["*"], "ip":["*"]},
                {"src":["carol"], "dst":["10.20.1.0/24"], "ip":["tcp:8080"]},
            ]});
            let policy =
                (!entry_user).then(|| Policy::parse(&grants.to_string(), Some(&network)).unwrap());
            let (registry, entry) = channels(network, vec![]);
            let mut maps = Maps::new(
                vec![device(1, "alice"), device(2, "bob"), device(3, "carol")],
                DerpMap::default(),
                policy,
            );
            registry.node.send_replace(Some(EntryNode {
                key: NodeKey([9; 32]),
                endpoint: "192.0.2.2:7".parse().ok(),
                online: true,
            }));
            maps.connect(entry);
            let mut fetch = |id| {
                let stream = maps.open(id, oneshot::channel().0);
                let (_, map) = maps.changes(stream.key, None).unwrap();
                json!(map)
            };
            let alice = fetch(1);
            let bob = fetch(2);
            let entry = |map: &serde_json::Value| {
                map["Peers"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|peer| peer["Name"] == "nextmini-2.tailnet.internal.")
                    .unwrap()
                    .clone()
            };
            assert_eq!(
                entry(&alice)["AllowedIPs"],
                json!(["100.96.0.2/32", "100.96.0.0/17", "0.0.0.0/0", "::/0"])
            );
            assert_eq!(
                alice["DNSConfig"]["FallbackResolvers"],
                json!([{"Addr":"100.96.0.2"}])
            );
            assert!(bob["DNSConfig"].get("FallbackResolvers").is_none());
            if entry_user {
                assert!(bob["Peers"].is_null());
            } else {
                assert!(alice["DNSConfig"]["ExtraRecords"].is_null());
                assert!(entry(&bob).get("AllowedIPs").is_none());
                let carol = fetch(3);
                assert_eq!(entry(&carol)["AllowedIPs"], entry(&alice)["AllowedIPs"]);
                assert_eq!(
                    carol["DNSConfig"]["FallbackResolvers"],
                    alice["DNSConfig"]["FallbackResolvers"]
                );
                let list = registry.list.borrow();
                let rules = list.access.as_ref().unwrap();
                assert_eq!(rules[0].clients, [32769]);
                assert!(rules[0].nodes.is_empty());
                assert_eq!(rules[0].internet, Some(vec![(6, 443, 443), (17, 50, 53)]));
                assert!(rules[1].internet.is_none());
                assert_eq!(rules[2].clients, [32771]);
                assert_eq!(rules[2].private[0].services, [(6, 8080, 8080)]);
            }
        }
    }

    #[test]
    fn with_a_policy_each_user_sees_and_reaches_only_the_nodes_of_their_grants() {
        let network = Network {
            user: None,
            ..network()
        };
        let grants = json!({"grants":[
            {"src":["alice"], "dst":["100.96.0.3"], "ip":["tcp:443"]},
            {"src":["100.96.0.1", "100.96.0.2/31"], "dst":["bob"], "ip":["tcp:22"]},
        ]});
        let policy = Policy::parse(&grants.to_string(), Some(&network)).unwrap();
        let (registry, entry) = channels(network, vec![]);
        let mut maps = Maps::new(Vec::new(), DerpMap::default(), Some(policy));
        for (id, user) in [(1, "alice"), (2, "bob"), (3, "carol"), (4, "alice")] {
            maps.insert(device(id, user));
        }
        registry.node.send_replace(Some(EntryNode {
            key: NodeKey([9; 32]),
            endpoint: "192.0.2.2:7".parse().ok(),
            online: true,
        }));
        maps.connect(entry);
        let ClientList { clients, access } = registry.list.borrow().clone();
        let numbers: Vec<_> = clients.iter().map(|c| c.number).collect();
        assert_eq!(numbers, [32_769, 32_770, 32_772]);
        let nodes = |first, last, services: &[_]| NodeAccess {
            first,
            last,
            services: services.to_vec(),
        };
        let expected = [
            Access {
                clients: vec![32_769, 32_772],
                internet: None,
                private: vec![],
                nodes: vec![nodes(3, 3, &[(6, 443, 443)])],
            },
            Access {
                clients: vec![32_770],
                internet: None,
                private: vec![],
                nodes: vec![nodes(1, 1, &[]), nodes(2, 3, &[])],
            },
        ];
        assert_eq!(access.unwrap(), expected);

        let ssh = json!([{
            "SrcIPs": ["100.96.0.1", "100.96.0.2-100.96.0.3"],
            "IPProto": [6],
            "DstPorts": [{"IP":"100.64.0.2", "Ports":{"First":22, "Last":22}}],
        }]);
        for (id, names, filter) in [
            (1, vec!["nextmini-3"], json!([])),
            (2, vec!["nextmini-1", "nextmini-3"], ssh),
            (3, vec![], json!([])),
        ] {
            let stream = maps.open(id, oneshot::channel().0);
            let (_, map) = maps.changes(stream.key, None).unwrap();
            let seen = map.dns_config.as_ref().unwrap().extra_records.iter();
            let seen: Vec<_> = seen.map(|r| r.name.split('.').next().unwrap()).collect();
            assert_eq!(seen, names);
            assert_eq!(json!(map.packet_filters["base"]), filter);
            let peers: Vec<_> = map.peers.iter().filter(|p| p.wireguard_only).collect();
            assert_eq!(peers.len(), usize::from(id != 3));
        }
        maps.remove(1);
        maps.remove(4);
        assert_eq!(
            registry.list.borrow().access.as_ref().unwrap(),
            &expected[1..]
        );
    }

    #[test]
    fn the_client_list_follows_reports_expiry_and_removal() {
        let (mut registry, entry) = channels(network(), vec![]);
        let mut maps = Maps::default();
        maps.connect(entry);
        maps.insert(device(1, "alice"));
        maps.insert(device(2, "alice"));
        assert_eq!(registry.list.borrow_and_update().clients.len(), 2);
        maps.insert(device(3, "bob"));
        assert!(!registry.list.has_changed().unwrap());
        let mut known = device(1, "alice");
        known.reported.disco_key = Some(DiscoKey([5; 32]));
        known.reported.endpoints = ["[2001:db8::1]:1", "192.0.2.9:2", "192.0.2.9:3"]
            .map(|e| e.parse().unwrap())
            .to_vec();
        maps.insert(known.clone());
        let list = registry.list.borrow_and_update().clients.clone();
        assert_eq!(list[0].endpoint.as_deref(), Some("192.0.2.9:2"));
        assert_eq!(list[0].disco_key, Some(DiscoKey([5; 32]).to_string()));
        assert_eq!(list[0].node_key, NodeKey([1; 32]).to_string());
        maps.lapse(known);
        assert_eq!(registry.list.borrow_and_update().clients.len(), 1);
        maps.remove(2);
        assert!(registry.list.borrow_and_update().clients.is_empty());
    }

    #[test]
    fn client_numbers_stay_in_the_upper_half_and_return_only_after_all_others() {
        let network = network();
        assert_eq!(network.capacity(), 32_766);
        for (id, number) in [(1, 32_769), (32_766, 65_534), (32_767, 32_769)] {
            assert_eq!(network.number(id), number);
        }
    }

    #[test]
    fn policy_shares_peers_in_both_directions_but_only_grants_inbound_ports() {
        let rule = |src: &[i64], dst, proto: &[u8], first, last| {
            let ips = |id| {
                let (v4, v6) = super::super::address::addresses(id).unwrap();
                [v4.to_string(), v6.to_string()]
            };
            json!({
                "SrcIPs": src.iter().flat_map(|&id| ips(id)).collect::<Vec<_>>(),
                "IPProto": proto,
                "DstPorts": ips(dst).map(|ip| json!({"IP":ip,"Ports":{"First":first,"Last":last}}))
            })
        };
        let users = ["alice", "bob", "carol", "alice"];
        let tcp = json!({"src":["alice"],"dst":["bob"],"ip":["tcp:443"]});
        let udp = json!({"src":["*"],"dst":["bob"],"ip":["udp:1-65535"]});
        let own = json!({"src":["autogroup:member"],"dst":["autogroup:self"],"ip":["*"]});
        let all = json!({"src":["bob"],"dst":["*"],"ip":["tcp:80-81","udp:53"]});
        for (grants, me, peers, filters) in [
            (json!([tcp]), 1, vec![2], vec![]),
            (
                json!([tcp]),
                2,
                vec![1, 4],
                vec![rule(&[1, 4], 2, &[6], 443, 443)],
            ),
            (json!([tcp]), 3, vec![], vec![]),
            (
                json!([own]),
                1,
                vec![4],
                vec![rule(&[4], 1, &[1, 6, 17, 58], 0, 65535)],
            ),
            (
                json!([tcp, udp, tcp]),
                2,
                vec![1, 3, 4],
                vec![
                    rule(&[1, 4], 2, &[6], 443, 443),
                    rule(&[1, 3, 4], 2, &[17], 1, 65535),
                ],
            ),
            (
                json!([all]),
                4,
                vec![2],
                vec![rule(&[2], 4, &[6], 80, 81), rule(&[2], 4, &[17], 53, 53)],
            ),
        ] {
            let mut maps = with_grants(grants.clone());
            for id in (1..=4).rev() {
                maps.insert(device(id, users[id as usize - 1]));
            }
            let stream = maps.open(me, oneshot::channel().0);
            let (_, map) = maps.changes(stream.key, None).unwrap();
            assert_eq!(map.peers.iter().map(|p| p.id).collect::<Vec<_>>(), peers);
            let owners: BTreeSet<_> = peers
                .iter()
                .chain([&me])
                .map(|&id| users[id as usize - 1])
                .collect();
            assert_eq!(map.user_profiles.len(), owners.len());
            for p in &map.user_profiles {
                assert!(owners.contains(p.login_name.as_str()));
                assert_eq!(p.id, user_id(&p.login_name));
            }
            for p in map.peers {
                assert_eq!(p.user, user_id(users[p.id as usize - 1]));
            }
            assert_eq!(
                json!(map.packet_filters),
                json!({"base":filters}),
                "{grants}"
            );
        }
    }

    #[test]
    fn policy_ranges_exclude_the_recipient_and_never_bridge_missing_or_reserved_addresses() {
        let mut maps = with_grants(json!([{"src":["alice"],"dst":["alice"],"ip":["tcp:7"]}]));
        for id in 2_384_992..=2_384_999 {
            maps.insert(device(id, "alice"));
        }
        let stream = maps.open(2_384_996, oneshot::channel().0);
        let (rev, full) = maps.changes(stream.key.clone(), None).unwrap();
        let sources = |answer: &MapResponse| answer.packet_filters["base"][0].src_ips.clone();
        assert_eq!(
            sources(&full),
            [
                "100.100.100.96-100.100.100.99",
                "fd7a:115c:a1e0:ab12:4843:cd96:6264:6460-fd7a:115c:a1e0:ab12:4843:cd96:6264:6463",
                "100.100.100.102-100.100.100.104",
                "fd7a:115c:a1e0:ab12:4843:cd96:6264:6466-fd7a:115c:a1e0:ab12:4843:cd96:6264:6468"
            ]
        );
        maps.remove(2_384_993);
        let (_, change) = maps.changes(stream.key, Some(rev)).unwrap();
        assert_eq!(
            sources(&change).iter().step_by(2).collect::<Vec<_>>(),
            [
                "100.100.100.96",
                "100.100.100.98",
                "100.100.100.99",
                "100.100.100.102-100.100.100.104"
            ]
        );
    }

    #[test]
    fn policy_deltas_hide_unrelated_removals_and_clear_the_last_inbound_rule() {
        let mut maps = with_grants(json!([{"src":["alice"],"dst":["bob"],"ip":["tcp:443"]}]));
        maps.insert(device(2, "bob"));
        let bob = maps.open(2, oneshot::channel().0);
        let (before, full) = maps.changes(bob.key.clone(), None).unwrap();
        assert_eq!(json!(full.packet_filters), json!({"base":[]}));
        let delta = |maps: &mut Maps, since| maps.changes(bob.key.clone(), Some(since)).unwrap();
        maps.insert(device(1, "alice"));
        let (joined, added) = delta(&mut maps, before);
        assert_eq!(added.peers_changed[0].id, 1);
        assert_eq!(added.user_profiles[0].login_name, "alice");
        assert_eq!(added.packet_filters["base"].len(), 1);
        let mut alice = device(1, "alice");
        alice.name = "renamed".into();
        maps.insert(alice.clone());
        let (renamed, change) = delta(&mut maps, joined);
        assert_eq!(change.peers_changed[0].name, "renamed.tailnet.internal.");
        assert!(change.packet_filters.is_empty());
        alice.node_key = NodeKey([99; 32]);
        maps.insert(alice);
        let (renewed, change) = delta(&mut maps, renamed);
        assert!(change.peers_changed[0].key == NodeKey([99; 32]));
        assert!(change.packet_filters.is_empty());
        maps.insert(device(3, "carol"));
        let (joined, change) = delta(&mut maps, renewed);
        assert_eq!(json!(change), json!({}));
        maps.remove(3);
        let (hidden, change) = delta(&mut maps, joined);
        assert_eq!(json!(change), json!({}));
        maps.insert(device(4, "alice"));
        maps.remove(4);
        assert_eq!(json!(delta(&mut maps, hidden).1), json!({}));
        maps.remove(1);
        assert_eq!(
            json!(delta(&mut maps, hidden).1),
            json!({"PeersRemoved":[1],"PacketFilters":{"base":[]}})
        );
    }

    #[test]
    fn only_peers_hear_of_an_expired_key_and_a_reload_repeats_nothing() {
        let mut maps = with_grants(json!([{"src":["alice"],"dst":["bob"],"ip":["tcp:443"]}]));
        let now = Instant::now();
        let limited = |at, deadline| {
            let at = time::OffsetDateTime::UNIX_EPOCH + time::Duration::days(at);
            let mut node = device(1, "alice");
            node.key_limit = Some(super::super::store::KeyLimit { at, deadline });
            node
        };
        maps.insert(limited(1, now + Duration::from_hours(1)));
        maps.insert(device(2, "bob"));
        maps.insert(device(3, "carol"));
        let [mut alice, bob, carol] = [1, 2, 3].map(|id| maps.open(id, oneshot::channel().0));
        let (bob, carol) = (bob.key, carol.key);
        let (before, full) = maps.changes(bob.clone(), None).unwrap();
        assert_eq!(full.peers[0].key_expiry, "1970-01-02T00:00:00Z");
        maps.insert(limited(1, now + Duration::from_hours(2)));
        assert_eq!(maps.revision, before);
        let _ = alice.wake.try_recv();
        maps.insert(limited(3, now + Duration::from_hours(1)));
        alice.wake.try_recv().unwrap();

        maps.insert(limited(2, now));
        let (after, delta) = maps.changes(bob.clone(), Some(before)).unwrap();
        assert_eq!(delta.peers_removed, [1]);
        assert_eq!(json!(delta.packet_filters), json!({"base":[]}));
        let (_, unrelated) = maps.changes(carol, Some(before)).unwrap();
        assert_eq!(json!(unrelated), json!({}));
        assert!(maps.changes(alice.key, None).is_none() && maps.find(NodeKey([1; 32])).is_none());
        maps.insert(limited(2, now));
        assert_eq!(maps.revision, after);
        assert!(maps.changes(bob.clone(), None).unwrap().1.peers.is_empty());

        maps.insert(device(1, "alice"));
        let (_, delta) = maps.changes(bob, Some(after)).unwrap();
        assert_eq!(delta.peers_changed[0].id, 1);
        assert!(delta.peers_removed.is_empty() && !delta.packet_filters["base"].is_empty());
        maps.insert(limited(2, now));
        maps.reconcile(Vec::new());
        assert!(maps.keys.is_empty() && maps.deadlines.is_empty());
    }

    #[test]
    fn snapshots_and_changes_only_describe_the_requesting_user_and_their_peers() {
        let mut maps = Maps::default();
        for (id, user) in [(1, "alice"), (2, "alice"), (3, "bob"), (4, "bob")] {
            maps.insert(device(id, user));
        }
        let a = maps.open(1, oneshot::channel().0);
        let b = maps.open(3, oneshot::channel().0);
        let before = maps.revision;
        let _alice_peer = maps.open(2, oneshot::channel().0);
        let _bob_peer = maps.open(4, oneshot::channel().0);
        for (stream, user, peer) in [(a, "alice", 2), (b, "bob", 4)] {
            let (_, full) = maps.changes(stream.key.clone(), None).unwrap();
            let (_, delta) = maps.changes(stream.key, Some(before)).unwrap();
            for map in [&full, &delta] {
                assert_eq!(map.user_profiles.len(), 1);
                let profile = &map.user_profiles[0];
                assert_eq!(profile.id, user_id(user));
                assert_eq!(profile.login_name, user);
                assert_eq!(profile.display_name, user);
            }
            for peers in [full.peers, delta.peers_changed] {
                assert_eq!(peers.len(), 1);
                assert_eq!(peers[0].id, peer);
                assert_eq!(peers[0].user, user_id(user));
            }
        }
    }

    #[test]
    fn a_late_failure_cannot_restart_expiry_for_a_removed_row() {
        let mut maps = Maps::default();
        // A rejoin can retire the old ID before its DELETE reports a lost COMMIT.
        maps.retry_expiry(1);
        assert!(maps.deadlines.is_empty());
    }
}
