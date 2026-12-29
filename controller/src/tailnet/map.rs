//! The registry keeps a bounded history of changed IDs. Hyper can fetch one
//! answer ahead, so a stalled reader may receive an older map before the latest.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::time::Duration;

use time::format_description::well_known::Rfc3339;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep, sleep_until};

use super::address::user_id;
use super::keys::{MachineKey, NodeKey};
use super::messages::{DerpMap, DnsConfig, FilterRule, MapDebug, MapResponse, Node, UserProfile};
use super::policy::Policy;
use super::state::Tailnet;
use super::store::Device;

const DOMAIN: &str = "tailnet.internal";
pub(super) const HISTORY: usize = 256;
const BATCH: Duration = Duration::from_millis(25);
const EPHEMERAL: Duration = Duration::from_mins(30);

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
    policy: Option<Policy>,
    pub key_days: Option<i32>,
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
            relays,
            policy,
            key_days: None,
        };
        for node in nodes {
            maps.insert(node);
        }
        maps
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
                .collect();
            map.domain = DOMAIN.into();
            // Headscale 0.29.7 routes reverse DNS for 100.64/10 and fd7a:115c:a1e0::/48
            // to the client and leaves ordinary lookups with its existing resolvers.
            let mut routes: BTreeMap<_, _> = (64..128)
                .map(|i| (format!("{i}.100.in-addr.arpa"), []))
                .collect();
            routes.insert("0.e.1.a.c.5.1.1.a.7.d.f.ip6.arpa".into(), []);
            map.dns_config = Some(DnsConfig {
                proxied: true,
                domains: vec![DOMAIN.into()],
                routes,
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
    use serde_json::json;

    use super::*;

    fn with_grants(grants: serde_json::Value) -> Maps {
        let policy = Policy::parse(&json!({"grants":grants}).to_string()).unwrap();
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
