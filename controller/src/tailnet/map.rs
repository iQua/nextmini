//! The registry keeps a bounded history of changed IDs. Hyper can fetch one
//! answer ahead, so a stalled reader may receive an older map before the latest.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::time::Duration;

use time::format_description::well_known::Rfc3339;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep, sleep_until, timeout};

use super::address::user_id;
use super::keys::{MachineKey, NodeKey};
use super::messages::{DerpMap, DnsConfig, FilterRule, MapDebug, MapResponse, Node, UserProfile};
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
        let keep_alive = Duration::from_secs(50 + self.key.0.unsigned_abs() % 9);
        loop {
            if self.revision.is_some() {
                match timeout(keep_alive, self.wake.recv()).await {
                    Ok(None) => return None,
                    Ok(Some(())) => sleep(BATCH).await,
                    Err(_) => {
                        return Some(MapResponse {
                            keep_alive: true,
                            ..Default::default()
                        });
                    }
                }
            }
            let map = self.fetch(state).await?;
            if map.node.is_some() || !map.peers_changed.is_empty() || !map.peers_removed.is_empty()
            {
                return Some(map);
            }
        }
    }
}

pub(super) struct Maps {
    pub nodes: BTreeMap<i64, Device>,
    keys: HashMap<NodeKey, i64>,
    online: HashMap<i64, mpsc::Sender<()>>,
    deadlines: HashMap<i64, Instant>,
    limit: Duration,
    revision: u64,
    history: VecDeque<i64>,
    relays: DerpMap,
}

impl Maps {
    pub fn new(nodes: Vec<Device>, relays: DerpMap) -> Self {
        let mut maps = Self {
            nodes: BTreeMap::new(),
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
        };
        for node in nodes {
            maps.insert(node);
        }
        maps
    }

    pub fn find(&self, key: NodeKey) -> Option<&Device> {
        self.nodes.get(self.keys.get(&key)?)
    }

    pub fn insert(&mut self, node: Device) {
        let id = node.id;
        // A reload may see a rejoin before we learned of the old row's removal.
        if let Some(&old) = self.keys.get(&node.node_key)
            && old != id
        {
            self.remove(old);
        }
        if let Some(old) = self.nodes.get(&id) {
            if *old == node {
                return;
            }
            if old.node_key != node.node_key {
                self.keys.remove(&old.node_key);
                self.online.remove(&id);
            } else if old.name != node.name
                && let Some(wake) = self.online.get(&id)
            {
                let _ = wake.try_send(());
            }
        }
        self.keys.insert(node.node_key, id);
        if node.ephemeral && !self.online.contains_key(&id) {
            self.deadlines
                .entry(id)
                .or_insert_with(|| Instant::now() + self.limit);
        }
        self.nodes.insert(id, node);
        self.changed(id);
    }

    pub fn remove(&mut self, id: i64) {
        if let Some(old) = self.nodes.remove(&id) {
            self.keys.remove(&old.node_key);
            self.online.remove(&id);
            self.deadlines.remove(&id);
            self.changed(id);
        }
    }

    pub fn reconcile(&mut self, nodes: Vec<Device>) {
        let mut missing: HashSet<_> = self.nodes.keys().copied().collect();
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
        self.deadlines.remove(&id);
        if self.online.insert(id, tx).is_none() {
            self.changed(id);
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
                self.deadlines.insert(id, Instant::now() + self.limit);
            }
            self.changed(id);
        }
    }

    pub async fn expired(&self, busy: &HashSet<MachineKey>) -> (i64, MachineKey) {
        let next = self.deadlines.iter().filter_map(|(&id, &at)| {
            let node = self.nodes.get(&id)?;
            (!busy.contains(&node.machine_key)).then_some((at, node))
        });
        let Some((at, node)) = next.min_by_key(|(at, _)| *at) else {
            return std::future::pending().await;
        };
        sleep_until(at).await;
        (node.id, node.machine_key)
    }

    pub fn retry_expiry(&mut self, id: i64) {
        if let Some(at) = self.deadlines.get_mut(&id) {
            *at = Instant::now() + Duration::from_secs(1);
        }
    }

    fn changed(&mut self, id: i64) {
        self.revision += 1;
        if self.history.len() == HISTORY {
            self.history.pop_front();
        }
        self.history.push_back(id);
        for (&peer, wake) in &self.online {
            if peer != id {
                let _ = wake.try_send(());
            }
        }
    }

    pub fn changes(
        &self,
        StreamKey(id, sender): StreamKey,
        since: Option<u64>,
    ) -> Option<(u64, MapResponse)> {
        sender.upgrade()?;
        let mut profiles = BTreeMap::new();
        let mut describe = |device: &Device| {
            let user = user_id(&device.user_name);
            profiles.entry(user).or_insert_with(|| UserProfile {
                id: user,
                login_name: device.user_name.clone(),
                display_name: device.user_name.clone(),
            });
            let report = &device.reported;
            Node {
                id: device.id,
                stable_id: format!("n{}", device.id),
                name: format!("{}.{DOMAIN}.", device.name),
                user,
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
                cap: report.cap,
                online: Some(self.online.contains_key(&device.id)),
                machine_authorized: true,
            }
        };
        let mut map = MapResponse::default();
        if let Some(delta) = since
            .map(|n| self.revision - n)
            .filter(|&n| n <= self.history.len() as u64)
        {
            let ids: BTreeSet<_> = self
                .history
                .iter()
                .rev()
                .take(delta as usize)
                .copied()
                .collect();
            for peer in ids {
                if peer == id {
                    map.node = Some(describe(self.nodes.get(&id)?));
                    continue;
                }
                match self.nodes.get(&peer) {
                    Some(node) => map.peers_changed.push(describe(node)),
                    None => map.peers_removed.push(peer),
                }
            }
        } else {
            map.node = Some(describe(self.nodes.get(&id)?));
            map.peers = self
                .nodes
                .values()
                .filter(|peer| peer.id != id)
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
            map.packet_filters
                .insert("base".into(), vec![FilterRule::allow_all()]);
        }
        map.user_profiles = profiles.into_values().collect();
        Some((self.revision, map))
    }
}

#[cfg(test)]
impl Default for Maps {
    fn default() -> Self {
        Self::new(Vec::new(), DerpMap::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_late_failure_cannot_restart_expiry_for_a_removed_row() {
        let mut maps = Maps::default();
        // A rejoin can retire the old ID before its DELETE reports a lost COMMIT.
        maps.retry_expiry(1);
        assert!(maps.deadlines.is_empty());
    }
}
