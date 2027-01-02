//! One owner drives the sockets and all Noise state, including the shared index table.
use std::collections::VecDeque;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use ahash::AHashMap;
use blake2::digest::{KeyInit, Mac, consts::U16};
use blake2::{Blake2s256, Blake2sMac, Digest};
use gotatun_noise::errors::WireGuardError;
use gotatun_noise::handshake::parse_handshake_anon;
use gotatun_noise::{Tunn, TunnResult, index_table::IndexTable, rate_limiter::RateLimiter};
use gotatun_packet::{Decoder, Ipv4, Ipv4Decoder, Ipv4Options, Packet, WgKind};
use nextmini_messages::{Access, ExitRoutes, SplitTcp, TailnetClient, first_client};
use tokio::time::Instant;
use tracing::warn;
use x25519_dalek::{PublicKey, StaticSecret};

use crate::node::header::WIREGUARD;
use crate::node::packet::{Envelope, Packet as IpPacket};
use crate::node::{NodeId, config::LocalConfig};

pub(crate) use exits::Website;

mod dns;
mod exits;
mod filter;
mod ipv6;
pub(crate) mod owner;
#[cfg(test)]
mod owner_tests;
mod socket;
#[cfg(test)]
mod tests;

/// The port and the address. Messages over the relay have `RELAY` in place of a port.
type Endpoint = (usize, SocketAddr);
const RELAY: usize = usize::MAX;

/// A client may be silent for so long before its way over UDP counts as closed. A NAT can forget
/// it after 30 s, and a client that only receives answers every 10 s.
const SILENCE: Duration = Duration::from_secs(15);

/// GotaTun sends on the session of the last data packet, or on a newer confirmed one, until
/// answers fill its ring of eight and overwrite it. Beyond this many in a row, only data on
/// the newest session shows that the peer has the keys. Expiry must not clear the count.
const MAX_UNCONFIRMED: u8 = 4;

/// Header, counter and tag around the encrypted packet of a data message.
const OVERHEAD: usize = 32;

/// What a packet costs its link. A relay sees only the length of the padded packet, and
/// handshakes and keepalives are free.
pub(crate) fn charge(packet: &IpPacket) -> usize {
    let sealed = matches!(packet.envelope.header(), Some(h) if h.kind == WIREGUARD);
    match packet.bytes() {
        _ if !sealed => packet.packet_size,
        [4, ..] => packet.packet_size - OVERHEAD,
        _ => 0,
    }
}

fn ipv4(packet: &[u8]) -> Option<&Ipv4<Ipv4Options>> {
    let decoder = Ipv4Decoder {
        checksum: false,
        ..Ipv4Decoder::CHECK_ALL
    };
    decoder.decode_ref(packet).ok()
}

/// Internet checksum. A final odd byte is the high half of the last word.
fn checksum(mut sum: u32, bytes: &[u8]) -> [u8; 2] {
    let (words, tail) = bytes.as_chunks::<2>();
    for &word in words {
        sum += u32::from(u16::from_be_bytes(word));
    }
    if let [last] = tail {
        sum += u32::from(*last) << 8;
    }
    while sum > 0xffff {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    (!(sum as u16)).to_be_bytes()
}

/// Whether the type, the zero bytes and the length belong to a WireGuard message.
fn well_formed(message: &[u8], mtu: usize) -> bool {
    match (message, message.len()) {
        ([1, 0, 0, 0, ..], 148) | ([2, 0, 0, 0, ..], 92) | ([3, 0, 0, 0, ..], 64) => true,
        ([4, 0, 0, 0, ..], n) => (OVERHEAD..=mtu + OVERHEAD).contains(&n),
        _ => false,
    }
}

#[derive(Default)]
struct Peer {
    key: [u8; 32],
    allowed: Vec<Ipv4Addr>,
    /// A node on links without encryption. Nobody proves its address, so only the one that the
    /// controller gave counts, and it has no session.
    plain: bool,
    /// Only connected, willing exits can carry replies to the entry.
    exit: bool,
    hint: Option<Endpoint>,
    learned: Option<Endpoint>,
    tunnel: Option<Box<Tunn>>,
    retry: Option<Instant>,
    session: u32,
    confirmed: bool,
    unconfirmed_answers: u8,
    /// Packets for this node that a relay will carry, each with its next hop. One relay serves
    /// several nodes, so they cannot wait in its queue until this session is ready.
    waiting: Vec<(NodeId, IpPacket)>,
    /// A Tailscale client. It may be off for days, so only packets start a handshake with it.
    client: bool,
    disco_key: Option<String>,
    /// The app reports its new disco key before its map includes the entry.
    renew: Option<Instant>,
    /// Try UDP only if the relay hasn't brought an answer by then.
    fallback: Option<(Instant, Packet)>,
    /// A silent client may have moved without changing its list of addresses.
    probe: bool,
    /// A valid message has come over UDP since the last tick, and the tick that last saw one.
    /// Both are empty if the latest message came over the relay.
    heard: bool,
    direct: Option<Instant>,
    /// The latest valid message came over the relay.
    relayed: bool,
    /// None if this client may reach every node and port, and always None for a node.
    rules: Option<filter::Rules>,
}

impl Peer {
    fn may_resolve(&self) -> bool {
        self.rules
            .as_ref()
            .is_none_or(|r| r.access.internet.is_some())
    }

    fn renew_after_map(&mut self) {
        if self.client && self.tunnel.is_some() {
            self.renew = Some(Instant::now() + Duration::from_millis(500));
        }
    }

    fn endpoint(&self) -> Option<Endpoint> {
        self.learned.or(self.hint)
    }
}

fn node_key(text: &str) -> Option<[u8; 32]> {
    public_key(text, "nodekey:")
}

fn public_key(text: &str, prefix: &str) -> Option<[u8; 32]> {
    let mut key = [0; 32];
    hex::decode_to_slice(text.strip_prefix(prefix)?, &mut key).ok()?;
    Some(key)
}

struct Peers {
    config: LocalConfig,
    secret: StaticSecret,
    public: PublicKey,
    local: Vec<Ipv4Addr>,
    mtu: usize,
    mac: Blake2sMac<U16>,
    limiter: Arc<RateLimiter>,
    table: IndexTable,
    indices: AHashMap<u32, (NodeId, bool)>, // peer, waiting for response
    peers: AHashMap<NodeId, Peer>,
    neighbours: AHashMap<Endpoint, NodeId>, // by learned endpoint
    order: VecDeque<NodeId>,
    incoming_budget: u8,
    reply_budget: u8,
    local_budget: u8,
    expired: usize, // packets that lost their place in `waiting`
    relay: bool,    // whether it is connected
    exits: ExitRoutes,
    connections: exits::Connections,
    denied: crate::node::network::framing::Drops,
}

impl Peers {
    fn new(secret: StaticSecret, local: Vec<Ipv4Addr>, mtu: usize, limit: u64) -> Self {
        let public = PublicKey::from(&secret);
        let key = Blake2s256::new()
            .chain_update(b"mac1----")
            .chain_update(public.as_bytes())
            .finalize();
        Self {
            config: LocalConfig::default(),
            secret,
            public,
            local,
            mtu,
            mac: Blake2sMac::new(&key),
            limiter: Arc::new(RateLimiter::new(&public, limit)),
            table: IndexTable::from_os_rng(),
            indices: AHashMap::new(),
            peers: AHashMap::new(),
            neighbours: AHashMap::new(),
            order: VecDeque::new(),
            incoming_budget: 1,
            reply_budget: 1,
            local_budget: 1,
            expired: 0,
            relay: false,
            exits: ExitRoutes::default(),
            connections: Default::default(),
            denied: Default::default(),
        }
    }

    /// A key of low order would give a secret that everybody knows.
    fn usable(&self, key: &PublicKey) -> bool {
        *key != self.public && self.secret.diffie_hellman(key).was_contributory()
    }

    fn holder(&self, key: &[u8; 32]) -> Option<NodeId> {
        let mut peers = self.peers.iter();
        peers.find_map(|(&id, p)| (p.key == *key).then_some(id))
    }

    fn remove(&mut self, id: NodeId) {
        self.learn(id, None);
        let old = self.peers.remove(&id);
        if let Some(peer) = old.as_ref().filter(|p| p.client) {
            for &client in &peer.allowed {
                self.connections.forget(client);
            }
        }
        self.expired += old.map_or(0, |p| p.waiting.len());
        self.order.retain(|peer| *peer != id);
        self.indices.retain(|_, (owner, _)| *owner != id);
    }

    /// Where messages for this peer go. Without a connected relay, an old or a reported address
    /// is better than none.
    fn way(&self, id: NodeId) -> Option<Endpoint> {
        let peer = self.peers.get(&id)?;
        if self.relay && peer.client && !peer.heard && peer.direct.is_none() {
            return Some((RELAY, (Ipv4Addr::UNSPECIFIED, 0).into()));
        }
        peer.endpoint()
    }

    /// Where messages for the relay go too. It may have lost this client, or its own network,
    /// and nobody hears of that. Tailscale's clients do the same with an address that is too old.
    fn copy_way(&self, id: NodeId) -> Option<Endpoint> {
        let peer = self.peers.get(&id)?;
        peer.endpoint().filter(|_| !peer.relayed)
    }

    fn learn(&mut self, id: NodeId, endpoint: Option<Endpoint>) {
        let Some(peer) = self.peers.get_mut(&id) else {
            return;
        };
        if endpoint.is_none() {
            (peer.heard, peer.direct, peer.relayed) = (false, None, false);
        }
        if peer.learned == endpoint {
            return;
        }
        if let Some(old) = std::mem::replace(&mut peer.learned, endpoint)
            && self.neighbours.get(&old) == Some(&id)
        {
            self.neighbours.remove(&old);
        }
        if let Some(new) = endpoint
            && !peer.client
        {
            self.neighbours.insert(new, id);
        }
    }

    /// Returns whether the node is new or has restarted.
    fn install(
        &mut self,
        id: NodeId,
        key: PublicKey,
        hint: Option<Endpoint>,
        allowed: Vec<Ipv4Addr>,
    ) -> bool {
        let known = self.peers.get(&id);
        let fresh = known.is_none_or(|p| p.key != *key.as_bytes());
        if fresh || known.is_some_and(|p| p.hint != hint) {
            self.learn(id, None);
        }
        let peer = self.peers.entry(id).or_insert_with(|| {
            self.order.push_back(id);
            Peer::default()
        });
        if fresh {
            self.expired += peer.waiting.len();
            *peer = Peer {
                key: key.to_bytes(),
                ..Default::default()
            };
            self.indices.retain(|_, (owner, _)| *owner != id);
        }
        peer.hint = hint;
        peer.exit = self.exits.connected.binary_search(&id).is_ok();
        peer.allowed = allowed;
        peer.retry = None;
        fresh
    }

    /// Makes an installed node a neighbour without encryption.
    fn open(&mut self, id: NodeId) {
        let Some(peer) = self.peers.get_mut(&id) else {
            return;
        };
        (peer.plain, peer.confirmed) = (true, true);
        let hint = peer.hint;
        self.learn(id, hint);
    }

    /// Takes the new list of Tailscale clients. A client that is missing loses its session, and
    /// one that is missing in the rules reaches no node.
    fn set_clients(&mut self, clients: Vec<TailnetClient>, access: Option<Vec<Access>>) {
        let keyed = |c: TailnetClient| Some((c.number, (node_key(&c.node_key)?, c)));
        let clients: AHashMap<_, _> = clients.into_iter().filter_map(keyed).collect();
        let stays = |id, p: &Peer| clients.get(id).is_some_and(|(key, _)| *key == p.key);
        let peers = self.peers.iter();
        let gone = peers.filter_map(|(id, p)| (p.client && !stays(id, p)).then_some(*id));
        for id in gone.collect::<Vec<_>>() {
            self.remove(id);
        }
        for (id, (key, client)) in clients {
            let hint = client.endpoint.and_then(|e| Some((0, e.parse().ok()?)));
            if let Some(peer) = self.peers.get_mut(&id).filter(|p| p.client) {
                if peer.disco_key != client.disco_key {
                    peer.renew_after_map();
                }
                peer.disco_key = client.disco_key;
                // An address that differs from the reported one belongs to a NAT, and may last.
                let direct = peer.learned.map(|e| e.1) == peer.hint.map(|e| e.1);
                if std::mem::replace(&mut peer.hint, hint) != hint && direct {
                    self.learn(id, None);
                }
                continue;
            }
            let base = self.config.virtual_base_addr.to_bits();
            let address = Ipv4Addr::from_bits(base.wrapping_add(id as u32));
            let taken = self.config.client(address) != Some(id) || self.holder(&key).is_some();
            if taken || !self.usable(&key.into()) {
                warn!(client = id, "Ignored a client with a bad number or key");
                continue;
            }
            self.install(id, key.into(), hint, vec![address]);
            let peer = self.peers.get_mut(&id).unwrap();
            (peer.client, peer.disco_key) = (true, client.disco_key);
        }
        let rules = access.map(|groups| {
            let mut rules = AHashMap::new();
            for mut group in groups {
                let clients = std::mem::take(&mut group.clients);
                let group = Arc::new(group);
                rules.extend(clients.into_iter().map(|id| (id, Arc::clone(&group))));
            }
            rules
        });
        for (id, peer) in self.peers.iter_mut().filter(|(_, p)| p.client) {
            let of_client = |rules: &AHashMap<_, _>| rules.get(id).cloned().unwrap_or_default();
            let access = rules.as_ref().map(of_client);
            // The list comes with every change of any client. UDP flows outlast it.
            if access.as_ref() != peer.rules.as_ref().map(|rules| &rules.access) {
                peer.rules = access.map(filter::Rules::new);
            }
        }
    }

    fn renew_clients(&mut self) {
        // The first client list after a controller restart brings us here even
        // without an exit. The app can lose its session while the entry is off
        // the map, and a download alone won't reopen it.
        for peer in self.peers.values_mut() {
            peer.renew_after_map();
        }
    }

    /// Only the entry can speak for a client. The final check of a reply's source
    /// happens on the way to the client, including for TCP and QUIC links.
    fn permits(&self, id: NodeId, peer: &Peer, from: Ipv4Addr, to: Ipv4Addr) -> Option<Envelope> {
        let config = &self.config;
        let through = |entry, ip| config.entry == Some(entry) && config.client(ip).is_some();
        if (peer.allowed.contains(&from) || through(id, from))
            && (self.local.contains(&to) || through(config.node_id, to))
        {
            Some(Envelope::Local)
        } else if config.allow_exit
            && through(id, from)
            && config.is_outside(to)
            && self.exits.permits(to)
        {
            Some(Envelope::Exit(config.node_id))
        } else if through(config.node_id, to) && config.is_outside(from) && peer.exit {
            Some(Envelope::Exit(id))
        } else {
            None
        }
    }

    fn tunnel(&mut self, id: NodeId) -> &mut Tunn {
        let p = self.peers.get_mut(&id).unwrap();
        p.tunnel.get_or_insert_with(|| {
            Box::new(Tunn::new(
                self.secret.clone(),
                p.key.into(),
                None,
                Some(25),
                self.table.clone(),
                self.limiter.clone(),
            ))
        })
    }

    /// Call start_turn once, then receive and tick in that order.
    /// If tick deferred work, yield and start a new turn before ticking again.
    fn start_turn(&mut self) {
        self.incoming_budget = 1;
        // Many neighbours may answer at once. A forger must be on the path, because an answer
        // names a running request by its random number.
        self.reply_budget = 16;
        self.local_budget = 1;
    }

    fn tick(&mut self, mut send: impl FnMut(NodeId, Packet, Option<Endpoint>)) -> Instant {
        let now = Instant::now();
        self.limiter.try_reset_count();
        let mut left = self.order.len();
        while left > 0 {
            let id = self.order[0];
            let reachable = self.way(id).is_some();
            let p = self.peers.get_mut(&id).unwrap();
            if std::mem::take(&mut p.heard) {
                p.direct = Some(now);
            } else if p.direct.is_some_and(|t| now - t >= SILENCE) {
                p.direct = None;
            }
            // One copy per tick lets the client answer from a new address, even
            // if the app is still reporting the old one first.
            p.probe = self.relay
                && p.client
                && p.direct.is_some_and(|t| now - t >= Duration::from_secs(1));
            if let Some((_, init)) = p.fallback.take_if(|(due, _)| *due <= now)
                && let Some(to) = p.endpoint()
            {
                send(id, init, Some(to));
            }
            let idle = p.plain
                || (p.client || p.hint.is_none()) && p.tunnel.is_none()
                || p.retry.is_some_and(|t| t > now);
            if !idle && self.local_budget == 0 {
                break;
            }
            self.order.rotate_left(1);
            left -= 1;
            if idle {
                continue;
            }
            p.retry = None;
            let renew = reachable && p.renew.take_if(|due| *due <= now).is_some();
            // The answers to crossed requests may all get lost. Then nobody has a session to use.
            let limit = Duration::from_secs(if p.confirmed { 165 } else { 5 });
            let tunnel = self.tunnel(id);
            let mut result = tunnel.update_timers();
            let age = tunnel.time_since_last_handshake();
            // The library renews only sessions with data. A link may carry just relayed messages.
            if renew || matches!(result, Ok(None)) && age >= Some(limit) {
                result = Ok(tunnel.format_handshake_initiation(renew).map(Into::into));
            }
            let active = age.is_some();
            let p = self.peers.get_mut(&id).unwrap();
            p.confirmed &= active;
            match result {
                Ok(Some(WgKind::HandshakeInit(init))) => {
                    self.local_budget -= 1;
                    self.indices.insert(init.sender_idx.get(), (id, true));
                    send(id, init.into(), None);
                }
                Ok(Some(packet)) if p.confirmed => send(id, packet.into(), None),
                Err(WireGuardError::ConnectionExpired) => {
                    self.expired += p.waiting.drain(..).count();
                    if p.hint.is_some() && !p.client {
                        p.retry = Some(now + Duration::from_secs(30));
                        self.tunnel(id).reset();
                    } else {
                        p.tunnel = None;
                    }
                    self.learn(id, None);
                }
                _ => {}
            }
        }
        self.indices.retain(|i, _| self.table.in_use(*i));
        if left > 0 {
            now
        } else {
            now + Duration::from_millis(250)
        }
    }

    fn seal(&mut self, id: NodeId, mut ip: Packet) -> Result<Packet, Packet> {
        if !self.peers.get(&id).is_some_and(|p| p.confirmed) || ip.len() > self.mtu {
            return Err(ip);
        }
        let len = ip.len().next_multiple_of(16).min(self.mtu);
        ip.buf_mut().resize(len, 0);
        self.tunnel(id).encapsulate_with_session(ip).map(Into::into)
    }

    fn refuse<const N: usize>(
        &mut self,
        id: NodeId,
        mut ip: Packet,
        reply: Option<[u8; N]>,
    ) -> TunnResult {
        if let Some(reply) = reply {
            ip.buf_mut().clear();
            ip.buf_mut().extend_from_slice(&reply);
            return self.reply(id, ip);
        }
        TunnResult::Done
    }

    fn reply(&mut self, id: NodeId, mut ip: Packet) -> TunnResult {
        let len = ip.len().next_multiple_of(16).min(self.mtu);
        ip.buf_mut().resize(len, 0);
        match self.tunnel(id).encapsulate_with_session(ip) {
            Ok(sealed) => TunnResult::WriteToNetwork(sealed.into()),
            Err(_) => TunnResult::Done,
        }
    }

    fn receive(
        &mut self,
        from: Endpoint,
        source: Option<NodeId>,
        packet: Packet,
    ) -> Option<(NodeId, TunnResult, Envelope)> {
        if !well_formed(&packet, self.mtu) {
            return None;
        }
        let kind = packet[0];
        if matches!(kind, 1 | 2) {
            let (body, tags) = packet.split_at(packet.len() - 32);
            let mac = self.mac.clone().chain_update(body);
            mac.verify_slice(&tags[..16]).ok()?;
        }
        let offset = if kind == 2 { 8 } else { 4 };
        let index = u32::from_le_bytes(*packet[offset..].first_chunk()?);
        let (id, packet) = if kind == 1 {
            if let Some(src) = source {
                self.peers.get(&src)?;
            }
            // The initiator's static key is hidden. Charge anonymous DH to this turn.
            self.incoming_budget = self.incoming_budget.checked_sub(1)?;
            let WgKind::HandshakeInit(init) = packet.try_into_wg().ok()? else {
                return None;
            };
            let key = parse_handshake_anon(&self.secret, &self.public, &init)
                .ok()?
                .peer_static_public;
            (self.holder(&key)?, init.into_bytes())
        } else {
            let &(id, pending) = self.indices.get(&index)?;
            if kind == 2 && !pending {
                return None;
            }
            (id, packet)
        };
        // Links between nodes do not use the relay.
        if from.0 == RELAY && !self.peers[&id].client {
            return None;
        }
        // A handshake with a plain node would move its address.
        let direct = |p: &Peer| !p.plain && (p.client || p.hint.is_some());
        if source.map_or(!direct(&self.peers[&id]), |s| s != id) {
            return None;
        }
        let verified = match self.limiter.verify_packet(from.1, packet) {
            Ok(wg) => wg,
            Err(cookie @ TunnResult::WriteToNetwork(_)) => {
                return Some((id, cookie, Envelope::Local));
            }
            Err(_) => return None,
        };
        if kind == 2 {
            // Forged replies must not use up the place of initiate and tick.
            self.reply_budget = self.reply_budget.checked_sub(1)?;
        }
        let result = self.tunnel(id).handle_incoming_packet(verified);
        let peer = self.peers.get_mut(&id)?;
        match &result {
            TunnResult::WriteToNetwork(WgKind::HandshakeResp(reply)) => {
                peer.session = reply.sender_idx.get();
                peer.unconfirmed_answers = peer.unconfirmed_answers.saturating_add(1);
                peer.confirmed &= peer.unconfirmed_answers <= MAX_UNCONFIRMED;
                peer.retry = None; // The peer is back, and tick must run the library's clock.
                self.indices.insert(peer.session, (id, false));
            }
            TunnResult::WriteToTunnel(_) | TunnResult::WriteToNetwork(WgKind::Data(_)) => {
                if kind == 2 {
                    peer.session = index;
                    self.indices.insert(index, (id, false));
                }
                if peer.session == index {
                    if kind == 2 || peer.unconfirmed_answers > 0 {
                        peer.renew = None;
                        peer.fallback = None;
                    }
                    peer.unconfirmed_answers = 0;
                }
                peer.confirmed |= peer.unconfirmed_answers <= MAX_UNCONFIRMED;
                peer.retry = None;
                peer.relayed = from.0 == RELAY;
                if peer.relayed {
                    (peer.heard, peer.direct) = (false, None);
                } else if source.is_none() {
                    peer.heard = true;
                    self.learn(id, Some(from));
                }
            }
            _ => return None,
        }
        let TunnResult::WriteToTunnel(mut ip) = result else {
            return Some((id, result, Envelope::Local));
        };
        if ip.is_empty() {
            return Some((id, TunnResult::Done, Envelope::Local));
        }
        let peer = &self.peers[&id];
        if ip[0] >> 4 == 6 && peer.client {
            // The app keeps both default routes even when the last exit disappears.
            let reply = ipv6::reset(&ip);
            return Some((id, self.refuse(id, ip, reply), Envelope::Local));
        }
        let plain = ipv4(&ip)?;
        let len = usize::from(plain.header.total_len.get());
        if ip.len() > len + 15 {
            return None;
        }
        let (src, dst) = (plain.header.source(), plain.header.destination());
        ip.truncate(len);
        if !peer.client {
            let envelope = self.permits(id, peer, src, dst)?;
            return Some((id, TunnResult::WriteToTunnel(ip), envelope));
        }
        if !peer.allowed.contains(&src) {
            return None;
        }
        let config = &self.config;
        let number = dst
            .to_bits()
            .wrapping_sub(config.virtual_base_addr.to_bits());
        if (1..first_client(config.local_netmask)).contains(&(number as usize)) {
            // A direct connection must not be mistaken for a held SYN from the same client.
            if config.split_tcp == SplitTcp::All
                && dst == config.local_address
                && ip[9] == 6
                && ip[6] & 0x1f == 0
                && ip[7] == 0
                && let Some(port) = ip
                    .get(usize::from(ip[0] & 15) * 4 + 2..)
                    .and_then(<[u8]>::first_chunk)
                && self.connections.listener(u16::from_be_bytes(*port))
            {
                let reply = exits::reset(&ip);
                return Some((id, self.refuse(id, ip, reply), Envelope::Local));
            }
            if dst == config.local_address && self.exits.dns.is_some() && dns::is_query(&ip) {
                let action = peer
                    .may_resolve()
                    .then(|| self.connections.dns.query(&self.exits, ip.buf_mut()))
                    .flatten();
                return Some(match action {
                    Some(dns::Action::Forward(exit))
                        if exit != config.node_id || config.allow_exit =>
                    {
                        (id, TunnResult::WriteToTunnel(ip), Envelope::Exit(exit))
                    }
                    Some(dns::Action::Reply) => (id, self.reply(id, ip), Envelope::Local),
                    Some(dns::Action::Reset) => {
                        let reply = exits::reset(&ip);
                        (id, self.refuse(id, ip, reply), Envelope::Local)
                    }
                    _ => {
                        filter::record(&mut self.denied, &ip);
                        (id, TunnResult::Done, Envelope::Local)
                    }
                });
            }
            return Some((id, TunnResult::WriteToTunnel(ip), Envelope::Local));
        }
        if !config.is_entry() || !config.is_outside(dst) {
            return None;
        }
        let Some(segment) = filter::exit_packet(peer.rules.as_ref(), &ip, false) else {
            filter::record(&mut self.denied, &ip);
            return Some((id, TunnResult::Done, Envelope::Local));
        };
        let Some(exit) = self.connections.route(&self.exits, &ip, segment, None) else {
            let reply = exits::reset(&ip);
            return Some((id, self.refuse(id, ip, reply), Envelope::Local));
        };
        if exit == config.node_id && !config.allow_exit {
            return None;
        }
        if config.split_tcp == SplitTcp::All
            && ip[9] == 6
            && exit != config.node_id
            && self
                .connections
                .split(&mut ip, config.local_address, exit, segment)
                .is_none()
        {
            return Some((id, TunnResult::Done, Envelope::Local));
        }
        let envelope = Envelope::Exit(exit);
        Some((id, TunnResult::WriteToTunnel(ip), envelope))
    }
}
