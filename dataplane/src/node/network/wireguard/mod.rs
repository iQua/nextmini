//! One owner drives the sockets and all Noise state, including the shared index table.
use std::collections::{HashMap, VecDeque};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use blake2::digest::{KeyInit, Mac, consts::U16};
use blake2::{Blake2s256, Blake2sMac, Digest};
use gotatun_noise::errors::WireGuardError;
use gotatun_noise::handshake::parse_handshake_anon;
use gotatun_noise::{Tunn, TunnResult, index_table::IndexTable, rate_limiter::RateLimiter};
use gotatun_packet::{Decoder, Ipv4, Ipv4Decoder, Ipv4Options, Packet, WgKind};
use tokio::time::Instant;
use x25519_dalek::{PublicKey, StaticSecret};

use crate::node::NodeId;

mod socket;
#[cfg(test)]
mod tests;

type Endpoint = (usize, SocketAddr);

/// GotaTun sends on the session of the last data packet, or on a newer confirmed one, until
/// answers fill its ring of eight and overwrite it. Beyond this many in a row, only data on
/// the newest session shows that the peer has the keys. Expiry must not clear the count.
const MAX_UNCONFIRMED: u8 = 4;

#[derive(Default)]
struct Peer {
    key: [u8; 32],
    allowed: Vec<Ipv4Addr>,
    hint: Option<Endpoint>,
    learned: Option<Endpoint>,
    tunnel: Option<Box<Tunn>>,
    retry: Option<Instant>,
    session: u32,
    confirmed: bool,
    unconfirmed_answers: u8,
}

impl Peer {
    fn endpoint(&self) -> Option<Endpoint> {
        self.learned.or(self.hint)
    }
}

struct Peers {
    secret: StaticSecret,
    public: PublicKey,
    local: Vec<Ipv4Addr>,
    mtu: usize,
    mac: Blake2sMac<U16>,
    limiter: Arc<RateLimiter>,
    table: IndexTable,
    indices: HashMap<u32, (NodeId, bool)>, // peer, waiting for response
    peers: HashMap<NodeId, Peer>,
    order: VecDeque<NodeId>,
    incoming_budget: u8,
    reply_budget: u8,
    local_budget: u8,
}

impl Peers {
    fn new(secret: StaticSecret, local: Vec<Ipv4Addr>, mtu: usize, limit: u64) -> Self {
        let public = PublicKey::from(&secret);
        let key = Blake2s256::new()
            .chain_update(b"mac1----")
            .chain_update(public.as_bytes())
            .finalize();
        Self {
            secret,
            public,
            local,
            mtu,
            mac: Blake2sMac::new(&key),
            limiter: Arc::new(RateLimiter::new(&public, limit)),
            table: IndexTable::from_os_rng(),
            indices: HashMap::new(),
            peers: HashMap::new(),
            order: VecDeque::new(),
            incoming_budget: 1,
            reply_budget: 1,
            local_budget: 1,
        }
    }

    fn install(
        &mut self,
        id: NodeId,
        key: PublicKey,
        hint: Option<Endpoint>,
        allowed: Vec<Ipv4Addr>,
    ) {
        let peer = self.peers.entry(id).or_insert_with(|| {
            self.order.push_back(id);
            Peer::default()
        });
        if peer.key != *key.as_bytes() {
            *peer = Peer {
                key: key.to_bytes(),
                ..Default::default()
            };
            self.indices.retain(|_, (owner, _)| *owner != id);
        }
        if peer.hint != hint {
            peer.learned = None;
        }
        peer.hint = hint;
        peer.allowed = allowed;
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

    /// Call start_turn once, then receive, initiate and tick in that order.
    /// If tick deferred work, yield and start a new turn before ticking again.
    fn start_turn(&mut self) {
        self.incoming_budget = 1;
        self.reply_budget = 1;
        self.local_budget = 1;
    }

    fn initiate(&mut self, id: NodeId) -> Option<Packet> {
        if self.local_budget == 0 || self.peers.get(&id)?.retry.is_some() {
            return None;
        }
        let packet = self.tunnel(id).format_handshake_initiation(false)?;
        self.local_budget -= 1;
        self.indices.insert(packet.sender_idx.get(), (id, true));
        Some(packet.into())
    }

    fn tick(&mut self, mut send: impl FnMut(NodeId, Packet)) -> Instant {
        let now = Instant::now();
        self.limiter.try_reset_count();
        let mut left = self.order.len();
        while left > 0 {
            let id = self.order[0];
            let p = self.peers.get_mut(&id).unwrap();
            let idle = p.hint.is_none() && p.tunnel.is_none() || p.retry.is_some_and(|t| t > now);
            if !idle && self.local_budget == 0 {
                break;
            }
            self.order.rotate_left(1);
            left -= 1;
            if idle {
                continue;
            }
            p.retry = None;
            let tunnel = self.tunnel(id);
            let result = tunnel.update_timers();
            let active = tunnel.time_since_last_handshake().is_some();
            let p = self.peers.get_mut(&id).unwrap();
            p.confirmed &= active;
            match result {
                Ok(Some(WgKind::HandshakeInit(init))) => {
                    self.local_budget -= 1;
                    self.indices.insert(init.sender_idx.get(), (id, true));
                    send(id, init.into());
                }
                Ok(Some(packet)) if p.confirmed => send(id, packet.into()),
                Err(WireGuardError::ConnectionExpired) => {
                    p.learned = None;
                    if p.hint.is_some() {
                        p.retry = Some(now + Duration::from_secs(30));
                        self.tunnel(id).reset();
                    } else {
                        p.tunnel = None;
                    }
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

    fn receive(
        &mut self,
        from: Endpoint,
        source: Option<NodeId>,
        packet: Packet,
    ) -> Option<(NodeId, TunnResult)> {
        let kind = *packet.first()?;
        if packet.get(1..4)? != [0; 3] {
            return None;
        }
        match (kind, packet.len()) {
            (1, 148) | (2, 92) => {
                let (body, tags) = packet.split_at(packet.len() - 32);
                self.mac
                    .clone()
                    .chain_update(body)
                    .verify_slice(&tags[..16])
                    .ok()?;
            }
            (3, 64) => {}
            (4, n) if (32..=self.mtu + 32).contains(&n) => {}
            _ => return None,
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
            let id = self
                .peers
                .iter()
                .find_map(|(&id, p)| (p.key == key).then_some(id))?;
            (id, init.into_bytes())
        } else {
            let &(id, pending) = self.indices.get(&index)?;
            if kind == 2 && !pending {
                return None;
            }
            (id, packet)
        };
        if source.map_or(self.peers[&id].hint.is_none(), |s| s != id) {
            return None;
        }
        let verified = match self.limiter.verify_packet(from.1, packet) {
            Ok(wg) => wg,
            Err(cookie @ TunnResult::WriteToNetwork(_)) => return Some((id, cookie)),
            Err(_) => return None,
        };
        if kind == 2 {
            // Forged replies must not use up the place of initiate and tick.
            self.reply_budget = self.reply_budget.checked_sub(1)?;
        }
        let mut result = self.tunnel(id).handle_incoming_packet(verified);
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
                    peer.unconfirmed_answers = 0;
                }
                peer.confirmed |= peer.unconfirmed_answers <= MAX_UNCONFIRMED;
                peer.retry = None;
                if source.is_none() {
                    peer.learned = Some(from);
                }
            }
            _ => return None,
        }
        if let TunnResult::WriteToTunnel(ip) = &mut result
            && !ip.is_empty()
        {
            let decoder = Ipv4Decoder {
                checksum: false,
                ..Ipv4Decoder::CHECK_ALL
            };
            let plain: &Ipv4<Ipv4Options> = decoder.decode_ref(&ip[..]).ok()?;
            let len = usize::from(plain.header.total_len.get());
            if ip.len() > len + 15
                || !peer.allowed.contains(&plain.header.source())
                || !self.local.contains(&plain.header.destination())
            {
                return None;
            }
            ip.truncate(len);
        }
        Some((id, result))
    }
}
