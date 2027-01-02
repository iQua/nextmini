//! Only the WireGuard task sees both directions of every client connection.
use std::collections::{BTreeMap, hash_map::Entry};
use std::net::Ipv4Addr;
use std::time::Duration;

use ahash::AHashMap;
use bytes::BytesMut;
use nextmini_messages::ExitRoutes;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use super::dns;
use super::filter::{Kind, Rules, address, exit_packet};
use crate::node::local::turn::Failures;
use crate::node::network::flow_stream::{BUSY, DENIED, REFUSED};
use crate::node::packet::{Envelope, Packet, PacketBuf};
use crate::node::{FlowId, FlowIdExt, NodeId};

const LIMIT: usize = 65_536;
const IDLE_TIMEOUT: Duration = Duration::from_secs(120);

pub(crate) struct Website {
    pub id: FlowId,
    pub exit: NodeId,
    pub port: u16,
    pub order: u64,
    pub start: Instant,
    pub cancel: Option<oneshot::Receiver<()>>,
}

struct Split {
    port: u16,
    syn: Option<BytesMut>,
    answered: bool,
    stop: Option<oneshot::Sender<()>>,
}

struct Pin {
    node: NodeId,
    connected: bool,
    last_active: Option<Instant>,
    order: u64,
    /// Reusing a tuple starts a new connection. Retransmitting the same SYN does not.
    sequence: Option<[u8; 4]>,
    split: Option<Box<Split>>,
}

impl Pin {
    fn accepts(&self, source: Option<NodeId>) -> bool {
        self.connected && source.is_none_or(|id| id == self.node && self.split.is_none())
    }

    fn expired(&self, now: Instant) -> bool {
        self.last_active
            .is_some_and(|last| now - last >= IDLE_TIMEOUT)
    }
}

/// The router can be anywhere on the path. Only the quoted packet identifies the
/// connection, and it may end just eight bytes beyond its IPv4 header.
fn quoted_flow(ip: &[u8]) -> Option<FlowId> {
    let outer = ip.first_chunk::<20>()?;
    let start = usize::from(outer[0] & 15) * 4 + 8;
    let end = usize::from(u16::from_be_bytes([outer[2], outer[3]]));
    let quote = ip.get(start..end)?;
    let header = quote.first_chunk::<20>()?;
    if !matches!(header[0], 0x45..=0x4f) || header[6] & 0x1f != 0 || header[7] != 0 {
        return None;
    }
    let offset = usize::from(header[0] & 15) * 4;
    let len = usize::from(u16::from_be_bytes([header[2], header[3]]));
    let &[a, b, c, d, e, f, _, _] = quote.get(offset..len.min(quote.len()))?.first_chunk()?;
    let (from, to) = match header[9] {
        6 | 17 => (u16::from_be_bytes([a, b]), u16::from_be_bytes([c, d])),
        1 if matches!(a, 0 | 8) => {
            let id = u16::from_be_bytes([e, f]);
            (id, id)
        }
        _ => return None,
    };
    Some(
        Packet::flow_id_from_parts(address(header, 12), from, address(header, 16), to)
            | u128::from(header[9]),
    )
}

#[derive(Default)]
pub(super) struct Connections {
    pub dns: super::dns::Dns,
    pins: AHashMap<FlowId, Pin>,
    // Only a new connection touches the age index. A new SYN can reuse any tuple.
    oldest: BTreeMap<u64, FlowId>,
    next: u64,
    listener: Option<(u16, mpsc::Sender<Website>)>,
    // Linux sees one listener instead of many sites. Give each connection its own peer.
    sockets: AHashMap<(Ipv4Addr, u16), FlowId>,
    failed: Failures,
}

impl Connections {
    pub fn update(&mut self, exits: &ExitRoutes) {
        for (key, pin) in &mut self.pins {
            pin.connected = exits.connected.binary_search(&pin.node).is_ok()
                && (!key.dst_ip().is_private() || exits.choice(key.dst_ip()).is_some());
            if !pin.connected
                && let Some(split) = &mut pin.split
            {
                // Leave the return address for the reset from Linux.
                split.stop.take();
            }
        }
    }

    /// A new device can receive the same client number.
    pub fn forget(&mut self, client: Ipv4Addr) {
        self.dns.forget(client);
        self.pins.retain(|key, _| key.src_ip() != client);
        self.oldest.retain(|_, key| key.src_ip() != client);
        self.sockets.retain(|(ip, _), _| *ip != client);
    }

    /// Only client packets create pins. A reply must come from exactly the saved exit.
    pub fn route(
        &mut self,
        exits: &ExitRoutes,
        ip: &[u8],
        (kind, from, to): (Kind, u16, u16),
        source: Option<NodeId>,
    ) -> Option<NodeId> {
        let (client, local, server, remote) = if source.is_some() {
            (address(ip, 16), to, address(ip, 12), from)
        } else {
            (address(ip, 12), from, address(ip, 16), to)
        };
        if matches!(kind, Kind::Fragment) {
            return self
                .dns
                .choice(exits, client, server)
                .filter(|&id| source.is_none_or(|s| s == id));
        }
        if matches!(kind, Kind::IcmpError) {
            let quoted = quoted_flow(ip)?;
            // An error sent by the client quotes traffic in the opposite direction.
            let key = if source.is_some() {
                quoted
            } else {
                quoted.reverse()
            };
            if key.src_ip() != client || source.is_none() && key.dst_ip() != server {
                return None;
            }
            let pin = self.pins.get(&key)?;
            return (pin.accepts(source) && !pin.expired(Instant::now())).then_some(pin.node);
        }
        let key = Packet::flow_id_from_parts(client, local, server, remote) | u128::from(ip[9]);
        let now = matches!(kind, Kind::Udp | Kind::Ping | Kind::PingReply).then(Instant::now);
        let mut slot = self.pins.entry(key);
        if let Entry::Occupied(entry) = &mut slot {
            let pin = entry.get_mut();
            let idle = now.is_some_and(|now| pin.expired(now));
            let syn = matches!(kind, Kind::Connect);
            let retry = syn && pin.sequence.is_some() && pin.sequence == sequence(ip);
            if !idle && (!syn || retry) {
                if !pin.accepts(source) {
                    return None;
                }
                if retry
                    && let Some(split) = &pin.split
                    && !split.answered
                {
                    // The stream may have opened, but a firewall can still block the listener.
                    self.sockets.remove(&(client, split.port));
                    pin.split = None;
                    self.failed.remember((server, remote));
                }
                pin.last_active = now;
                return Some(pin.node);
            }
            if let Some(split) = &pin.split {
                self.sockets.remove(&(client, split.port));
            }
            self.oldest.remove(&pin.order);
        }
        let Some(node) = self
            .dns
            .choice(exits, client, server)
            .filter(|_| source.is_none())
        else {
            if let Entry::Occupied(entry) = slot {
                entry.remove();
            }
            return None;
        };
        self.next += 1;
        self.oldest.insert(self.next, key);
        slot.insert_entry(Pin {
            node,
            connected: true,
            last_active: now,
            order: self.next,
            sequence: None,
            split: None,
        });
        if self.oldest.len() > LIMIT
            && let Some((_, old)) = self.oldest.pop_first()
            && let Some(pin) = self.pins.remove(&old)
            && let Some(split) = pin.split
        {
            self.sockets.remove(&(old.src_ip(), split.port));
        }
        Some(node)
    }

    pub fn listen(&mut self, port: u16, requests: mpsc::Sender<Website>) {
        self.listener = Some((port, requests));
    }

    pub fn listener(&self, port: u16) -> bool {
        self.listener.as_ref().is_some_and(|(p, _)| *p == port)
    }

    /// None keeps the packet here. Otherwise it goes to the listener or to the chosen exit.
    pub fn split(
        &mut self,
        ip: &mut gotatun_packet::Packet,
        own: Ipv4Addr,
        exit: NodeId,
        (kind, from, to): (Kind, u16, u16),
    ) -> Option<()> {
        let Some((listener, requests)) = &self.listener else {
            return Some(());
        };
        let client = address(ip, 12);
        let id = Packet::flow_id_from_parts(client, from, address(ip, 16), to);
        let key = id | 6;
        let Some(pin) = self.pins.get_mut(&key) else {
            return Some(());
        };
        if let Some(split) = &pin.split {
            if split.syn.is_some() {
                return None;
            }
            return rewrite_tcp(ip.buf_mut(), 16, own, split.port, *listener);
        }
        if !matches!(kind, Kind::Connect) || pin.sequence.is_some() {
            return Some(());
        }
        pin.sequence = sequence(ip);
        if pin.sequence.is_none() || self.failed.contains((id.dst_ip(), to)) {
            return Some(());
        }
        let order = pin.order;
        let port = (order as u16).max(1);
        if self.sockets.contains_key(&(client, port)) {
            return Some(());
        }
        let (stop, cancel) = oneshot::channel();
        let open = Website {
            id,
            exit,
            port,
            order,
            start: Instant::now(),
            cancel: Some(cancel),
        };
        if requests.try_send(open).is_err() {
            return Some(());
        }
        self.sockets.insert((client, port), id);
        pin.split = Some(Box::new(Split {
            port,
            syn: Some(std::mem::take(ip.buf_mut())),
            answered: false,
            stop: Some(stop),
        }));
        None
    }

    /// A later SYN may already have replaced this opening, even with the same addresses and ports.
    pub fn answer(
        &mut self,
        id: FlowId,
        order: u64,
        code: u8,
        own: Ipv4Addr,
        rules: Option<&Rules>,
    ) -> Option<Packet> {
        let pin = self.pins.get_mut(&(id | 6))?;
        if pin.order != order || !pin.connected {
            return None;
        }
        let split = pin.split.as_mut()?;
        let mut syn = split.syn.take()?;
        // The client's rules may have changed while the SYN waited.
        let allowed = exit_packet(rules, &syn, false).is_some();
        if code == 0 && allowed {
            rewrite_tcp(&mut syn, 16, own, split.port, self.listener.as_ref()?.0)?;
        } else {
            self.sockets.remove(&(id.src_ip(), split.port));
            pin.split = None;
            if !allowed {
                pin.sequence = None;
                return None;
            }
            if matches!(code, DENIED | REFUSED) {
                pin.sequence = None;
                syn = BytesMut::from(&reset(&syn)?[..]);
            } else if code != BUSY {
                self.failed.remember((id.dst_ip(), id.dst_port()));
            }
        }
        let mut packet = Packet::new(syn.len(), PacketBuf::from_bytes_mut(syn));
        packet.envelope = Envelope::Exit(pin.node);
        Some(packet)
    }

    pub fn restore(&mut self, packet: Packet) -> Option<Packet> {
        let peer = packet.flow_id;
        let id = self.sockets.get(&(peer.dst_ip(), peer.dst_port()))?;
        let split = self.pins.get_mut(&(*id | 6))?.split.as_mut()?;
        if !split.answered {
            // A reset before SYN-ACK comes from a firewall at the entry, not the website.
            if split.syn.is_some() || packet.tcp_flags()? & 0x16 != 0x12 {
                return None;
            }
            split.answered = true;
        }
        let envelope = packet.envelope;
        let mut bytes = packet.into_buffer();
        rewrite_tcp(&mut bytes, 12, id.dst_ip(), id.dst_port(), id.src_port())?;
        let mut packet = Packet::new(bytes.len(), PacketBuf::from_bytes_mut(bytes));
        packet.envelope = envelope;
        Some(packet)
    }
}

fn sequence(ip: &[u8]) -> Option<[u8; 4]> {
    ip.get(dns::transport(ip)? + 4..)?.first_chunk().copied()
}

fn rewrite_tcp(ip: &mut [u8], offset: usize, addr: Ipv4Addr, from: u16, to: u16) -> Option<()> {
    let start = dns::transport(ip)?;
    ip[start..start + 2].copy_from_slice(&from.to_be_bytes());
    ip[start + 2..start + 4].copy_from_slice(&to.to_be_bytes());
    dns::rewrite(ip, offset, addr);
    Some(())
}

/// Answer a TCP segment in the client's authenticated session. Never answer a reset.
pub(super) fn reset(ip: &[u8]) -> Option<[u8; 40]> {
    let start = usize::from(ip.first()? & 15) * 4;
    let tcp = ip.get(start.max(20)..)?;
    if tcp.len() < 20 || ip[9] != 6 || tcp[13] & 4 != 0 || ip[6] & 0x3f != 0 || ip[7] != 0 {
        return None;
    }
    let header = usize::from(tcp[12] >> 4) * 4;
    if header < 20 || header > tcp.len() {
        return None;
    }
    let mut reply = [0; 40];
    reply[..10].copy_from_slice(&[0x45, 0, 0, 40, 0, 0, 0, 0, 64, 6]);
    reply[12..16].copy_from_slice(&ip[16..20]);
    reply[16..20].copy_from_slice(&ip[12..16]);
    reply[20..22].copy_from_slice(&tcp[2..4]);
    reply[22..24].copy_from_slice(&tcp[..2]);
    reply[32] = 0x50;
    if tcp[13] & 0x10 != 0 {
        reply[24..28].copy_from_slice(&tcp[8..12]);
        reply[33] = 4;
    } else {
        let seq = u32::from_be_bytes(*tcp[4..].first_chunk()?);
        let len = (tcp.len() - header) as u32 + (tcp[13] & 3).count_ones();
        reply[28..32].copy_from_slice(&seq.wrapping_add(len).to_be_bytes());
        reply[33] = 0x14;
    }
    let header = super::checksum(0, &reply[..20]);
    let body = super::checksum(20 + 6, &reply[12..]);
    reply[10..12].copy_from_slice(&header);
    reply[36..38].copy_from_slice(&body);
    Some(reply)
}

#[cfg(test)]
mod tests {
    use super::super::filter;
    use super::*;
    use nextmini_messages::Destination;
    use std::net::Ipv4Addr;
    use tokio::time::{Duration, advance};

    const CLIENT: [u8; 4] = [100, 96, 128, 1];
    const SERVER: [u8; 4] = [203, 0, 113, 2];

    fn packet(protocol: u8, port: u16, reply: bool) -> [u8; 40] {
        let mut ip = [0; 40];
        ip[0] = 0x45;
        ip[3] = 40;
        ip[9] = protocol;
        let (source, destination, from, to) = if reply {
            (SERVER, CLIENT, 80, port)
        } else {
            (CLIENT, SERVER, port, 80)
        };
        ip[12..16].copy_from_slice(&source);
        ip[16..20].copy_from_slice(&destination);
        ip[20..22].copy_from_slice(&from.to_be_bytes());
        ip[22..24].copy_from_slice(&to.to_be_bytes());
        ip[32] = 0x50;
        ip[33] = 0x10;
        ip
    }

    fn routes(node: usize) -> ExitRoutes {
        ExitRoutes {
            choices: vec![(Destination::INTERNET, Some(node))],
            connected: vec![4, 5],
            ..Default::default()
        }
    }

    fn via(
        flows: &mut Connections,
        node: usize,
        ip: &[u8],
        source: Option<usize>,
    ) -> Option<usize> {
        let segment = filter::exit_packet(None, ip, source.is_some())?;
        flows.route(&routes(node), ip, segment, source)
    }

    fn icmp_error(kind: u8, quoted: &[u8], reply: bool) -> Vec<u8> {
        let mut ip = packet(1, 0, reply)[..28].to_vec();
        if reply {
            ip[12..16].copy_from_slice(&[198, 51, 100, 1]); // A router before the server.
        }
        ip[20..28].fill(0);
        ip[20] = kind;
        ip.extend_from_slice(quoted);
        ip[3] = ip.len() as u8;
        ip
    }

    #[test]
    fn icmp_errors_follow_the_quoted_connection_only_from_its_exit() {
        let mut flows = Connections::default();
        let udp = packet(17, 1234, false);
        let tcp = packet(6, 1234, false);
        let mut ping = packet(1, 0, false);
        ping[20..28].copy_from_slice(&[8, 0, 0, 0, 1, 7, 0, 1]);
        for (request, node) in [(udp, 4), (tcp, 5), (ping, 4)] {
            assert_eq!(via(&mut flows, node, &request, None), Some(node));
        }
        // A router may quote just the IPv4 header and the first eight bytes.
        for (kind, request, node) in [(3, udp, 4), (11, tcp, 5), (12, ping, 4)] {
            let error = icmp_error(kind, &request[..28], true);
            let other = if node == 4 { 5 } else { 4 };
            assert_eq!(via(&mut flows, other, &error, Some(other)), None);
            assert_eq!(via(&mut flows, other, &error, Some(node)), Some(node));
        }
        let mut lost = routes(5);
        lost.connected = vec![5];
        flows.update(&lost);
        assert_eq!(
            via(&mut flows, 5, &icmp_error(3, &udp, true), Some(4)),
            None
        );
    }

    #[tokio::test(start_paused = true)]
    async fn icmp_errors_neither_create_nor_extend_a_connection() {
        let mut flows = Connections::default();
        let udp = packet(17, 1234, false);
        let inbound = icmp_error(11, &udp, true);
        let outbound = icmp_error(3, &packet(17, 1234, true), false);
        assert_eq!(via(&mut flows, 4, &outbound, None), None);
        assert!(flows.pins.is_empty());
        assert_eq!(via(&mut flows, 4, &udp, None), Some(4));
        advance(Duration::from_secs(119)).await;
        assert_eq!(via(&mut flows, 5, &outbound, None), Some(4));
        assert_eq!(via(&mut flows, 5, &inbound, Some(4)), Some(4));
        advance(Duration::from_secs(1)).await;
        assert_eq!(via(&mut flows, 5, &inbound, Some(4)), None);
        assert_eq!(via(&mut flows, 5, &outbound, None), None);
        assert_eq!(via(&mut flows, 5, &udp, None), Some(5));
    }

    #[test]
    fn icmp_errors_require_a_complete_matching_quote_even_with_ip_options() {
        let mut flows = Connections::default();
        let udp = packet(17, 1234, false);
        assert_eq!(via(&mut flows, 4, &udp, None), Some(4));
        let mut quoted = udp[..28].to_vec();
        quoted[0] = 0x46;
        quoted.splice(20..20, [1; 4]);
        for len in 0..quoted.len() {
            let error = icmp_error(3, &quoted[..len], true);
            assert_eq!(via(&mut flows, 4, &error, Some(4)), None);
        }
        let mut error = icmp_error(3, &quoted, true);
        error[0] = 0x46;
        error[3] += 4;
        error.splice(20..20, [1; 4]);
        assert_eq!(via(&mut flows, 4, &error, Some(4)), Some(4));
        for (index, value) in [
            (0, 0x66),
            (0, 0x44),
            (0, 0x4f),
            (3, 31),
            (6, 1),
            (7, 1),
            (15, 2),
            (19, 3),
            (25, 3),
            (27, 1),
        ] {
            let mut bad = error.clone();
            bad[32 + index] = value;
            assert_eq!(via(&mut flows, 4, &bad, Some(4)), None, "byte {index}");
        }
        error[19] += 1; // An error addressed to a different client.
        assert_eq!(via(&mut flows, 4, &error, Some(4)), None);
    }

    #[test]
    fn tcp_stays_with_its_first_exit_and_a_new_syn_replaces_it() {
        let mut flows = Connections::default();
        let mut tcp = packet(6, 1234, false);
        let mut reply = packet(6, 1234, true);
        assert_eq!(via(&mut flows, 4, &reply, Some(4)), None);
        assert_eq!(via(&mut flows, 4, &tcp, None), Some(4));
        assert_eq!(via(&mut flows, 5, &tcp, None), Some(4));
        for change in [15, 19, 21, 23] {
            let mut other = tcp;
            other[change] += 1;
            assert_eq!(via(&mut flows, 5, &other, None), Some(5));
        }
        assert_eq!(via(&mut flows, 5, &packet(17, 1234, false), None), Some(5));
        assert_eq!(via(&mut flows, 5, &reply, Some(5)), None);
        reply[33] = 0x12; // SYN, ACK
        assert_eq!(via(&mut flows, 5, &reply, Some(4)), Some(4));
        tcp[33] = 0xc2; // SYN, ECE, CWR
        assert_eq!(via(&mut flows, 5, &tcp, None), Some(5));
        assert_eq!(via(&mut flows, 4, &reply, Some(4)), None);
        assert_eq!(via(&mut flows, 4, &reply, Some(5)), Some(5));
    }

    #[tokio::test(start_paused = true)]
    async fn udp_expires_after_two_minutes_since_the_last_valid_packet_in_either_direction() {
        let mut flows = Connections::default();
        let udp = packet(17, 53, false);
        let reply = packet(17, 53, true);
        assert_eq!(via(&mut flows, 4, &udp, None), Some(4));
        advance(Duration::from_secs(119)).await;
        assert_eq!(via(&mut flows, 5, &reply, Some(4)), Some(4));
        advance(Duration::from_secs(119)).await;
        assert_eq!(via(&mut flows, 5, &udp, None), Some(4));
        advance(Duration::from_secs(119)).await;
        assert_eq!(via(&mut flows, 5, &reply, Some(5)), None);
        advance(Duration::from_secs(1)).await;
        assert_eq!(via(&mut flows, 5, &reply, Some(4)), None);
        assert_eq!(via(&mut flows, 5, &udp, None), Some(5));
        assert_eq!(via(&mut flows, 5, &reply, Some(5)), Some(5));
    }

    fn ping(id: u8, seq: u8, reply: bool) -> [u8; 40] {
        let mut ip = packet(1, 0, reply);
        ip[20..28].copy_from_slice(&[if reply { 0 } else { 8 }, 0, 0, seq, 0, id, 0, seq]);
        ip
    }

    #[tokio::test(start_paused = true)]
    async fn a_reused_ping_identifier_expires_two_minutes_after_the_last_request_or_reply() {
        let mut flows = Connections::default();
        let request = ping(1, 1, false);
        let reply = ping(1, 1, true);
        assert_eq!(via(&mut flows, 4, &request, None), Some(4));
        advance(Duration::from_secs(119)).await;
        assert_eq!(via(&mut flows, 5, &reply, Some(4)), Some(4));
        advance(Duration::from_secs(1)).await;
        assert_eq!(via(&mut flows, 5, &reply, Some(4)), Some(4));
        advance(Duration::from_secs(120)).await;
        assert_eq!(via(&mut flows, 5, &reply, Some(4)), None);
        assert_eq!(via(&mut flows, 5, &request, None), Some(5));

        let mut lost = routes(4);
        lost.connected = vec![4];
        flows.update(&lost);
        advance(Duration::from_secs(119)).await;
        assert_eq!(via(&mut flows, 4, &request, None), None);
        advance(Duration::from_secs(1)).await;
        assert_eq!(via(&mut flows, 4, &request, None), Some(4));
    }

    #[test]
    fn pings_use_the_identifier_and_later_fragments_take_the_current_route() {
        let mut flows = Connections::default();
        assert_eq!(via(&mut flows, 4, &ping(7, 1, false), None), Some(4));
        assert_eq!(via(&mut flows, 5, &ping(7, 2, false), None), Some(4));
        assert_eq!(via(&mut flows, 5, &ping(8, 1, false), None), Some(5));
        assert_eq!(via(&mut flows, 5, &ping(7, 2, true), Some(4)), Some(4));
        assert_eq!(via(&mut flows, 5, &ping(7, 2, true), Some(5)), None);
        let mut fragment = packet(17, 123, false);
        fragment[6] = 0x20;
        assert_eq!(via(&mut flows, 4, &fragment, None), Some(4));
        fragment[7] = 10;
        assert_eq!(via(&mut flows, 5, &fragment, None), Some(5));
        fragment[7] = 0;
        assert_eq!(via(&mut flows, 5, &fragment, None), Some(4));
    }

    #[test]
    fn a_lost_exit_cannot_answer_or_be_replaced_on_an_open_connection() {
        let mut flows = Connections::default();
        let tcp = packet(6, 1234, false);
        let reply = packet(6, 1234, true);
        assert_eq!(via(&mut flows, 4, &tcp, None), Some(4));
        let mut new = routes(5);
        new.connected = vec![5];
        flows.update(&new);
        assert_eq!(via(&mut flows, 5, &tcp, None), None);
        assert_eq!(via(&mut flows, 5, &reply, Some(4)), None);
        assert_eq!(via(&mut flows, 5, &reply, Some(5)), None);
        flows.update(&routes(5));
        assert_eq!(via(&mut flows, 5, &tcp, None), Some(4));
        flows.forget(Ipv4Addr::from(CLIENT));
        assert_eq!(via(&mut flows, 5, &reply, Some(4)), None);
        assert_eq!(via(&mut flows, 5, &tcp, None), Some(5));
    }

    #[test]
    fn the_oldest_of_65536_connections_is_forgotten_and_chosen_again() {
        let mut flows = Connections::default();
        for port in 0..=u16::MAX {
            assert_eq!(via(&mut flows, 4, &packet(6, port, false), None), Some(4));
        }
        assert_eq!(flows.pins.len(), 65536);
        let first = packet(6, 0, false);
        assert_eq!(via(&mut flows, 5, &first, None), Some(4));
        assert_eq!(via(&mut flows, 5, &packet(17, 7, false), None), Some(5));
        assert_eq!(flows.pins.len(), 65536);
        assert_eq!(via(&mut flows, 5, &packet(6, 0, true), Some(4)), None);
        assert_eq!(via(&mut flows, 5, &packet(6, 1, false), None), Some(4));
        assert_eq!(via(&mut flows, 5, &first, None), Some(5));
        assert_eq!(via(&mut flows, 4, &first, None), Some(5));
        assert_eq!(flows.pins.len(), 65536);
    }

    #[test]
    fn resets_acknowledge_a_syn_or_use_the_ack_of_an_established_connection() {
        let mut ip = packet(6, 1234, false);
        ip[33] = 2;
        ip[24..28].copy_from_slice(&u32::MAX.to_be_bytes());
        let reply = reset(&ip).unwrap();
        assert_eq!(&reply[12..20], &[203, 0, 113, 2, 100, 96, 128, 1]);
        assert_eq!(&reply[20..24], &[0, 80, 4, 210]);
        assert_eq!(&reply[28..34], &[0, 0, 0, 0, 0x50, 0x14]);
        let sum = |bytes: &[u8]| {
            bytes
                .as_chunks::<2>()
                .0
                .iter()
                .map(|&b| u32::from(u16::from_be_bytes(b)))
                .sum::<u32>()
        };
        assert_eq!(sum(&reply[..20]) % 65535, 0);
        assert_eq!((sum(&reply[12..]) + 26) % 65535, 0);
        ip[33] = 0x18;
        ip[28..32].copy_from_slice(&[4, 3, 2, 1]);
        let reply = reset(&ip).unwrap();
        assert_eq!(&reply[24..28], &[4, 3, 2, 1]);
        assert_eq!(reply[33], 4);
        for n in 0..40 {
            assert!(reset(&ip[..n]).is_none());
        }
        for (index, byte) in [(33, 4), (32, 0), (32, 0xf0), (7, 10), (9, 17)] {
            let mut bad = ip;
            bad[index] = byte;
            assert!(reset(&bad).is_none());
        }
    }
}
