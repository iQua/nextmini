//! Only the WireGuard task sees both directions of every client connection.
use std::collections::{BTreeMap, hash_map::Entry};
use std::net::Ipv4Addr;
use std::time::Duration;

use ahash::AHashMap;
use nextmini_messages::ExitRoutes;
use tokio::time::Instant;

use super::filter::{Kind, address};
use crate::node::packet::Packet;
use crate::node::{FlowId, FlowIdExt, NodeId};

const LIMIT: usize = 65_536;
const UDP_IDLE: Duration = Duration::from_secs(120);

struct Pin {
    node: NodeId,
    connected: bool,
    last_udp: Option<Instant>,
    order: u64,
}

#[derive(Default)]
pub(super) struct Connections {
    pins: AHashMap<FlowId, Pin>,
    // Only a new connection touches the age index. A new SYN can reuse any tuple.
    oldest: BTreeMap<u64, FlowId>,
    next: u64,
}

impl Connections {
    pub fn update(&mut self, exits: &ExitRoutes) {
        for (key, pin) in &mut self.pins {
            pin.connected = exits.connected.binary_search(&pin.node).is_ok()
                && (!key.dst_ip().is_private() || exits.choice(key.dst_ip()).is_some());
        }
    }

    /// A new device can receive the same client number.
    pub fn forget(&mut self, client: Ipv4Addr) {
        self.pins.retain(|key, _| key.src_ip() != client);
        self.oldest.retain(|_, key| key.src_ip() != client);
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
            return exits
                .choice(server)
                .filter(|&id| source.is_none_or(|s| s == id));
        }
        let key = Packet::flow_id_from_parts(client, local, server, remote) | u128::from(ip[9]);
        let now = matches!(kind, Kind::Udp).then(Instant::now);
        let mut slot = self.pins.entry(key);
        if let Entry::Occupied(entry) = &mut slot {
            let pin = entry.get_mut();
            let idle = now
                .zip(pin.last_udp)
                .is_some_and(|(now, last)| now - last >= UDP_IDLE);
            if !idle && !matches!(kind, Kind::Connect) {
                if !pin.connected || source.is_some_and(|id| id != pin.node) {
                    return None;
                }
                pin.last_udp = now;
                return Some(pin.node);
            }
            self.oldest.remove(&pin.order);
        }
        let Some(node) = exits.choice(server).filter(|_| source.is_none()) else {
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
            last_udp: now,
            order: self.next,
        });
        if self.oldest.len() > LIMIT
            && let Some((_, old)) = self.oldest.pop_first()
        {
            self.pins.remove(&old);
        }
        Some(node)
    }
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

    #[test]
    fn pings_use_the_identifier_and_later_fragments_take_the_current_route() {
        let mut flows = Connections::default();
        let ping = |id, seq, reply| {
            let mut ip = packet(1, 0, reply);
            ip[20..28].copy_from_slice(&[if reply { 0 } else { 8 }, 0, 0, seq, 0, id, 0, seq]);
            ip
        };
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
