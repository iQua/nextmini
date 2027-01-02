//! The entry forwards DNS in the client's tunnel. A UDP port can carry
//! simultaneous questions to different exits, so a connection pin won't do.
use std::collections::BTreeMap;
use std::hash::Hash;
use std::net::Ipv4Addr;
use std::time::Duration;

use ahash::AHashMap;
use nextmini_messages::{Destination, ExitRoutes};
use tokio::time::Instant;

use super::{checksum, filter::address};
use crate::node::NodeId;

fn word(data: &[u8], pos: usize) -> Option<u16> {
    Some(u16::from_be_bytes(*data.get(pos..)?.first_chunk()?))
}

/// Read a name, optionally keeping its labels. Pointers must go back, and
/// the expanded wire name including its root must fit in 255 bytes.
fn name(data: &[u8], pos: &mut usize, mut out: Option<&mut String>) -> Option<()> {
    let mut i = *pos;
    let mut remaining = 254usize;
    let mut end = None;
    for _ in 0..=255 {
        let size = usize::from(*data.get(i)?);
        if size >= 192 {
            let target = usize::from(word(data, i)? & 0x3fff);
            if !(12..i).contains(&target) {
                return None;
            }
            end.get_or_insert(i + 2);
            i = target;
            continue;
        }
        if size > 63 {
            return None;
        }
        i += 1;
        if size == 0 {
            *pos = end.unwrap_or(i);
            return Some(());
        }
        remaining = remaining.checked_sub(1 + size)?;
        let label = data.get(i..i + size)?;
        if let Some(text) = &mut out {
            if !label.is_ascii() || label.contains(&b'.') {
                return None;
            }
            if !text.is_empty() {
                text.push('.');
            }
            text.push_str(std::str::from_utf8(label).ok()?);
        }
        i += size;
    }
    None
}

fn question(data: &[u8]) -> Option<(String, u16, usize)> {
    if word(data, 4)? != 1 {
        return None;
    }
    let mut text = String::new();
    let mut pos = 12;
    name(data, &mut pos, Some(&mut text))?;
    text.make_ascii_lowercase();
    let kind = word(data, pos)?;
    (kind != 0 && word(data, pos + 2)? == 1).then_some((text, kind, pos + 4))
}

fn read_query(data: &mut [u8]) -> Option<(String, u16)> {
    let (name, kind, end) = question(data)?;
    // Standard query, with RD, AD or CD. Only one optional OPT record.
    if word(data, 2)? & !0x0130 != 0 || data[6..10] != [0; 4] {
        return None;
    }
    match word(data, 10)? {
        0 if data.len() == end => {}
        1 if data.get(end..end + 3)? == [0, 0, 41]
            && end + 11 + usize::from(word(data, end + 9)?) == data.len() =>
        {
            let mut options = &data[end + 11..];
            while !options.is_empty() {
                options = options.get(4 + usize::from(word(options, 2)?)..)?;
            }
            let limit = word(data, end + 3)?.min(1232);
            data[end + 3..end + 5].copy_from_slice(&limit.to_be_bytes());
        }
        _ => return None,
    }
    Some((name, kind))
}

fn record<'a>(data: &'a [u8], pos: &mut usize) -> Option<(&'a [u8], &'a [u8])> {
    name(data, pos, None)?;
    let header = data.get(*pos..*pos + 10)?;
    *pos += 10;
    let len = usize::from(word(header, 8)?);
    let body = data.get(*pos..*pos + len)?;
    *pos += len;
    Some((header, body))
}

fn answers(data: &[u8], expected: &str, kind: u16) -> Option<Vec<(Ipv4Addr, u32)>> {
    let (text, ty, mut pos) = question(data)?;
    if data[2] & 0xf8 != 0x80 || text != expected || ty != kind {
        return None;
    }
    let mut result = Vec::new();
    if data[3] & 15 != 0 {
        return Some(result);
    }
    // All A records in the answer belong to the question, even across CNAMEs.
    for _ in 0..word(data, 6)? {
        let Some((header, body)) = record(data, &mut pos) else {
            if data[2] & 2 != 0 {
                break; // TC can leave a final record incomplete.
            }
            return None;
        };
        if header[..4] == [0, 1, 0, 1] {
            let ip = Ipv4Addr::from(<[u8; 4]>::try_from(body).ok()?);
            let ttl = u32::from_be_bytes(header[4..8].try_into().ok()?);
            result.push((ip, ttl));
        }
    }
    Some(result)
}

struct Record<V> {
    order: u64,
    expires: Instant,
    value: V,
}

/// Bound the age index as well as the contents, including on repeated lookups.
struct Memory<K, V> {
    map: AHashMap<(Ipv4Addr, K), Record<V>>,
    oldest: BTreeMap<u64, (Ipv4Addr, K)>,
    next: u64,
}

impl<K, V> Default for Memory<K, V> {
    fn default() -> Self {
        Self {
            map: AHashMap::new(),
            oldest: BTreeMap::new(),
            next: 0,
        }
    }
}

impl<K: Copy + Eq + Hash, V> Memory<K, V> {
    fn get(&self, client: Ipv4Addr, key: K) -> Option<&Record<V>> {
        self.map
            .get(&(client, key))
            .filter(|v| Instant::now() < v.expires)
    }

    fn remove(&mut self, client: Ipv4Addr, key: K) {
        if let Some(old) = self.map.remove(&(client, key)) {
            self.oldest.remove(&old.order);
        }
    }

    fn insert(&mut self, client: Ipv4Addr, key: K, value: V, seconds: u32) {
        self.remove(client, key);
        self.next += 1;
        let expires = Instant::now() + Duration::from_secs(seconds.into());
        self.map.insert(
            (client, key),
            Record {
                order: self.next,
                expires,
                value,
            },
        );
        self.oldest.insert(self.next, (client, key));
        if self.map.len() > 65_536
            && let Some((_, old)) = self.oldest.pop_first()
        {
            self.map.remove(&old);
        }
    }

    fn forget(&mut self, client: Ipv4Addr) {
        self.map.retain(|&(ip, _), _| ip != client);
        self.oldest.retain(|_, (ip, _)| *ip != client);
    }
}

struct Question {
    name: String,
    kind: u16,
    exit: NodeId,
}

#[derive(Default)]
pub(super) struct Dns {
    pending: Memory<(u16, u16), Question>,
    names: Memory<Ipv4Addr, (u64, String)>,
    truncated: Memory<(), ()>,
    tcp: Memory<u16, NodeId>,
}

#[derive(Debug, PartialEq)]
pub(super) enum Action {
    Forward(NodeId),
    Reply,
    Reset,
}

pub(super) fn is_query(ip: &[u8]) -> bool {
    matches!(ip.get(9), Some(6 | 17)) && word(ip, usize::from(ip[0] & 15) * 4 + 2) == Some(53)
}

pub(super) fn transport(ip: &[u8]) -> Option<usize> {
    let start = usize::from(ip.first()? & 15) * 4;
    if ip[0] >> 4 != 4
        || start < 20
        || ip.len() != usize::from(word(ip, 2)?)
        || word(ip, 6)? & 0x3fff != 0
    {
        return None;
    }
    let body = ip.get(start..)?;
    match ip[9] {
        17 if body.len() >= 8 && usize::from(word(body, 4)?) == body.len() => Some(start),
        6 if (20..=body.len()).contains(&(usize::from(body.get(12)? >> 4) * 4)) => Some(start),
        _ => None,
    }
}

/// Called only on a complete datagram. The pseudo-header excludes IPv4 options.
pub(super) fn rewrite(ip: &mut [u8], offset: usize, address: Ipv4Addr) {
    let start = usize::from(ip[0] & 15) * 4;
    ip[offset..offset + 4].copy_from_slice(&address.octets());
    ip[10..12].fill(0);
    let sum = checksum(0, &ip[..start]);
    ip[10..12].copy_from_slice(&sum);
    let pseudo = u32::from(!u16::from_be_bytes(checksum(0, &ip[12..20])))
        + u32::from(ip[9])
        + (ip.len() - start) as u32;
    let field = start + if ip[9] == 17 { 6 } else { 16 };
    ip[field..field + 2].fill(0);
    let sum = checksum(pseudo, &ip[start..]);
    let zero_udp = ip[9] == 17 && sum == [0, 0];
    ip[field..field + 2].copy_from_slice(if zero_udp { &[255, 255] } else { &sum });
}

impl Dns {
    pub fn choice(&self, exits: &ExitRoutes, client: Ipv4Addr, server: Ipv4Addr) -> Option<NodeId> {
        match self.names.get(client, server) {
            Some(record) => exits.named_choice(server, &record.value.1),
            None => exits.choice(server),
        }
    }

    pub fn forget(&mut self, client: Ipv4Addr) {
        self.pending.forget(client);
        self.names.forget(client);
        self.truncated.remove(client, ());
        self.tcp.forget(client);
    }

    pub fn query(&mut self, exits: &ExitRoutes, ip: &mut [u8]) -> Option<Action> {
        let resolver = exits.dns.as_ref()?.resolver;
        let start = transport(ip)?;
        let client = address(ip, 12);
        let port = word(ip, start)?;
        if ip[9] == 6 {
            // Only name rules need this check. We don't read TCP answers, so a
            // retry after SERVFAIL could silently send the next connection
            // through the exit for its address range.
            if ip[start + 13] & 0x12 == 2 {
                self.tcp.remove(client, port);
                if (exits.names().is_empty() || self.truncated.get(client, ()).is_some())
                    && let Some(node) = exits.choice(resolver)
                {
                    self.tcp.insert(client, port, node, 120);
                }
            }
            let Some(pin) = self.tcp.get(client, port) else {
                return Some(Action::Reset);
            };
            if exits.connected.binary_search(&pin.value).is_err() {
                return Some(Action::Reset);
            }
            rewrite(ip, 16, resolver);
            return Some(Action::Forward(pin.value));
        }
        let key = (port, word(ip, start + 8)?);
        let (name, kind) = read_query(&mut ip[start + 8..])?;
        let rcode = if kind == 28 || (kind == 65 && !exits.names().is_empty()) {
            // Empty AAAA and HTTPS replies keep browsers on the A records we learn.
            0 // NOERROR
        } else if let Some(exit) = exits.resolver_choice(&name) {
            self.pending
                .insert(client, key, Question { name, kind, exit }, 30);
            rewrite(ip, 16, resolver);
            return Some(Action::Forward(exit));
        } else {
            self.truncated.remove(client, ());
            2 // SERVFAIL
        };
        self.pending.remove(client, key);
        let entry = address(ip, 16);
        ip[16..20].copy_from_slice(&client.octets());
        ip[start..start + 4].rotate_left(2);
        ip[start + 10] |= 0x80;
        ip[start + 11] = 0x80 | (ip[start + 11] & 0x10) | rcode;
        rewrite(ip, 12, entry);
        Some(Action::Reply)
    }

    pub fn answer(&mut self, source: NodeId, ip: &[u8]) -> bool {
        let Some(start) = transport(ip) else {
            return false;
        };
        let client = address(ip, 16);
        if ip[9] == 6 {
            return ip[start + 13] & 0x12 != 2
                && word(ip, start + 2)
                    .and_then(|port| self.tcp.get(client, port))
                    .is_some_and(|pin| pin.value == source);
        }
        let Some(key) = word(ip, start + 2).zip(word(ip, start + 8)) else {
            return false;
        };
        let Some(q) = self.pending.get(client, key) else {
            return false;
        };
        if q.value.exit != source {
            return false;
        }
        let Some(records) = answers(&ip[start + 8..], &q.value.name, q.value.kind) else {
            return false;
        };
        if ip[start + 10] & 2 != 0 {
            self.truncated.insert(client, (), (), 5);
        }
        for (ip, ttl) in records {
            if Destination::INTERNET.contains(ip)
                && self
                    .names
                    .get(client, ip)
                    .is_none_or(|old| old.value.0 <= q.order)
            {
                self.names
                    .insert(client, ip, (q.order, q.value.name.clone()), ttl.max(300));
            }
        }
        self.pending.remove(client, key);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nextmini_messages::{Destination, ExitDns};
    use tokio::time::advance;

    const CLIENT: Ipv4Addr = Ipv4Addr::new(100, 96, 128, 1);
    const OTHER: Ipv4Addr = Ipv4Addr::new(100, 96, 128, 2);
    const ENTRY: Ipv4Addr = Ipv4Addr::new(100, 96, 0, 1);
    const RESOLVER: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 53);
    const SITE: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 2);
    const Q: &[u8] = b"\x03WwW\x07Example\x03Org\0";
    const ALT: &[u8] = b"\x05other\x04test\0";

    fn routes() -> ExitRoutes {
        ExitRoutes {
            choices: vec![(Destination::INTERNET, Some(4))],
            connected: vec![4, 5],
            dns: Some(ExitDns {
                resolver: RESOLVER,
                names: vec![("example.org".into(), Some(5))],
            }),
            ..Default::default()
        }
    }

    fn query(id: u16, name: &[u8], kind: u16) -> Vec<u8> {
        let mut msg = vec![0, 0, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0];
        msg[..2].copy_from_slice(&id.to_be_bytes());
        msg.extend(name);
        msg.extend(kind.to_be_bytes());
        msg.extend([0, 1]);
        msg
    }

    fn datagram(client: Ipv4Addr, msg: &[u8]) -> Vec<u8> {
        let mut ip = vec![0; 28];
        ip[0] = 0x45;
        ip[8] = 64;
        ip[9] = 17;
        ip[2..4].copy_from_slice(&(28 + msg.len() as u16).to_be_bytes());
        ip[24..26].copy_from_slice(&(8 + msg.len() as u16).to_be_bytes());
        let (src, dst, from, to) = if msg[2] & 128 == 0 {
            (client, ENTRY, 53001u16, 53u16)
        } else {
            (RESOLVER, client, 53, 53001)
        };
        ip[12..16].copy_from_slice(&src.octets());
        ip[16..20].copy_from_slice(&dst.octets());
        ip[20..22].copy_from_slice(&from.to_be_bytes());
        ip[22..24].copy_from_slice(&to.to_be_bytes());
        ip.extend(msg);
        ip
    }

    fn record(msg: &mut Vec<u8>, owner: &[u8], kind: u16, ttl: u32, data: &[u8]) {
        msg[2] |= 128;
        msg[7] += 1;
        msg.extend(owner);
        msg.extend(kind.to_be_bytes());
        msg.extend([0, 1]);
        msg.extend(ttl.to_be_bytes());
        msg.extend((data.len() as u16).to_be_bytes());
        msg.extend(data);
    }

    fn reply(id: u16, name: &[u8], ttl: u32) -> Vec<u8> {
        let mut msg = query(id, name, 1);
        record(&mut msg, &[0xc0, 12], 1, ttl, &SITE.octets());
        msg
    }

    // Independent one's-complement sum, with a zero byte after an odd length.
    fn checksums(ip: &[u8]) {
        let end = usize::from(ip[0] & 15) * 4;
        let sum = |data: &[u8]| {
            data.chunks(2)
                .map(|b| 256 * u64::from(b[0]) + u64::from(*b.get(1).unwrap_or(&0)))
                .sum::<u64>()
        };
        assert_eq!(sum(&ip[..end]) % 65535, 0);
        let extra = ip[9] as u64 + (ip.len() - end) as u64;
        assert_eq!((sum(&ip[12..20]) + sum(&ip[end..]) + extra) % 65535, 0);
        if ip[9] == 17 {
            assert_ne!(&ip[end + 6..end + 8], [0, 0]);
        }
    }

    #[test]
    fn questions_preserve_type_case_and_small_edns_limits() {
        for kind in [1, 2, 12, 16, 28, 33, 65, 255] {
            for limit in [512u16, 1232, 4096, 65535] {
                let mut q = query(7, Q, kind);
                q[11] = 1;
                let pos = q.len() + 3;
                q.extend([0, 0, 41]);
                q.extend(limit.to_be_bytes());
                q.extend([0, 0, 128, 0, 0, 4, 0, 12, 0, 0]);
                let mut expected = q.clone();
                expected[pos..pos + 2].copy_from_slice(&limit.min(1232).to_be_bytes());
                assert_eq!(read_query(&mut q), Some(("www.example.org".into(), kind)));
                assert_eq!(q, expected);
                for n in 0..q.len() {
                    assert!(read_query(&mut q[..n]).is_none(), "{n}");
                }
            }
        }
    }

    #[test]
    fn a_query_needs_one_complete_question_and_bounded_labels() {
        for (index, byte) in [
            (2, 128),
            (2, 8),
            (2, 2),
            (3, 1),
            (5, 0),
            (5, 2),
            (7, 1),
            (9, 1),
            (11, 1),
            (12, 64),
            (12, 128),
            (14, b'.'),
        ] {
            let mut q = query(1, Q, 1);
            q[index] = byte;
            assert!(read_query(&mut q).is_none(), "{index} {byte}");
        }
        for name in [
            &[0xc0, 12][..],
            &[0xc0, 1],
            &[1, b'a', 0xc0, 12],
            &[0xc0, 14, 0],
            &[0xff, 0xff],
        ] {
            assert!(read_query(&mut query(1, name, 1)).is_none());
        }
        let mut long = [b"\x3f".as_slice(), &[b'a'; 63]].concat().repeat(4);
        long.push(0);
        assert!(read_query(&mut query(1, &long, 1)).is_none());
        let mut q = query(1, Q, 1);
        *q.last_mut().unwrap() = 3;
        assert!(read_query(&mut q).is_none());
        let mut q = query(1, Q, 1);
        q.push(0);
        assert!(read_query(&mut q).is_none());
    }

    #[test]
    fn answers_follow_pointers_and_keep_complete_a_records_across_aliases_and_truncation() {
        let mut msg = query(1, Q, 1);
        let alias = msg.len() as u8 + 12;
        record(&mut msg, &[0xc0, 12], 5, 30, ALT);
        record(&mut msg, &[0xc0, alias], 1, 0, &SITE.octets());
        record(&mut msg, &[0xc0, alias], 28, 10, &[7; 16]);
        record(&mut msg, &[0xc0, alias], 1, 600, &RESOLVER.octets());
        let expected = vec![(SITE, 0), (RESOLVER, 600)];
        assert_eq!(answers(&msg, "www.example.org", 1), Some(expected.clone()));
        assert!(answers(&msg, "wrong.name", 1).is_none());
        assert!(answers(&msg, "www.example.org", 16).is_none());
        for n in 0..msg.len() {
            assert!(answers(&msg[..n], "www.example.org", 1).is_none(), "{n}");
        }
        msg[2] |= 2;
        assert_eq!(answers(&msg, "www.example.org", 1), Some(expected));
        msg.pop();
        assert_eq!(answers(&msg, "www.example.org", 1), Some(vec![(SITE, 0)]));
        msg[2] &= !2;
        msg[7] -= 1;
        msg[11] = 1;
        msg.push(53);
        assert_eq!(answers(&msg, "www.example.org", 1), Some(vec![(SITE, 0)]));
    }

    #[test]
    fn answers_cannot_loop_or_use_records_with_false_lengths() {
        let ok = reply(2, Q, 99);
        let start = query(2, Q, 1).len();
        for (index, byte) in [
            (2, 1),
            (5, 2),
            (7, 2),
            (start + 1, start as u8),
            (start + 1, 255),
            (start + 10, 255),
            (start + 11, 3),
        ] {
            let mut bad = ok.clone();
            bad[index] = byte;
            assert!(
                answers(&bad, "www.example.org", 1).is_none(),
                "{index} {byte}"
            );
        }
        let mut bad = query(2, Q, 1);
        record(
            &mut bad,
            &[1, b'x', 0xc0, start as u8],
            1,
            10,
            &SITE.octets(),
        );
        assert!(answers(&bad, "www.example.org", 1).is_none());
        let mut error = ok;
        error[3] = 3;
        assert_eq!(answers(&error, "www.example.org", 1), Some(vec![]));
    }

    #[test]
    fn questions_with_different_ids_share_a_port_but_only_the_asked_exit_can_answer() {
        let mut dns = Dns::default();
        let mut one = datagram(CLIENT, &query(7, Q, 1));
        let mut two = datagram(CLIENT, &query(8, ALT, 1));
        assert_eq!(dns.query(&routes(), &mut one), Some(Action::Forward(5)));
        assert_eq!(dns.query(&routes(), &mut two), Some(Action::Forward(4)));
        for ip in [&one, &two] {
            assert_eq!(address(ip, 16), RESOLVER);
            assert_eq!(address(ip, 12), CLIENT);
            checksums(ip);
        }
        let mut response = datagram(CLIENT, &reply(7, Q, 1));
        assert!(!dns.answer(4, &response));
        assert!(!dns.answer(5, &datagram(OTHER, &reply(7, Q, 1))));
        assert!(!dns.answer(5, &datagram(CLIENT, &reply(7, ALT, 1))));
        assert!(!dns.answer(5, &datagram(CLIENT, &reply(8, ALT, 1))));
        assert!(dns.answer(4, &datagram(CLIENT, &reply(8, ALT, 1))));
        assert!(dns.answer(5, &response));
        assert!(!dns.answer(5, &response));
        // A delayed answer to the earlier lookup cannot undo a later lookup.
        assert_eq!(dns.names.get(CLIENT, SITE).unwrap().value.1, "other.test");
        assert!(dns.names.get(OTHER, SITE).is_none());
        rewrite(&mut response, 12, ENTRY);
        checksums(&response);
        assert_eq!(address(&response, 12), ENTRY);
        assert_eq!(address(&response, 16), CLIENT);
    }

    #[test]
    fn invalid_edns_option_lengths_and_multiple_questions_are_dropped() {
        let mut q = query(3, Q, 1);
        q[11] = 1;
        q.extend([0, 0, 41, 16, 0, 0, 0, 0, 0, 0, 4, 0, 12, 0, 1]);
        assert!(read_query(&mut q).is_none());
        let mut q = query(3, Q, 1);
        q[5] = 2;
        q.extend(&query(3, ALT, 1)[12..]);
        assert!(read_query(&mut q).is_none());
    }

    #[test]
    fn answers_need_the_right_port_and_outstanding_questions_leave_with_the_client() {
        let mut dns = Dns::default();
        let mut q = datagram(CLIENT, &query(1, Q, 1));
        assert_eq!(dns.query(&routes(), &mut q), Some(Action::Forward(5)));
        let mut response = datagram(CLIENT, &reply(1, Q, 42));
        response[23] += 1;
        assert!(!dns.answer(5, &response));
        dns.forget(CLIENT);
        response[23] -= 1;
        assert!(!dns.answer(5, &response));
        assert!(dns.pending.oldest.is_empty() && dns.pending.map.is_empty());
    }

    #[test]
    fn rewrites_skip_ipv4_options_and_encode_a_zero_udp_checksum_as_all_ones() {
        let mut ip = datagram(CLIENT, &query(7, Q, 1));
        ip.splice(20..20, [1, 1, 1, 0]);
        ip[0] = 0x46;
        ip[3] += 4;
        rewrite(&mut ip, 16, RESOLVER);
        checksums(&ip);
        let sum = word(&ip, 30).unwrap();
        ip[32..34].copy_from_slice(&sum.wrapping_add(7).to_be_bytes());
        rewrite(&mut ip, 16, RESOLVER);
        assert_eq!(word(&ip, 30), Some(65535));
        checksums(&ip);
    }

    #[test]
    fn bad_lengths_and_fragments_never_open_questions() {
        let mut dns = Dns::default();
        let ip = datagram(CLIENT, &query(7, Q, 1));
        for len in 0..ip.len() {
            assert_eq!(dns.query(&routes(), &mut ip[..len].to_vec()), None);
        }
        for (index, byte) in [
            (0, 0x44),
            (0, 0x4f),
            (2, 1),
            (6, 32),
            (7, 1),
            (24, 255),
            (25, 0),
        ] {
            let mut bad = ip.clone();
            bad[index] = byte;
            assert_eq!(dns.query(&routes(), &mut bad), None, "{index}");
        }
        assert!(dns.pending.map.is_empty());
    }

    #[test]
    fn aaaa_and_https_get_empty_replies_even_when_the_named_exit_is_lost() {
        let mut dns = Dns::default();
        let mut exits = routes();
        for (exit, kind, rcode) in [
            (Some(5), 28, 0),
            (Some(5), 65, 0),
            (None, 28, 0),
            (None, 65, 0),
            (None, 1, 2),
            (None, 16, 2),
        ] {
            exits.dns.as_mut().unwrap().names[0].1 = exit;
            let mut ip = datagram(CLIENT, &query(7, Q, kind));
            assert_eq!(dns.query(&exits, &mut ip), Some(Action::Reply));
            assert!(dns.pending.map.is_empty());
            assert_eq!(address(&ip, 12), ENTRY);
            assert_eq!(address(&ip, 16), CLIENT);
            assert_eq!(&ip[20..24], [0, 53, 207, 9]);
            assert_eq!(
                &ip[28..40],
                [0, 7, 129, 128 | rcode, 0, 1, 0, 0, 0, 0, 0, 0]
            );
            checksums(&ip);
        }
    }

    #[test]
    fn a_private_resolver_always_uses_its_range_and_private_answers_do_not_teach_names() {
        let mut exits = routes();
        let private = Ipv4Addr::new(10, 20, 0, 1);
        exits.dns.as_mut().unwrap().resolver = private;
        exits
            .choices
            .push(("10.20.0.0/16".parse().unwrap(), Some(4)));
        let mut dns = Dns::default();
        let mut q = datagram(CLIENT, &query(7, Q, 1));
        assert_eq!(dns.query(&exits, &mut q), Some(Action::Forward(4)));
        assert_eq!(address(&q, 16), private);
        let mut msg = query(7, Q, 1);
        for ip in [private, Ipv4Addr::LOCALHOST, SITE] {
            record(&mut msg, &[0xc0, 12], 1, 30, &ip.octets());
        }
        let mut response = datagram(CLIENT, &msg);
        response[12..16].copy_from_slice(&private.octets());
        assert!(dns.answer(4, &response));
        assert_eq!(dns.names.map.len(), 1);
        assert_eq!(
            dns.names.get(CLIENT, SITE).unwrap().value.1,
            "www.example.org"
        );
        dns.forget(CLIENT);
        assert!(dns.names.map.is_empty());

        exits.dns.as_mut().unwrap().names[0].1 = None;
        let mut q = datagram(CLIENT, &query(8, Q, 1));
        assert_eq!(dns.query(&exits, &mut q), Some(Action::Reply));
        assert_eq!(q[31] & 15, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_lasts_for_its_ttl_or_five_minutes_and_questions_expire() {
        let mut dns = Dns::default();
        for (client, ttl) in [(CLIENT, 0), (OTHER, 600)] {
            let mut q = datagram(client, &query(7, Q, 1));
            assert_eq!(dns.query(&routes(), &mut q), Some(Action::Forward(5)));
            assert!(dns.answer(5, &datagram(client, &reply(7, Q, ttl))));
        }
        let mut q = datagram(CLIENT, &query(8, ALT, 1));
        assert_eq!(dns.query(&routes(), &mut q), Some(Action::Forward(4)));
        advance(Duration::from_secs(30)).await;
        assert!(!dns.answer(4, &datagram(CLIENT, &reply(8, ALT, 1))));
        advance(Duration::from_secs(269)).await;
        assert!(dns.names.get(CLIENT, SITE).is_some());
        advance(Duration::from_secs(1)).await;
        assert!(dns.names.get(CLIENT, SITE).is_none());
        assert!(dns.names.get(OTHER, SITE).is_some());
        advance(Duration::from_secs(300)).await;
        assert!(dns.names.get(OTHER, SITE).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn replacing_a_name_refreshes_its_place_and_both_indexes_stay_bounded() {
        let mut dns = Dns::default();
        let mut ask = |n: u32| {
            let mut q = datagram(CLIENT, &query(1, Q, 1));
            assert_eq!(dns.query(&routes(), &mut q), Some(Action::Forward(5)));
            let mut msg = query(1, Q, 1);
            let ip = Ipv4Addr::from_bits(0x08000000 + n);
            record(&mut msg, &[0xc0, 12], 1, 60, &ip.octets());
            assert!(dns.answer(5, &datagram(CLIENT, &msg)));
        };
        for i in 0..65_536 {
            ask(i);
        }
        ask(0);
        ask(65_536);
        assert!(
            dns.names
                .get(CLIENT, Ipv4Addr::from_bits(0x08000000))
                .is_some()
        );
        assert!(
            dns.names
                .get(CLIENT, Ipv4Addr::from_bits(0x08000001))
                .is_none()
        );
        assert_eq!(dns.names.map.len(), 65_536);
        assert_eq!(dns.names.oldest.len(), 65_536);
        assert!(dns.pending.oldest.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_new_connection_uses_the_latest_name_and_exit_for_its_laptop() {
        use super::super::{exits::Connections, filter::Kind};

        let mut exits = routes();
        let mut flows = Connections::default();
        let connect = |flows: &mut Connections, exits: &ExitRoutes, client, port, kind| {
            let mut ip = datagram(client, &query(1, ALT, 1));
            ip[9] = 6;
            ip[16..20].copy_from_slice(&SITE.octets());
            flows.route(exits, &ip, (kind, port, 443), None)
        };
        let learn = |flows: &mut Connections, name, node| {
            let mut q = datagram(CLIENT, &query(7, name, 1));
            let action = flows.dns.query(&routes(), &mut q);
            assert_eq!(action, Some(Action::Forward(node)));
            assert!(
                flows
                    .dns
                    .answer(node, &datagram(CLIENT, &reply(7, name, 1)))
            );
        };

        assert_eq!(
            connect(&mut flows, &exits, CLIENT, 1, Kind::Connect),
            Some(4)
        );
        learn(&mut flows, Q, 5);
        assert_eq!(connect(&mut flows, &exits, CLIENT, 1, Kind::Rest), Some(4));
        assert_eq!(
            connect(&mut flows, &exits, CLIENT, 2, Kind::Connect),
            Some(5)
        );
        assert_eq!(
            connect(&mut flows, &exits, OTHER, 2, Kind::Connect),
            Some(4)
        );
        exits.dns.as_mut().unwrap().names[0].1 = Some(4);
        flows.update(&exits);
        assert_eq!(connect(&mut flows, &exits, CLIENT, 2, Kind::Rest), Some(5));
        assert_eq!(
            connect(&mut flows, &exits, CLIENT, 3, Kind::Connect),
            Some(4)
        );
        exits.dns.as_mut().unwrap().names[0].1 = None;
        assert_eq!(connect(&mut flows, &exits, CLIENT, 4, Kind::Connect), None);
        assert_eq!(connect(&mut flows, &exits, CLIENT, 4, Kind::Fragment), None);
        learn(&mut flows, ALT, 4);
        assert_eq!(
            connect(&mut flows, &exits, CLIENT, 4, Kind::Connect),
            Some(4)
        );
        learn(&mut flows, Q, 5);
        assert_eq!(
            connect(&mut flows, &routes(), CLIENT, 4, Kind::Connect),
            Some(5)
        );
        advance(Duration::from_secs(300)).await;
        assert_eq!(
            connect(&mut flows, &routes(), CLIENT, 4, Kind::Rest),
            Some(5)
        );
        assert_eq!(
            connect(&mut flows, &routes(), CLIENT, 4, Kind::Connect),
            Some(4)
        );
    }

    fn tcp(client: Ipv4Addr, flags: u8, answer: bool) -> Vec<u8> {
        let mut ip = datagram(
            client,
            &if answer {
                reply(1, Q, 0)
            } else {
                query(1, Q, 1)
            },
        );
        ip[9] = 6;
        ip[24..40].fill(0);
        ip[32] = 0x50;
        ip[33] = flags;
        ip
    }

    #[test]
    fn tcp_dns_and_https_questions_use_the_resolvers_exit_when_no_names_are_listed() {
        let mut dns = Dns::default();
        let mut exits = routes();
        exits.dns.as_mut().unwrap().names.clear();
        for mut ip in [tcp(CLIENT, 2, false), datagram(CLIENT, &query(7, Q, 65))] {
            assert_eq!(dns.query(&exits, &mut ip), Some(Action::Forward(4)));
            assert_eq!(address(&ip, 16), RESOLVER);
            checksums(&ip);
        }
    }

    #[test]
    fn tcp_dns_without_a_truncated_answer_is_reset_when_a_name_is_listed() {
        let mut dns = Dns::default();
        let mut syn = tcp(CLIENT, 2, false);
        assert_eq!(dns.query(&routes(), &mut syn), Some(Action::Reset));
    }

    #[tokio::test(start_paused = true)]
    async fn tcp_after_truncation_stays_with_the_resolvers_exit_and_ignores_the_payload() {
        let mut dns = Dns::default();
        let mut exits = routes();
        let mut q = datagram(CLIENT, &query(7, Q, 1));
        assert_eq!(dns.query(&exits, &mut q), Some(Action::Forward(5)));
        let mut msg = reply(7, Q, 60);
        msg[2] |= 2;
        assert!(dns.answer(5, &datagram(CLIENT, &msg)));

        let mut syn = tcp(CLIENT, 2, false);
        assert!(is_query(&syn));
        assert_eq!(dns.query(&exits, &mut syn), Some(Action::Forward(4)));
        assert_eq!(address(&syn, 16), RESOLVER);
        checksums(&syn);
        let mut response = tcp(CLIENT, 0x12, true);
        assert!(!dns.answer(5, &response));
        assert!(!dns.answer(4, &tcp(OTHER, 0x12, true)));
        assert!(dns.answer(4, &response));
        rewrite(&mut response, 12, ENTRY);
        checksums(&response);

        exits.choices[0].1 = Some(5);
        advance(Duration::from_secs(10)).await;
        let mut next = tcp(CLIENT, 0x18, false);
        let data = next[40..].to_vec();
        assert_eq!(dns.query(&exits, &mut next), Some(Action::Forward(4)));
        assert_eq!(&next[40..], data);
        checksums(&next);
        assert!(!matches!(
            dns.query(&exits, &mut tcp(CLIENT, 2, false)),
            Some(Action::Forward(_))
        ));
        dns.forget(CLIENT);
        assert!(!dns.answer(4, &tcp(CLIENT, 0x10, true)));
    }
}
