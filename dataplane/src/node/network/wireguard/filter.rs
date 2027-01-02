//! What the entry lets a Tailscale client exchange with nodes and the Internet.
//! As in Tailscale's own packet filter, a TCP connection to a node needs a rule
//! only for its first packet. Internet connections always start at the client.

use std::net::Ipv4Addr;
use std::sync::Arc;

use ahash::AHashSet;
use nextmini_messages::{Access, NodeAccess};
use tracing::warn;

use crate::node::network::framing::Drops;

/// How many UDP flows each of the two sets holds.
const FLOWS: usize = 256;
/// Earlier fragments could overwrite the ports. The longest IPv4 header and the fixed part of a
/// TCP header fill this many units of 8 bytes.
const FIRST_FRAGMENT: u16 = (60 + 20) / 8;

const TCP: u8 = 6;
const UDP: u8 = 17;

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Connect,
    Udp,
    Ping,
    PingReply,
    /// A packet of an open TCP connection.
    Rest,
    IcmpError,
    Fragment,
    Other,
}

/// The kind of a packet with its two ports.
fn parse(ip: &[u8]) -> Option<(Kind, u16, u16)> {
    let header = usize::from(ip.first()? & 15) * 4;
    let offset = u16::from_be_bytes([*ip.get(6)?, *ip.get(7)?]) & 0x1fff;
    if offset > 0 {
        return (offset >= FIRST_FRAGMENT).then_some((Kind::Fragment, 0, 0));
    }
    let body = ip.get(header.max(20)..)?;
    if !matches!(ip[9], TCP | UDP | 1) {
        return Some((Kind::Other, 0, 0));
    }
    let &[a, b, c, d, ..] = body else {
        return None;
    };
    let kind = match (ip[9], body.len()) {
        (TCP, 20..) if body[13] & 0x12 == 2 => Kind::Connect, // SYN without ACK
        (TCP, 20..) => Kind::Rest,
        (UDP, 8..) => Kind::Udp,
        (1, 8..) if matches!(a, 3 | 11 | 12) => return Some((Kind::IcmpError, 0, 0)),
        (1, 8..) if a == 0 => Kind::PingReply,
        (1, 8..) => Kind::Ping,
        _ => return None,
    };
    if ip[9] == 1 {
        // Request and reply share the identifier, not their type, checksum or sequence.
        let id = u16::from_be_bytes([body[4], body[5]]);
        return Some((kind, id, id));
    }
    let port = |bytes| u16::from_be_bytes(bytes);
    Some((kind, port([a, b]), port([c, d])))
}

fn services(nodes: &[NodeAccess], node: u32) -> Option<&[(u8, u16, u16)]> {
    let node = node as usize;
    let range = nodes.get(nodes.partition_point(|n| n.last < node))?;
    (range.first <= node).then_some(&range.services)
}

fn granted(services: &[(u8, u16, u16)], protocol: u8, port: u16) -> bool {
    let mut services = services.iter();
    services.any(|&(p, first, last)| p == protocol && (first..=last).contains(&port))
}

/// Check the service before creating or refreshing a connection. The service port is
/// always on the far side, including after the TCP handshake.
pub(super) fn exit_packet(
    rules: Option<&Rules>,
    ip: &[u8],
    reply: bool,
) -> Option<(Kind, u16, u16)> {
    if !matches!(ip, [0x45..=0x4f, ..]) || ip.len() <= usize::from(ip[0] & 15) * 4 {
        return None;
    }
    let packet @ (kind, from, to) = parse(ip)?;
    if reply && matches!(kind, Kind::Connect) {
        return None;
    }
    let Some(rules) = rules else {
        return Some(packet);
    };
    let allowed = |services: &[(u8, u16, u16)]| match ip[9] {
        1 => !services.is_empty(),
        // Only the first fragment has ports.
        TCP | UDP if matches!(kind, Kind::Fragment) => services.iter().any(|&(p, ..)| p == ip[9]),
        TCP | UDP => granted(services, ip[9], if reply { from } else { to }),
        _ => false,
    };
    let remote = address(ip, if reply { 12 } else { 16 });
    if remote.is_private() {
        rules
            .access
            .private
            .iter()
            .any(|grant| grant.range.contains(remote) && allowed(&grant.services))
    } else {
        rules.access.internet.as_deref().is_some_and(allowed)
    }
    .then_some(packet)
}

/// The rules of one client.
pub(super) struct Rules {
    pub access: Arc<Access>,
    /// UDP flows that a node has begun, with the node, its port and the client's port. The
    /// client may answer without a rule. A full first set replaces the second one.
    asked: [AHashSet<(u32, u16, u16)>; 2],
}

impl Rules {
    pub fn new(access: Arc<Access>) -> Self {
        Self {
            access,
            asked: Default::default(),
        }
    }

    /// Takes a packet to a node. Its addresses have been checked.
    pub fn client_sends(&self, base: Ipv4Addr, ip: &[u8]) -> bool {
        let node = number(base, ip, 16);
        let Some((services, (kind, from, to))) = services(&self.access.nodes, node).zip(parse(ip))
        else {
            return false;
        };
        match kind {
            Kind::Connect => granted(services, TCP, to),
            Kind::Udp => {
                let flow = (node, to, from);
                granted(services, UDP, to) || self.asked.iter().any(|set| set.contains(&flow))
            }
            Kind::Ping => !services.is_empty(),
            Kind::Rest | Kind::PingReply | Kind::IcmpError | Kind::Fragment => true,
            Kind::Other => false,
        }
    }

    /// Takes a packet from a node. The client itself decides what nodes may open.
    pub fn node_sends(&mut self, base: Ipv4Addr, ip: &[u8]) -> bool {
        let node = number(base, ip, 12);
        let Some(services) = services(&self.access.nodes, node) else {
            return false;
        };
        if let Some((Kind::Udp, from, to)) = parse(ip)
            && !granted(services, UDP, from)
            && !self.asked[0].contains(&(node, from, to))
        {
            if self.asked[0].len() == FLOWS {
                self.asked.swap(0, 1);
                self.asked[0].clear();
            }
            self.asked[0].insert((node, from, to));
        }
        true
    }
}

pub(super) fn address(ip: &[u8], at: usize) -> Ipv4Addr {
    let bytes = ip.get(at..).and_then(|bytes| bytes.first_chunk::<4>());
    bytes.map_or(Ipv4Addr::UNSPECIFIED, |bytes| (*bytes).into())
}

fn number(base: Ipv4Addr, ip: &[u8], at: usize) -> u32 {
    address(ip, at).to_bits().wrapping_sub(base.to_bits())
}

/// Counts a refused packet. The log line names what a rule would have to allow.
pub(super) fn record(drops: &mut Drops, ip: &[u8]) {
    let Some(drops) = drops.record_count(1) else {
        return;
    };
    let (source, destination) = (address(ip, 12), address(ip, 16));
    let port = match parse(ip) {
        Some((Kind::Connect | Kind::Udp, _, port)) => Some(port),
        _ => None,
    };
    let reason = "not allowed by the access rules";
    warn!(drops, reason, %source, %destination, port, "Dropped packet");
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: Ipv4Addr = Ipv4Addr::new(100, 96, 0, 0);
    const CLIENT: u32 = 32_769;
    const SYN: u8 = 2;
    const ACK: u8 = 16;

    fn packet(protocol: u8, [from, to]: [u32; 2], body: &[u8]) -> Vec<u8> {
        let mut ip = vec![0; 20];
        (ip[0], ip[9]) = (0x45, protocol);
        ip[12..16].copy_from_slice(&(BASE.to_bits() + from).to_be_bytes());
        ip[16..].copy_from_slice(&(BASE.to_bits() + to).to_be_bytes());
        ip.extend(body);
        ip
    }

    fn with_ports(from: u16, to: u16, length: usize) -> Vec<u8> {
        let mut body = [from.to_be_bytes(), to.to_be_bytes()].concat();
        body.resize(length, 0);
        body
    }

    fn tcp(node: u32, port: u16, flags: u8) -> Vec<u8> {
        let mut body = with_ports(5000, port, 20);
        body[13] = flags;
        packet(TCP, [CLIENT, node], &body)
    }

    fn udp(ends: [u32; 2], from: u16, to: u16) -> Vec<u8> {
        packet(UDP, ends, &with_ports(from, to, 8))
    }

    fn icmp(node: u32, kind: u8) -> Vec<u8> {
        packet(1, [CLIENT, node], &[kind, 0, 0, 0, 0, 0, 0, 0])
    }

    fn fragment(node: u32, offset: u16) -> Vec<u8> {
        let mut ip = udp([CLIENT, node], 9, 9);
        ip[6..8].copy_from_slice(&offset.to_be_bytes());
        ip
    }

    /// Ports of node 3 are open. Node 5 may only open connections itself, and node 4 has no grant.
    fn rules() -> Rules {
        let node = |first, last, services: &[_]| NodeAccess {
            first,
            last,
            services: services.to_vec(),
        };
        let open = [(TCP, 443, 443), (UDP, 80, 81)];
        let nodes = [node(3, 3, &open), node(5, 5, &[]), node(8, 9, &open[..1])];
        Rules::new(Arc::new(Access {
            clients: vec![],
            nodes: nodes.to_vec(),
            private: vec![],
            internet: None,
        }))
    }

    const SITE: u32 = Ipv4Addr::new(203, 0, 113, 1).to_bits() - BASE.to_bits();

    fn internet(rules: Option<&Rules>, ip: &[u8], reply: bool) -> bool {
        exit_packet(rules, ip, reply).is_some()
    }

    fn internet_rules(services: Vec<(u8, u16, u16)>) -> Rules {
        Rules::new(Arc::new(Access {
            clients: vec![],
            nodes: vec![],
            private: vec![],
            internet: Some(services),
        }))
    }

    fn tcp_reply(port: u16, flags: u8) -> Vec<u8> {
        let mut body = with_ports(port, 5000, 20);
        body[13] = flags;
        packet(TCP, [SITE, CLIENT], &body)
    }

    #[test]
    fn internet_access_is_separate_from_node_grants_and_never_allows_an_incoming_syn() {
        for rules in [rules(), internet_rules(vec![])] {
            assert!(!internet(Some(&rules), &tcp(SITE, 443, SYN), false));
            assert!(!internet(Some(&rules), &tcp_reply(443, ACK), true));
            assert!(!internet(Some(&rules), &icmp(SITE, 8), false));
        }
        let all = internet_rules(vec![(TCP, 0, u16::MAX), (UDP, 0, u16::MAX)]);
        for rules in [None, Some(&all)] {
            assert!(internet(rules, &tcp(SITE, 443, SYN), false));
            assert!(internet(rules, &tcp_reply(443, SYN | ACK), true));
            assert!(!internet(rules, &tcp_reply(443, SYN | 64), true));
            for n in 0..40 {
                assert!(!internet(rules, &tcp_reply(443, SYN)[..n], true));
            }
        }
    }

    #[test]
    fn private_grants_do_not_extend_an_internet_grant_or_an_adjacent_range() {
        let site = [10, 20, 0, 6];
        let mut sent = tcp(SITE, 443, SYN);
        let mut answer = tcp_reply(443, ACK);
        sent[16..20].copy_from_slice(&site);
        answer[12..16].copy_from_slice(&site);
        let public = internet_rules(vec![(TCP, 443, 443)]);
        let private = Rules::new(Arc::new(Access {
            internet: Some(vec![]),
            private: [("10.20.0.0/24", 80), ("10.20.0.4/30", 443)]
                .map(|(range, port)| nextmini_messages::PrivateAccess {
                    range: range.parse().unwrap(),
                    services: vec![(TCP, port, port)],
                })
                .into(),
            ..Default::default()
        }));
        assert!(!internet(Some(&public), &sent, false));
        assert!(!internet(Some(&public), &answer, true));
        assert!(internet(Some(&private), &sent, false));
        assert!(internet(Some(&private), &answer, true));
        assert!(!internet(Some(&private), &tcp(SITE, 443, SYN), false));
        sent[19] = 3;
        assert!(!internet(Some(&private), &sent, false));
        sent[22..24].copy_from_slice(&80_u16.to_be_bytes());
        assert!(internet(Some(&private), &sent, false));
    }

    #[test]
    fn internet_checks_the_service_port_in_both_directions() {
        let rules = internet_rules(vec![(TCP, 443, 443), (UDP, 80, 81)]);
        let allowed = |ip: Vec<u8>, reply| internet(Some(&rules), &ip, reply);
        for flags in [SYN, ACK] {
            assert!(allowed(tcp(SITE, 443, flags), false));
            assert!(!allowed(tcp(SITE, 80, flags), false));
        }
        assert!(allowed(tcp_reply(443, ACK), true));
        assert!(!allowed(tcp_reply(80, SYN | ACK), true));
        for port in [80, 81, 82, 443] {
            assert_eq!(allowed(udp([CLIENT, SITE], 80, port), false), port <= 81);
            assert_eq!(allowed(udp([SITE, CLIENT], port, 80), true), port <= 81);
        }
        assert!(allowed(icmp(SITE, 8), false));
        for kind in [0, 3, 11, 12] {
            assert!(allowed(packet(1, [SITE, CLIENT], &[kind; 8]), true));
        }
        assert!(!allowed(packet(47, [CLIENT, SITE], &[0; 8]), false));
    }

    #[test]
    fn internet_fragments_cannot_replace_ports_or_tcp_flags() {
        let rules = internet_rules(vec![(UDP, 80, 80)]);
        assert!(!internet(Some(&rules), &fragment(SITE, 0x2000), false));
        let mut later = fragment(SITE, 10);
        later[9] = TCP;
        assert!(!internet(Some(&rules), &later, false));
        for rules in [None, Some(&rules)] {
            assert!(!internet(rules, &fragment(SITE, 9), false));
            assert!(internet(rules, &fragment(SITE, 10), false));
        }
    }

    #[test]
    fn internet_without_a_policy_accepts_protocols_without_ports() {
        let rules = internet_rules(vec![(TCP, 0, u16::MAX), (UDP, 0, u16::MAX)]);
        let ip = packet(253, [CLIENT, SITE], &[1]);
        assert!(internet(None, &ip, false));
        assert!(!internet(Some(&rules), &ip, false));
    }

    #[test]
    fn a_client_opens_only_what_a_rule_allows_and_may_answer_every_node_in_its_list() {
        let long = |mut ip: Vec<u8>| {
            // Eight bytes of IPv4 options.
            ip[0] = 0x47;
            ip.splice(20..20, [0; 8]);
            ip
        };
        for (what, ip, allowed) in [
            ("connect to an open port", tcp(3, 443, SYN), true),
            ("connect behind IPv4 options", long(tcp(3, 443, SYN)), true),
            (
                "closed port behind IPv4 options",
                long(tcp(3, 80, SYN)),
                false,
            ),
            ("connect to a closed port", tcp(3, 80, SYN), false),
            ("connect to an open UDP port", tcp(3, 81, SYN), false),
            (
                "connect with other flags",
                tcp(3, 80, SYN | 1 | 8 | 64),
                false,
            ),
            ("connect without a grant", tcp(4, 443, SYN), false),
            ("connect back to a node", tcp(5, 443, SYN), false),
            ("connect to the last of a range", tcp(9, 443, SYN), true),
            ("connect behind a range", tcp(10, 443, SYN), false),
            ("answer a connection", tcp(5, 80, SYN | ACK), true),
            ("open connection", tcp(3, 80, ACK), true),
            ("open connection without a grant", tcp(4, 443, ACK), false),
            ("UDP to an open port", udp([CLIENT, 3], 9, 81), true),
            ("UDP to a closed port", udp([CLIENT, 3], 9, 82), false),
            ("UDP to an open TCP port", udp([CLIENT, 3], 9, 443), false),
            ("UDP without a grant", udp([CLIENT, 4], 9, 80), false),
            ("ping", icmp(3, 8), true),
            ("ping to a node that only opens", icmp(5, 8), false),
            ("answer to a ping", icmp(5, 0), true),
            ("unreachable", icmp(5, 3), true),
            ("time exceeded", icmp(5, 11), true),
            ("parameter problem", icmp(5, 12), true),
            ("answer to a ping without a grant", icmp(4, 0), false),
            ("later fragment", fragment(5, 10), true),
            ("later fragment without a grant", fragment(4, 10), false),
            ("fragment inside a header", fragment(3, 9), false),
            (
                "first fragment to a closed port",
                fragment(3, 0x2000),
                false,
            ),
            ("short TCP header", tcp(3, 443, SYN)[..39].to_vec(), false),
            (
                "short UDP header",
                udp([CLIENT, 3], 9, 80)[..27].to_vec(),
                false,
            ),
            ("other protocol", packet(47, [CLIENT, 3], &[0; 20]), false),
        ] {
            assert_eq!(rules().client_sends(BASE, &ip), allowed, "{what}");
        }
        for length in 0..40 {
            let cut = &tcp(3, 443, SYN)[..length];
            assert!(
                !rules().client_sends(BASE, cut)
                    && !rules().node_sends(BASE, &cut[..length.min(12)])
            );
        }
    }

    #[test]
    fn a_client_answers_udp_only_on_flows_that_a_node_began() {
        let mut rules = rules();
        assert!(!rules.client_sends(BASE, &udp([CLIENT, 5], 53, 1000)));
        assert!(rules.node_sends(BASE, &udp([5, CLIENT], 1000, 53)));
        assert!(rules.client_sends(BASE, &udp([CLIENT, 5], 53, 1000)));
        for (node, from, to) in [(5, 54, 1000), (5, 53, 1001), (3, 53, 1000)] {
            assert!(!rules.client_sends(BASE, &udp([CLIENT, node], from, to)));
        }
        assert!(!rules.node_sends(BASE, &udp([4, CLIENT], 1000, 53)));
        // Nothing is stored for what a rule allows, or for other protocols.
        assert!(rules.node_sends(BASE, &udp([3, CLIENT], 80, 53)));
        assert!(rules.node_sends(BASE, &packet(TCP, [5, CLIENT], &with_ports(1, 2, 20))));
        assert_eq!(rules.asked.each_ref().map(|set| set.len()), [1, 0]);
    }

    #[test]
    fn a_client_remembers_at_least_256_and_at_most_512_udp_flows() {
        let mut rules = rules();
        for port in 1..=2000 {
            assert!(rules.node_sends(BASE, &udp([5, CLIENT], port, 53)));
            // A flow that goes on stays.
            assert!(rules.node_sends(BASE, &udp([5, CLIENT], 1, 53)));
            assert!(rules.asked.iter().all(|set| set.len() <= FLOWS));
        }
        let answers = |port| rules.client_sends(BASE, &udp([CLIENT, 5], 53, port));
        assert!(answers(1) && (2000 - 254..=2000).all(answers));
        assert!(!answers(2000 - 512));
    }
}
