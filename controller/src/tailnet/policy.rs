//! Only the state task needs the grants. Resolve names against current registrations,
//! so a user can be named before their first machine joins.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::IpAddr;

use anyhow::{Context, Result, anyhow, ensure};
use nextmini_messages::{Access, Destination, NodeAccess, PrivateAccess, first_client};
use serde::Deserialize;
use serde_json::value::RawValue;

use super::entry::Network;
use super::messages::{FilterRule, NetPortRange, PortRange};
use super::store::{Device, check_user};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    grants: Vec<Box<RawValue>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    src: Vec<String>,
    dst: Vec<String>,
    ip: Vec<String>,
}

type Sources = BTreeMap<Service, Vec<(i64, i64)>>;
/// The numbers of nodes, from the first to the last.
type Nodes = (usize, usize);

/// A grant with its users and its nodes apart. `*` names all of both.
struct Rule {
    from: Vec<Nodes>,
    users: Vec<String>,
    to: Vec<Nodes>,
    internet: bool,
    private: Vec<Destination>,
    services: Vec<Service>,
}

impl Rule {
    fn reaches(&self, src: Option<&str>, dst: &str) -> bool {
        self.users.iter().any(|user| match user.as_str() {
            "*" => true,
            "autogroup:self" => src == Some(dst),
            name => name == dst,
        })
    }
}

fn is_address(selector: &str) -> bool {
    selector.contains('/') || selector.parse::<IpAddr>().is_ok()
}

#[derive(Default)]
pub(super) struct Policy {
    inbound: HashMap<String, Sources>,
    sources: HashMap<String, Vec<usize>>,
    everyone: Vec<usize>,
    grants: Vec<Rule>,
    network: Option<Network>,
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Service {
    protocols: &'static [u8],
    ports: PortRange,
}

impl Service {
    fn parse(text: &str) -> Option<Self> {
        if text == "*" {
            // Tailscale's default protocols are ICMPv4, TCP, UDP and ICMPv6.
            return Some(Self {
                protocols: &[1, 6, 17, 58],
                ports: PortRange {
                    first: 0,
                    last: u16::MAX,
                },
            });
        }
        let (proto, range) = text.split_once(':')?;
        let protocols: &'static [u8] = match proto {
            "tcp" => &[6],
            "udp" => &[17],
            _ => return None,
        };
        let port = |s: &str| {
            s.parse::<u16>()
                .ok()
                .filter(|&p| p != 0 && !s.starts_with('+'))
        };
        let (lo, hi) = range.split_once('-').unwrap_or((range, range));
        let ports = PortRange {
            first: port(lo)?,
            last: port(hi)?,
        };
        (ports.first <= ports.last).then_some(Self { protocols, ports })
    }
}

/// Ping follows any grant. Only TCP and UDP have ports for the entry to check.
fn ports<'a>(services: impl Iterator<Item = &'a Service>) -> Vec<(u8, u16, u16)> {
    services
        .flat_map(|s| {
            s.protocols
                .iter()
                .map(|&p| (p, s.ports.first, s.ports.last))
        })
        .filter(|(p, ..)| matches!(p, 6 | 17))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

impl Policy {
    /// Only with the network of an entry node can grants name nodes.
    pub fn parse(text: &str, network: Option<&Network>) -> Result<Self> {
        // Serde also accepts positional arrays for structs. Require both levels to be objects.
        ensure!(
            text.trim_start().starts_with('{'),
            "expected an object with grants"
        );
        let doc: Document = serde_json::from_str(text)?;
        ensure!(!doc.grants.is_empty(), "empty grants list");
        let mut policy = Self {
            network: network.cloned(),
            ..Self::default()
        };
        for (i, raw) in doc.grants.iter().enumerate() {
            ensure!(
                raw.get().starts_with('{'),
                "expected an object at grants[{i}]"
            );
            let Grant { src, dst, ip } =
                serde_json::from_str(raw.get()).with_context(|| format!("grants[{i}]"))?;
            let internet = dst.iter().any(|s| s == "autogroup:internet");
            let mut private = Vec::new();
            if internet {
                ensure!(
                    network.is_some_and(|n| n.resolver.is_some()),
                    "grants[{i}]: autogroup:internet needs tailnet.exits"
                );
            }
            for (field, selectors) in [("src", &src), ("dst", &dst)] {
                ensure!(!selectors.is_empty(), "empty grants[{i}].{field}");
                for (j, name) in selectors.iter().enumerate() {
                    if let Some(network) = network.filter(|_| is_address(name)) {
                        if network.numbers(name).is_some() {
                            continue;
                        }
                        ensure!(
                            field == "dst" && !network.private.is_empty(),
                            "grants[{i}].{field}[{j}]: {name} lies outside the addresses of nodes, which are {}",
                            network.nodes()
                        );
                        let range = name
                            .parse::<Destination>()
                            .map_err(|e| anyhow!("grants[{i}].dst[{j}]: {e}"))?;
                        ensure!(
                            network
                                .private
                                .iter()
                                .any(|p| p.mask <= range.mask && p.contains(range.network)),
                            "grants[{i}].dst[{j}]: {name} must lie within a private range in tailnet.exits"
                        );
                        private.push(range);
                        continue;
                    }
                    let valid = match name.as_str() {
                        "*" => true,
                        "autogroup:member" => field == "src",
                        "autogroup:self" | "autogroup:internet" => field == "dst",
                        _ => {
                            !name.contains([':', '*'])
                                && !is_address(name)
                                && check_user(name).is_ok()
                        }
                    };
                    ensure!(valid, "invalid selector at grants[{i}].{field}[{j}]");
                }
            }
            if internet || !private.is_empty() || dst.iter().any(|d| d == "autogroup:self") {
                ensure!(
                    src.iter().all(|s| s != "*" && !is_address(s)),
                    "grants[{i}].src: use only users or autogroup:member with exit destinations or autogroup:self"
                );
            }
            ensure!(
                !src.iter().chain(&dst).all(|s| is_address(s)),
                "grants[{i}]: nodes always reach each other. Name a user in src or dst"
            );
            ensure!(!ip.is_empty(), "empty grants[{i}].ip");
            let mut services = Vec::new();
            for (j, value) in ip.iter().enumerate() {
                services.push(
                    Service::parse(value)
                        .with_context(|| format!("invalid grants[{i}].ip[{j}]"))?,
                );
            }
            let split = |selectors: Vec<String>| {
                let numbers = |s: &String| match s.as_str() {
                    "*" => network.map(|n| (1, first_client(n.net_mask) - 1)),
                    _ => network.and_then(|n| n.numbers(s)),
                };
                let nodes: Vec<_> = selectors.iter().filter_map(numbers).collect();
                let users = selectors
                    .into_iter()
                    .filter(|s| !is_address(s) && s != "autogroup:internet");
                (nodes, users.collect::<Vec<_>>())
            };
            let ((from, src), (to, users)) = (split(src), split(dst));
            if src
                .iter()
                .any(|s| matches!(s.as_str(), "*" | "autogroup:member"))
            {
                policy.everyone.push(i);
            } else {
                for user in src {
                    policy.sources.entry(user).or_default().push(i);
                }
            }
            policy.grants.push(Rule {
                from,
                users,
                to,
                internet,
                private,
                services,
            });
        }
        Ok(policy)
    }

    fn granted(&self, src: &str) -> impl Iterator<Item = &Rule> {
        self.sources
            .get(src)
            .into_iter()
            .flatten()
            .chain(&self.everyone)
            .map(|&i| &self.grants[i])
    }

    fn services<'a>(&'a self, src: &'a str, dst: &'a str) -> impl Iterator<Item = &'a Service> {
        self.granted(src)
            .filter(move |rule| rule.reaches(Some(src), dst))
            .flat_map(|rule| &rule.services)
    }

    /// The nodes that share a grant with this user and the services the user may open.
    pub fn access(&self, user: &str) -> Access {
        let mut parts: Vec<(Nodes, &[Service])> = Vec::new();
        let mut private = Vec::new();
        for rule in self.granted(user) {
            parts.extend(rule.to.iter().map(|&nodes| (nodes, &rule.services[..])));
            private.extend(rule.private.iter().map(|&range| PrivateAccess {
                range,
                services: ports(rule.services.iter()),
            }));
        }
        for rule in self.grants.iter().filter(|rule| rule.reaches(None, user)) {
            parts.extend(rule.from.iter().map(|&nodes| (nodes, &[][..])));
        }
        // Between two of these numbers, all nodes have the same grants.
        let edges = parts.iter().flat_map(|&((a, b), _)| [a, b + 1]);
        let edges: Vec<_> = edges.collect::<BTreeSet<_>>().into_iter().collect();
        let mut access: Vec<NodeAccess> = Vec::new();
        for pair in edges.windows(2) {
            let (first, last) = (pair[0], pair[1] - 1);
            let holds = |&&((a, b), _): &&(Nodes, _)| a <= first && last <= b;
            if !parts.iter().any(|part| holds(&part)) {
                continue;
            }
            let services = parts.iter().filter(holds).flat_map(|(_, list)| *list);
            access.push(NodeAccess {
                first,
                last,
                services: ports(services),
            });
        }
        let internet = ports(
            self.granted(user)
                .filter(|r| r.internet)
                .flat_map(|r| &r.services),
        );
        Access {
            clients: Vec::new(),
            nodes: access,
            // Compact MessagePack needs the Internet field before private services.
            internet: (!internet.is_empty() || !private.is_empty()).then_some(internet),
            private,
        }
    }

    pub fn allows(&self, src: &str, dst: &str) -> bool {
        self.services(src, dst).next().is_some()
    }

    pub fn membership_changed(&mut self) {
        self.inbound.clear();
    }

    // All machines of an owner have the same possible senders. Keep exact runs of
    // adjacent addresses, split at holes (including the allocator's reservations).
    fn sources_for(&self, owner: &str, nodes: &BTreeMap<i64, Device>) -> Sources {
        let mut groups = Sources::new();
        for node in nodes.values() {
            for service in self.services(&node.user_name, owner) {
                let ranges = groups.entry(*service).or_default();
                if let Some((_, last)) = ranges.last_mut()
                    && node.addresses.0.to_bits() <= nodes[last].addresses.0.to_bits() + 1
                {
                    *last = node.id;
                } else {
                    ranges.push((node.id, node.id));
                }
            }
        }
        groups
    }

    pub fn filters(&mut self, me: &Device, nodes: &BTreeMap<i64, Device>) -> Vec<FilterRule> {
        if !self.inbound.contains_key(&me.user_name) {
            let groups = self.sources_for(&me.user_name, nodes);
            self.inbound.insert(me.user_name.clone(), groups);
        }
        let mut rules = Vec::new();
        for (service, ranges) in &self.inbound[&me.user_name] {
            let mut src_ips = Vec::new();
            let mut add = |first: i64, last: i64| {
                if last - first < 2 {
                    for id in first..=last {
                        let (v4, v6) = nodes[&id].addresses;
                        src_ips.extend([v4.to_string(), v6.to_string()]);
                    }
                } else {
                    let (a, b) = nodes[&first].addresses;
                    let (c, d) = nodes[&last].addresses;
                    src_ips.extend([format!("{a}-{c}"), format!("{b}-{d}")]);
                }
            };
            for &(first, last) in ranges {
                if (first..=last).contains(&me.id) {
                    add(first, me.id - 1);
                    add(me.id + 1, last);
                } else {
                    add(first, last);
                }
            }
            if !src_ips.is_empty() {
                rules.push(FilterRule {
                    src_ips,
                    dst_ports: [me.addresses.0.to_string(), me.addresses.1.to_string()]
                        .into_iter()
                        .map(|ip| NetPortRange {
                            ip,
                            ports: service.ports,
                        })
                        .collect(),
                    ip_proto: service.protocols.to_vec(),
                });
            }
        }
        if let Some(network) = &self.network {
            let named = |rule: &&Rule| !rule.from.is_empty() && rule.reaches(None, &me.user_name);
            let range = |&(a, b): &Nodes| match a == b {
                true => network.address(a).to_string(),
                false => format!("{}-{}", network.address(a), network.address(b)),
            };
            for rule in self.grants.iter().filter(named) {
                rules.extend(rule.services.iter().map(|service| FilterRule {
                    src_ips: rule.from.iter().map(range).collect(),
                    // The client filters after it has put its own address in place of the one
                    // that nodes use.
                    dst_ports: vec![NetPortRange {
                        ip: me.addresses.0.to_string(),
                        ports: service.ports,
                    }],
                    ip_proto: service.protocols.to_vec(),
                }));
            }
        }
        rules
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    fn network() -> Network {
        Network {
            entry: 1,
            user: None,
            resolver: None,
            private: vec![],
            port: None,
            base_addr: [100, 96, 0, 0].into(),
            net_mask: [255, 255, 0, 0].into(),
            others: vec![],
        }
    }

    fn parse(grants: Value) -> Result<Policy> {
        Policy::parse(&json!({"grants":grants}).to_string(), Some(&network()))
    }

    fn grant(src: &str, dst: &str, ip: &str) -> Value {
        json!({"src":[src], "dst":[dst], "ip":[ip]})
    }

    #[test]
    fn an_internet_grant_needs_an_exit_and_only_user_sources() {
        let dest = "autogroup:internet";
        let grants = json!([grant("alice", dest, "*")]);
        let error = parse(grants).err().unwrap().to_string();
        assert!(error.contains("tailnet.exits"), "{error}");
        let network = Network {
            resolver: Some([9, 9, 9, 9].into()),
            ..network()
        };
        let read = |rule| Policy::parse(&json!({"grants":[rule]}).to_string(), Some(&network));
        for src in ["*", "100.96.0.3", "100.96.0.4/30"] {
            let error = read(grant(src, dest, "*")).err().unwrap().to_string();
            assert!(error.contains("only users"), "{error}");
        }
        assert!(read(grant(dest, "alice", "*")).is_err());
        let policy = read(grant("autogroup:member", dest, "tcp:443")).unwrap();
        assert_eq!(policy.access("alice").internet, Some(vec![(6, 443, 443)]));
        assert!(!policy.allows("alice", "bob"));
    }

    #[test]
    fn only_explicit_private_destinations_inside_an_exit_range_grant_access() {
        let network = Network {
            resolver: Some([9, 9, 9, 9].into()),
            private: vec!["10.20.0.0/16".parse().unwrap()],
            ..network()
        };
        let read = |rules| Policy::parse(&json!({"grants":rules}).to_string(), Some(&network));
        for src in ["*", "100.96.0.3", "100.96.0.4/30"] {
            assert!(read(vec![grant(src, "10.20.1.2", "*")]).is_err());
        }
        for dst in ["10.21.0.1", "10.20.0.0/15", "10.20.1.1/24", "203.0.113.8"] {
            assert!(read(vec![grant("alice", dst, "*")]).is_err(), "{dst}");
        }
        assert!(read(vec![grant("10.20.1.2", "alice", "*")]).is_err());
        let policy = read(vec![
            grant("alice", "10.20.1.0/24", "tcp:443"),
            grant("alice", "10.20.1.2", "udp:53-54"),
            grant("bob", "*", "*"),
            grant("bob", "autogroup:internet", "*"),
        ])
        .unwrap();
        let alice = policy.access("alice");
        assert!(alice.nodes.is_empty());
        assert_eq!(alice.internet, Some(vec![]));
        assert_eq!(
            alice.private,
            [
                PrivateAccess {
                    range: "10.20.1.0/24".parse().unwrap(),
                    services: vec![(6, 443, 443)],
                },
                PrivateAccess {
                    range: "10.20.1.2".parse().unwrap(),
                    services: vec![(17, 53, 54)],
                },
            ]
        );
        assert!(policy.access("bob").private.is_empty());
        assert!(!policy.allows("alice", "bob"));
        assert!(read(vec![grant("autogroup:member", "10.20.0.0/16", "*")]).is_ok());
    }

    #[test]
    fn grants_to_and_from_nodes_become_sorted_ranges_for_each_user() {
        let all = [(6, 0, 65_535), (17, 0, 65_535)];
        let web = (6, 443, 443);
        let node = "100.96.0.3";
        for (grants, user, expected) in [
            (
                json!([grant("alice", node, "tcp:443")]),
                "alice",
                vec![(3, 3, vec![web])],
            ),
            (json!([grant("alice", node, "tcp:443")]), "bob", vec![]),
            (
                json!([grant("alice", "100.96.0.0/17", "*")]),
                "alice",
                vec![(1, 32_767, all.to_vec())],
            ),
            (
                json!([grant("autogroup:member", "*", "*")]),
                "bob",
                vec![(1, 32_767, all.to_vec())],
            ),
            // A node that only opens connections itself.
            (
                json!([grant(node, "alice", "tcp:22")]),
                "alice",
                vec![(3, 3, vec![])],
            ),
            (json!([grant(node, "alice", "tcp:22")]), "bob", vec![]),
            (
                json!([grant("*", "alice", "udp:7")]),
                "alice",
                vec![(1, 32_767, vec![])],
            ),
            (
                json!([grant("autogroup:member", "autogroup:self", "*")]),
                "alice",
                vec![],
            ),
            (
                json!([grant("autogroup:member", "alice", "*")]),
                "alice",
                vec![],
            ),
            (
                json!([
                    grant("alice", "100.96.0.4/30", "tcp:443"),
                    grant("alice", "100.96.0.6", "udp:5-6"),
                    grant("alice", "100.96.0.6", "tcp:443"),
                    grant("100.96.0.7", "alice", "*"),
                    grant("100.96.0.8/31", "*", "*"),
                ]),
                "alice",
                vec![
                    (4, 5, vec![web]),
                    (6, 6, vec![web, (17, 5, 6)]),
                    (7, 7, vec![web]),
                    (8, 9, vec![]),
                ],
            ),
        ] {
            let access = parse(grants.clone()).unwrap().access(user).nodes;
            let access: Vec<_> = access
                .into_iter()
                .map(|n| (n.first, n.last, n.services))
                .collect();
            assert_eq!(access, expected, "{grants} for {user}");
        }
    }

    #[test]
    fn only_addresses_of_nodes_are_accepted_and_every_grant_needs_a_user() {
        for (src, dst, reason) in [
            ("alice", "100.64.0.1", "100.96.0.0/17"),
            ("alice", "100.96.128.1", "100.96.0.0/17"),
            ("alice", "100.96.0.0", "100.96.0.0/17"),
            ("alice", "100.96.0.0/16", "100.96.0.0/17"),
            ("alice", "100.96.0.3/24", "100.96.0.0/17"),
            ("alice", "100.96.0.0/33", "100.96.0.0/17"),
            ("alice", "0.0.0.0/0", "100.96.0.0/17"),
            ("fd7a::1", "alice", "100.96.0.0/17"),
            ("nobody/24", "alice", "100.96.0.0/17"),
            ("100.96.0.3", "100.96.0.4", "nodes always reach each other"),
            ("100.96.0.3", "autogroup:self", "autogroup:member"),
        ] {
            let error = parse(json!([grant(src, dst, "*")]))
                .err()
                .unwrap()
                .to_string();
            assert!(
                error.contains(reason) && error.contains("grants[0]"),
                "{error}"
            );
        }
        // Without an entry node, an address names nothing.
        let text = json!({"grants":[grant("alice", "100.96.0.3", "*")]}).to_string();
        assert!(Policy::parse(&text, None).is_err());
    }
}
