//! Only the state task needs the grants. Resolve names against current registrations,
//! so a user can be named before their first machine joins.

use std::collections::{BTreeMap, HashMap};
use std::net::IpAddr;

use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use serde_json::value::RawValue;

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

#[derive(Default)]
pub(super) struct Policy {
    inbound: HashMap<String, Sources>,
    sources: HashMap<String, Vec<usize>>,
    everyone: Vec<usize>,
    grants: Vec<(Vec<String>, Vec<Service>)>,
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

impl Policy {
    pub fn parse(text: &str) -> Result<Self> {
        // Serde also accepts positional arrays for structs. Require both levels to be objects.
        ensure!(
            text.trim_start().starts_with('{'),
            "expected an object with grants"
        );
        let doc: Document = serde_json::from_str(text)?;
        ensure!(!doc.grants.is_empty(), "empty grants list");
        let mut policy = Self::default();
        for (i, raw) in doc.grants.iter().enumerate() {
            ensure!(
                raw.get().starts_with('{'),
                "expected an object at grants[{i}]"
            );
            let Grant { src, dst, ip } =
                serde_json::from_str(raw.get()).with_context(|| format!("grants[{i}]"))?;
            for (field, selectors) in [("src", &src), ("dst", &dst)] {
                ensure!(!selectors.is_empty(), "empty grants[{i}].{field}");
                for (j, name) in selectors.iter().enumerate() {
                    let valid = match name.as_str() {
                        "*" => true,
                        "autogroup:member" => field == "src",
                        "autogroup:self" => field == "dst",
                        _ => {
                            !name.contains([':', '*', '/'])
                                && name.parse::<IpAddr>().is_err()
                                && check_user(name).is_ok()
                        }
                    };
                    ensure!(valid, "invalid selector at grants[{i}].{field}[{j}]");
                }
            }
            ensure!(
                !src.iter().any(|s| s == "*") || !dst.iter().any(|d| d == "autogroup:self"),
                "grants[{i}].src: use autogroup:member instead of * with autogroup:self"
            );
            ensure!(!ip.is_empty(), "empty grants[{i}].ip");
            let mut services = Vec::new();
            for (j, value) in ip.iter().enumerate() {
                services.push(
                    Service::parse(value)
                        .with_context(|| format!("invalid grants[{i}].ip[{j}]"))?,
                );
            }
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
            policy.grants.push((dst, services));
        }
        Ok(policy)
    }

    fn services<'a>(&'a self, src: &'a str, dst: &'a str) -> impl Iterator<Item = &'a Service> {
        self.sources
            .get(src)
            .into_iter()
            .flatten()
            .chain(&self.everyone)
            .map(|&i| &self.grants[i])
            .filter(move |(targets, _)| {
                targets.iter().any(|target| match target.as_str() {
                    "*" => true,
                    "autogroup:self" => src == dst,
                    name => name == dst,
                })
            })
            .flat_map(|(_, services)| services)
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
        rules
    }
}
