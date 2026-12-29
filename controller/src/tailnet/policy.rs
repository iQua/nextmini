//! Only the state task needs the grants. Resolve names against current registrations,
//! so a user can be named before their first machine joins.

use std::collections::{BTreeMap, BTreeSet, HashMap};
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

#[derive(Default)]
pub(super) struct Policy {
    sources: HashMap<String, Vec<usize>>,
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
            for name in src {
                let source = if name == "autogroup:member" {
                    "*".into()
                } else {
                    name
                };
                policy.sources.entry(source).or_default().push(i);
            }
            policy.grants.push((dst, services));
        }
        Ok(policy)
    }

    fn services<'a>(&'a self, src: &'a str, dst: &'a str) -> impl Iterator<Item = &'a Service> {
        [src, "*"]
            .into_iter()
            .filter_map(|name| self.sources.get(name))
            .flatten()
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

    pub fn filters(&self, me: &Device, nodes: &BTreeMap<i64, Device>) -> Vec<FilterRule> {
        // Group by protocol and port range. Combining ports across different
        // source sets would let each source reach the other sources' ports.
        let mut groups = BTreeMap::new();
        for node in nodes.values().filter(|n| n.id != me.id) {
            for service in self.services(&node.user_name, &me.user_name) {
                groups
                    .entry(service)
                    .or_insert_with(BTreeSet::new)
                    .insert(node.addresses);
            }
        }
        groups
            .into_iter()
            .map(|(service, sources)| FilterRule {
                src_ips: sources
                    .into_iter()
                    .flat_map(|(v4, v6)| [v4.to_string(), v6.to_string()])
                    .collect(),
                dst_ports: [me.addresses.0.to_string(), me.addresses.1.to_string()]
                    .into_iter()
                    .map(|ip| NetPortRange {
                        ip,
                        ports: service.ports,
                    })
                    .collect(),
                ip_proto: service.protocols.to_vec(),
            })
            .collect()
    }
}
