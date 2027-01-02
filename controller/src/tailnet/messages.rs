use std::net::{Ipv4Addr, SocketAddr};
use std::{collections::BTreeMap, fmt, ops::Not};

use data_encoding::HEXLOWER;
use nextmini_messages::RelayServer;
use serde::de::{Error, IgnoredAny, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;

use super::keys::{DiscoKey, MachineKey, NodeKey};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct KeyResponse {
    pub legacy_public_key: MachineKey,
    pub public_key: MachineKey,
}

// Keep auth keys out of Debug output and out of all serializable types.
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct RegisterRequest {
    pub node_key: NodeKey,
    #[serde(default)]
    pub old_node_key: NodeKey,
    #[serde(default, deserialize_with = "auth")]
    pub auth: Option<RegisterAuth>,
    pub followup: Option<String>,
    #[serde(default, deserialize_with = "expiry")]
    pub expiry: Option<String>,
    pub hostinfo: Option<Hostinfo>,
    #[serde(default)]
    pub ephemeral: bool,
}

// Serde's type errors can quote credentials supplied in the wrong JSON shape.
fn auth<'de, D: Deserializer<'de>>(d: D) -> Result<Option<RegisterAuth>, D::Error> {
    Option::deserialize(d).map_err(|_| D::Error::custom("invalid registration auth"))
}

// Go's zero time means no requested expiry. A past nonzero time means logout.
fn expiry<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    Ok(Option::<String>::deserialize(d)?.filter(|time| !zero_time(time)))
}

fn zero_time(time: &str) -> bool {
    matches!(time, "" | "0001-01-01T00:00:00Z")
}

#[derive(Deserialize)]
pub struct RegisterAuth {
    #[serde(rename = "AuthKey", default)]
    pub auth_key: String,
}

#[derive(Serialize)]
#[serde(untagged, rename_all_fields = "PascalCase")]
pub enum RegisterResponse {
    Registered {
        user: User,
        login: Login,
        machine_authorized: bool,
    },
    Refused {
        error: String,
    },
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct User {
    #[serde(rename = "ID")]
    pub id: i64,
    pub display_name: String,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct Login {
    #[serde(rename = "ID")]
    pub id: i64,
    pub provider: String,
    pub login_name: String,
    pub display_name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct MapRequest {
    #[serde(default)]
    pub keep_alive: bool,
    pub node_key: NodeKey,
    #[serde(default)]
    pub disco_key: DiscoKey,
    #[serde(default)]
    pub stream: bool,
    pub hostinfo: Option<Hostinfo>,
    #[serde(default, deserialize_with = "endpoints")]
    pub endpoints: Vec<SocketAddr>,
    #[serde(default)]
    pub omit_peers: bool,
}

pub(super) const MAX_ENDPOINTS: usize = 64;

// Clients retry rejected snapshots unchanged. Keep usable addresses in preference order.
fn endpoints<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<SocketAddr>, D::Error> {
    struct Endpoints;
    impl<'de> Visitor<'de> for Endpoints {
        type Value = Vec<SocketAddr>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("null or a list of endpoints")
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut addresses = Vec::new();
            while addresses.len() < MAX_ENDPOINTS {
                // Skip non-strings without recursively materializing arbitrary JSON.
                let Some(entry) = seq.next_element::<Box<RawValue>>()? else {
                    return Ok(addresses);
                };
                // A zone index only has meaning on the reporting machine.
                if let Ok(addr) = serde_json::from_str(entry.get())
                    && !matches!(addr, SocketAddr::V6(v6) if v6.scope_id() != 0)
                {
                    addresses.push(addr);
                }
            }
            while seq.next_element::<IgnoredAny>()?.is_some() {}
            Ok(addresses)
        }
    }
    d.deserialize_any(Endpoints)
}

#[derive(Clone, Default, Deserialize, PartialEq, Serialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct Hostinfo {
    #[serde(rename = "IPNVersion", skip_serializing_if = "String::is_empty")]
    pub ipn_version: String,
    #[serde(rename = "OS", skip_serializing_if = "String::is_empty")]
    pub os: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub hostname: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub net_info: Option<NetInfo>,
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
pub struct NetInfo {
    #[serde(rename = "PreferredDERP", default, skip_serializing_if = "no_relay")]
    pub preferred_derp: i64,
}

fn no_relay(region: &i64) -> bool {
    *region == 0
}

#[derive(Default, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct MapResponse {
    #[serde(skip_serializing_if = "Not::not")]
    pub keep_alive: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node: Option<Node>,
    #[serde(rename = "DERPMap", skip_serializing_if = "Option::is_none")]
    pub derp_map: Option<DerpMap>,
    // An empty Peers means unchanged. The final removal needs PeersRemoved.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub peers: Vec<Node>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub peers_changed: Vec<Node>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub peers_removed: Vec<i64>,
    #[serde(rename = "DNSConfig", skip_serializing_if = "Option::is_none")]
    pub dns_config: Option<DnsConfig>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub domain: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub packet_filters: BTreeMap<String, Vec<FilterRule>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub user_profiles: Vec<UserProfile>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub debug: Option<MapDebug>,
}

#[derive(Clone, Default, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct Node {
    #[serde(rename = "ID")]
    pub id: i64,
    #[serde(rename = "StableID")]
    pub stable_id: String,
    pub name: String,
    pub user: i64,
    pub key: NodeKey,
    pub machine: MachineKey,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disco_key: Option<DiscoKey>,
    pub addresses: Vec<String>,
    #[serde(rename = "AllowedIPs", skip_serializing_if = "Vec::is_empty")]
    pub allowed_ips: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub endpoints: Vec<SocketAddr>,
    #[serde(rename = "HomeDERP", skip_serializing_if = "no_relay")]
    pub home_derp: i64,
    pub hostinfo: Hostinfo,
    #[serde(skip_serializing_if = "zero_time")]
    pub created: String,
    #[serde(skip_serializing_if = "zero_time")]
    pub key_expiry: String,
    pub cap: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub online: Option<bool>,
    pub machine_authorized: bool,
    /// The peer speaks WireGuard without Tailscale's own messages.
    #[serde(rename = "IsWireGuardOnly", skip_serializing_if = "Not::not")]
    pub wireguard_only: bool,
    /// The receiver sends to this peer from this address.
    #[serde(
        rename = "SelfNodeV4MasqAddrForThisPeer",
        skip_serializing_if = "Option::is_none"
    )]
    pub masquerade: Option<Ipv4Addr>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DerpMap {
    #[serde(rename = "Regions", deserialize_with = "regions")]
    pub regions: BTreeMap<i64, DerpRegion>,
    #[serde(
        rename = "omitDefaultRegions",
        default,
        skip_serializing_if = "Not::not"
    )]
    pub omit_default_regions: bool,
}

impl DerpMap {
    /// The region in which clients find the entry node, with the servers that are more than STUN.
    pub fn home(&self) -> Option<(i64, Vec<RelayServer>)> {
        self.regions.iter().find_map(|(&id, region)| {
            let relays = region.nodes.iter().filter(|node| !node.stun_only);
            let servers: Vec<_> = relays.map(DerpNode::server).collect();
            (!servers.is_empty()).then_some((id, servers))
        })
    }
}

impl Default for DerpMap {
    fn default() -> Self {
        Self {
            regions: BTreeMap::new(),
            omit_default_regions: true,
        }
    }
}

// A plain BTreeMap silently replaces earlier entries with the same ID.
fn regions<'de, D: Deserializer<'de>>(d: D) -> Result<BTreeMap<i64, DerpRegion>, D::Error> {
    struct Regions;
    impl<'de> Visitor<'de> for Regions {
        type Value = BTreeMap<i64, DerpRegion>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a map of unique DERP region IDs")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut regions = BTreeMap::new();
            while let Some((id, region)) = map.next_entry()? {
                if regions.insert(id, region).is_some() {
                    return Err(A::Error::custom("duplicate DERP region ID"));
                }
            }
            Ok(regions)
        }
    }
    d.deserialize_map(Regions)
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct DerpRegion {
    #[serde(rename = "RegionID")]
    pub region_id: i64,
    pub region_code: String,
    pub region_name: String,
    pub nodes: Vec<DerpNode>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct DerpNode {
    pub name: String,
    #[serde(rename = "RegionID")]
    pub region_id: i64,
    pub host_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cert_name: Option<String>,
    #[serde(rename = "IPv4", skip_serializing_if = "Option::is_none")]
    pub ipv4: Option<String>,
    #[serde(rename = "IPv6", skip_serializing_if = "Option::is_none")]
    pub ipv6: Option<String>,
    #[serde(rename = "STUNPort", skip_serializing_if = "Option::is_none")]
    pub stun_port: Option<i32>,
    #[serde(rename = "STUNOnly", default, skip_serializing_if = "Not::not")]
    pub stun_only: bool,
    #[serde(rename = "DERPPort", skip_serializing_if = "Option::is_none")]
    pub derp_port: Option<u16>,
}

impl DerpNode {
    fn server(&self) -> RelayServer {
        let given = |ip: &Option<String>| ip.clone().filter(|ip| !["", "none"].contains(&&**ip));
        let address = given(&self.ipv4).or_else(|| given(&self.ipv6));
        let certificate = self.cert_name.as_deref().unwrap_or_default();
        let pin = certificate.strip_prefix("sha256-raw:");
        let name = if pin.is_some() || certificate.is_empty() {
            &self.host_name
        } else {
            certificate
        };
        RelayServer {
            name: name.to_owned(),
            address: address.unwrap_or_else(|| self.host_name.clone()),
            port: self.derp_port.filter(|port| *port != 0).unwrap_or(443),
            pin: pin.and_then(|pin| HEXLOWER.decode(pin.as_bytes()).ok()?.try_into().ok()),
        }
    }
}

#[derive(Serialize)]
pub struct FilterRule {
    #[serde(rename = "SrcIPs")]
    pub src_ips: Vec<String>,
    #[serde(rename = "DstPorts")]
    pub dst_ports: Vec<NetPortRange>,
    #[serde(rename = "IPProto", skip_serializing_if = "Vec::is_empty")]
    pub ip_proto: Vec<u8>,
}

impl FilterRule {
    pub(super) fn allow_all() -> Self {
        Self {
            src_ips: vec!["*".into()],
            ip_proto: Vec::new(),
            dst_ports: vec![NetPortRange {
                ip: "*".into(),
                ports: PortRange {
                    first: 0,
                    last: u16::MAX,
                },
            }],
        }
    }
}

#[derive(Serialize)]
pub struct NetPortRange {
    #[serde(rename = "IP")]
    pub ip: String,
    #[serde(rename = "Ports")]
    pub ports: PortRange,
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct PortRange {
    pub first: u16,
    pub last: u16,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct UserProfile {
    #[serde(rename = "ID")]
    pub id: i64,
    pub login_name: String,
    pub display_name: String,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct DnsConfig {
    pub proxied: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fallback_resolvers: Option<[Resolver; 1]>,
    pub domains: Vec<String>,
    // An empty resolver list keeps reverse lookups inside the client.
    pub routes: BTreeMap<String, [(); 0]>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub extra_records: Vec<DnsRecord>,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct Resolver {
    pub addr: Ipv4Addr,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct DnsRecord {
    pub name: String,
    pub value: Ipv4Addr,
}

#[derive(Serialize)]
pub struct MapDebug {
    #[serde(rename = "DisableLogTail")]
    pub disable_log_tail: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{from_str, to_string};

    // Stock Linux 1.104.7 requests after Noise decryption in the isolated lab.
    // The capture replaced all keys and client identifiers before writing JSON.
    const REGISTER: &str = include_str!("fixtures/register-1.104.7.json");
    const MAP: &str = include_str!("fixtures/map-1.104.7.json");

    #[test]
    fn reads_registration_and_distinguishes_zero_expiry_from_logout() {
        let req: RegisterRequest = from_str(REGISTER).unwrap();
        assert_eq!(req.node_key, NodeKey([0x11; 32]));
        assert_eq!(req.old_node_key, NodeKey::default());
        assert_eq!(req.auth.unwrap().auth_key, "fixture");
        assert_eq!(req.hostinfo.unwrap().hostname, "node1");
        assert!(!req.ephemeral && req.expiry.is_none());
        let mut logout: serde_json::Value = from_str(REGISTER).unwrap();
        logout.as_object_mut().unwrap().remove("Auth");
        logout["Ephemeral"] = true.into();
        logout["Expiry"] = "1970-01-01T00:02:03Z".into();
        logout["NodeKeySignature"] = "AQID".into();
        let logout = to_string(&logout).unwrap();
        let req: RegisterRequest = from_str(&logout).unwrap();
        assert!(req.ephemeral && req.auth.is_none());
        assert_eq!(req.expiry.as_deref(), Some("1970-01-01T00:02:03Z"));
        let local = logout.replace("1970-01-01T00:02:03Z", "1969-12-31T19:02:03-05:00");
        let req: RegisterRequest = from_str(&local).unwrap();
        assert_eq!(req.expiry.as_deref(), Some("1969-12-31T19:02:03-05:00"));
    }

    #[test]
    fn requests_do_not_need_a_second_version_or_compression_choice() {
        let json = format!(r#"{{"NodeKey":"{}"}}"#, NodeKey([1; 32]));
        assert!(from_str::<RegisterRequest>(&json).is_ok());
        assert!(from_str::<MapRequest>(&json).is_ok());
    }

    #[test]
    fn malformed_auth_is_never_echoed_in_registration_errors() {
        let mut malformed: serde_json::Value = from_str(REGISTER).unwrap();
        malformed["Auth"] = "fixture".into();
        let error = serde_json::from_value::<RegisterRequest>(malformed)
            .err()
            .unwrap();
        assert!(!error.to_string().contains("fixture"));
    }

    #[test]
    fn reads_streaming_and_short_map_requests() {
        let req: MapRequest = from_str(MAP).unwrap();
        assert!(req.keep_alive && req.stream && !req.omit_peers);
        assert_eq!(req.node_key, NodeKey([0x11; 32]));
        assert_eq!(req.disco_key, DiscoKey([0x33; 32]));
        let host = req.hostinfo.unwrap();
        assert_eq!(host.os, "linux");
        assert!(host.ipn_version.starts_with("1.104.7"));
        let short = serde_json::json!({
            "NodeKey":req.node_key, "OmitPeers":true, "Hostinfo":{"NetInfo":{"PreferredDERP":7}},
            "Endpoints":["192.0.2.1:41641","[2001:db8::1]:41641"],"EndpointTypes":[1,2]
        });
        let req: MapRequest = serde_json::from_str(&short.to_string()).unwrap();
        assert_eq!(req.hostinfo.unwrap().net_info.unwrap().preferred_derp, 7);
        assert_eq!(req.endpoints[1].to_string(), "[2001:db8::1]:41641");
        assert!(!req.stream && req.omit_peers);
    }

    #[test]
    fn keeps_the_first_64_readable_endpoints_in_order() {
        let mut entries = vec![
            "".to_owned(),
            "[fe80::1%eth0]:1".into(),
            "[fe80::1%5]:1".into(),
        ];
        entries.extend((1..=65).map(|port| format!("192.0.2.1:{port}")));
        entries.insert(15, "not an address".into());
        for stream in [false, true] {
            let json = serde_json::json!({
                "Version":148, "NodeKey":NodeKey([1; 32]), "Stream":stream, "Endpoints":entries
            });
            let req = from_str::<MapRequest>(&json.to_string()).unwrap();
            let ports: Vec<_> = req.endpoints.iter().map(SocketAddr::port).collect();
            assert_eq!(ports, (1..=64).collect::<Vec<_>>());
        }
    }

    #[test]
    fn skips_nested_non_address_entries_without_building_them() {
        let invalid = format!("{}0{}", "[".repeat(256), "]".repeat(256));
        let json = format!(
            r#"{{"NodeKey":"{}","Endpoints":[{},"192.0.2.1:1"]}}"#,
            NodeKey([1; 32]),
            invalid
        );
        let req = from_str::<MapRequest>(&json).unwrap();
        assert_eq!(
            req.endpoints,
            ["192.0.2.1:1".parse::<SocketAddr>().unwrap()]
        );
    }

    #[test]
    fn stops_storing_after_the_limit_and_reads_the_following_fields() {
        let mut entries = vec![serde_json::json!("192.0.2.1:1"); 65];
        entries.insert(5, serde_json::Value::Null);
        entries.insert(6, serde_json::json!({"unexpected":true}));
        entries.push(serde_json::json!({"ignored":true}));
        let json = format!(
            r#"{{"Version":148,"NodeKey":"{}","Endpoints":{},"OmitPeers":true}}"#,
            NodeKey([1; 32]),
            to_string(&entries).unwrap()
        );
        let req = from_str::<MapRequest>(&json).unwrap();
        assert_eq!(req.endpoints.len(), 64);
        assert!(req.omit_peers);
    }

    #[test]
    fn missing_null_and_empty_lists_all_mean_no_endpoints() {
        let key = NodeKey([1; 32]);
        for stream in [false, true] {
            for suffix in ["", r#","Endpoints":null"#, r#","Endpoints":[]"#] {
                let json =
                    format!(r#"{{"Version":148,"Stream":{stream},"NodeKey":"{key}"{suffix}}}"#);
                let req: MapRequest = from_str(&json).unwrap();
                assert!(req.endpoints.is_empty());
            }
        }
    }

    #[test]
    fn writes_key_and_registration_answers_without_unused_fields() {
        let keys = KeyResponse {
            legacy_public_key: MachineKey::default(),
            public_key: MachineKey([0xab; 32]),
        };
        assert_eq!(
            to_string(&keys).unwrap(),
            format!(
                r#"{{"legacyPublicKey":"mkey:{}","publicKey":"mkey:{}"}}"#,
                "00".repeat(32),
                "ab".repeat(32)
            )
        );
        let registered = RegisterResponse::Registered {
            user: User {
                id: 9,
                display_name: "Pat".into(),
            },
            login: Login {
                id: 9,
                provider: "local".into(),
                login_name: "pat".into(),
                display_name: "Pat".into(),
            },
            machine_authorized: true,
        };
        assert_eq!(
            to_string(&registered).unwrap(),
            r#"{"User":{"ID":9,"DisplayName":"Pat"},"Login":{"ID":9,"Provider":"local","LoginName":"pat","DisplayName":"Pat"},"MachineAuthorized":true}"#
        );
        let denied = RegisterResponse::Refused {
            error: "This server needs an auth key".into(),
        };
        assert_eq!(
            to_string(&denied).unwrap(),
            r#"{"Error":"This server needs an auth key"}"#
        );
    }

    fn node() -> Node {
        Node {
            id: 1,
            stable_id: "n1".into(),
            name: "alpha.example.".into(),
            user: 9,
            key: NodeKey([0x11; 32]),
            machine: MachineKey([0x22; 32]),
            addresses: vec!["100.64.0.1/32".into(), "fd7a:115c:a1e0::1/128".into()],
            created: "2026-12-27T00:00:00Z".into(),
            cap: 148,
            machine_authorized: true,
            ..Default::default()
        }
    }

    const NODE: &str = concat!(
        r#"{"ID":1,"StableID":"n1","Name":"alpha.example.","User":9,"#,
        r#""Key":"nodekey:1111111111111111111111111111111111111111111111111111111111111111","#,
        r#""Machine":"mkey:2222222222222222222222222222222222222222222222222222222222222222","#,
        r#""Addresses":["100.64.0.1/32","fd7a:115c:a1e0::1/128"],"Hostinfo":{},"Created":"2026-12-27T00:00:00Z","#,
        r#""Cap":148,"MachineAuthorized":true}"#
    );

    #[test]
    fn omits_go_zero_values_when_forwarding_hostinfo_and_node_times() {
        let host: Hostinfo = from_str(r#"{"NetInfo":{},"BackendLogID":"test"}"#).unwrap();
        assert_eq!(to_string(&host).unwrap(), r#"{"NetInfo":{}}"#);
        let mut n = node();
        n.created = "0001-01-01T00:00:00Z".into();
        assert_eq!(
            to_string(&n).unwrap(),
            NODE.replace(r#""Created":"2026-12-27T00:00:00Z","#, "")
        );
    }

    #[test]
    fn writes_the_exact_node_and_first_map_answer() {
        assert_eq!(to_string(&node()).unwrap(), NODE);
        let relay = concat!(
            r#"{"Regions":{"7":{"RegionID":7,"RegionCode":"lab","RegionName":"Lab","#,
            r#""Nodes":[{"Name":"7a","RegionID":7,"HostName":"relay.example","IPv4":"192.0.2.3","#,
            r#""IPv6":"none","STUNPort":3478,"DERPPort":443}]}},"omitDefaultRegions":true}"#
        );
        let answer = MapResponse {
            node: Some(node()),
            derp_map: Some(from_str(relay).unwrap()),
            peers: vec![peer()],
            domain: "example".into(),
            packet_filters: BTreeMap::from([("base".into(), vec![FilterRule::allow_all()])]),
            user_profiles: vec![UserProfile {
                id: 9,
                login_name: "pat".into(),
                display_name: "Pat".into(),
            }],
            debug: Some(MapDebug {
                disable_log_tail: true,
            }),
            ..Default::default()
        };
        let expected = [
            r#"{"Node":"#, NODE, r#","DERPMap":"#, relay,
            r#","Peers":["#, PEER, r#"],"Domain":"example","PacketFilters":{"base":[{"SrcIPs":["*"],"DstPorts":[{"IP":"*","Ports":{"First":0,"Last":65535}}]}]},"#,
            r#""UserProfiles":[{"ID":9,"LoginName":"pat","DisplayName":"Pat"}],"Debug":{"DisableLogTail":true}}"#,
        ].concat();
        assert_eq!(to_string(&answer).unwrap(), expected);
    }

    fn peer() -> Node {
        Node {
            id: 2,
            stable_id: "n2".into(),
            name: "beta.example.".into(),
            key: NodeKey([0x44; 32]),
            machine: MachineKey([0x55; 32]),
            disco_key: Some(DiscoKey([0x33; 32])),
            addresses: vec!["100.64.0.2/32".into()],
            endpoints: vec!["192.0.2.1:41641".parse().unwrap()],
            home_derp: 7,
            hostinfo: Hostinfo {
                hostname: "beta".into(),
                ..Default::default()
            },
            online: Some(false),
            ..node()
        }
    }

    const PEER: &str = concat!(
        r#"{"ID":2,"StableID":"n2","Name":"beta.example.","User":9,"#,
        r#""Key":"nodekey:4444444444444444444444444444444444444444444444444444444444444444","#,
        r#""Machine":"mkey:5555555555555555555555555555555555555555555555555555555555555555","#,
        r#""DiscoKey":"discokey:3333333333333333333333333333333333333333333333333333333333333333","#,
        r#""Addresses":["100.64.0.2/32"],"Endpoints":["192.0.2.1:41641"],"HomeDERP":7,"#,
        r#""Hostinfo":{"Hostname":"beta"},"Created":"2026-12-27T00:00:00Z","Cap":148,"#,
        r#""Online":false,"MachineAuthorized":true}"#
    );

    #[test]
    fn sends_full_peers_changes_removals_and_keepalives_separately() {
        let mut answer = MapResponse {
            peers: vec![peer()],
            ..Default::default()
        };
        assert_eq!(
            to_string(&answer).unwrap(),
            format!(r#"{{"Peers":[{PEER}]}}"#)
        );
        answer.peers_changed = std::mem::take(&mut answer.peers);
        assert_eq!(
            to_string(&answer).unwrap(),
            format!(r#"{{"PeersChanged":[{PEER}]}}"#)
        );
        answer.peers_changed.clear();
        answer.peers_removed.push(2);
        assert_eq!(to_string(&answer).unwrap(), r#"{"PeersRemoved":[2]}"#);
        answer.peers_removed.clear();
        answer.keep_alive = true;
        assert_eq!(to_string(&answer).unwrap(), r#"{"KeepAlive":true}"#);
    }
}
