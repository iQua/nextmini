use std::{fmt, net::SocketAddr};

use serde::de::{Error, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use super::keys::{DiscoKey, NodeKey};

// Keep auth keys out of Debug output and out of all serializable types.
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct RegisterRequest {
    pub version: u16,
    pub node_key: NodeKey,
    #[serde(default)]
    pub old_node_key: NodeKey,
    pub auth: Option<RegisterAuth>,
    #[serde(default, deserialize_with = "expiry")]
    pub expiry: Option<String>,
    pub hostinfo: Option<Hostinfo>,
    #[serde(default)]
    pub ephemeral: bool,
}

// Go's zero time means no requested expiry. A past nonzero time means logout.
fn expiry<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    Ok(Option::<String>::deserialize(d)?.filter(|time| time != "0001-01-01T00:00:00Z"))
}

#[derive(Deserialize)]
pub struct RegisterAuth {
    #[serde(rename = "AuthKey", default)]
    pub auth_key: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct MapRequest {
    pub version: u16,
    #[serde(default)]
    pub compress: String,
    #[serde(default)]
    pub keep_alive: bool,
    pub node_key: NodeKey,
    #[serde(default)]
    pub disco_key: DiscoKey,
    #[serde(default)]
    pub stream: bool,
    pub hostinfo: Option<Hostinfo>,
    #[serde(default, deserialize_with = "endpoints")]
    pub endpoints: Option<Vec<SocketAddr>>,
    #[serde(default)]
    pub omit_peers: bool,
}

// Stop reading at the limit instead of first collecting an untrusted list.
fn endpoints<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<SocketAddr>>, D::Error> {
    struct Endpoints;
    impl<'de> Visitor<'de> for Endpoints {
        type Value = Option<Vec<SocketAddr>>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("null or at most 64 endpoints")
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut addresses = Vec::new();
            while let Some(addr) = seq.next_element()? {
                if addresses.len() == 64 {
                    return Err(A::Error::invalid_length(65, &self));
                }
                addresses.push(addr);
            }
            Ok(Some(addresses))
        }
    }
    d.deserialize_any(Endpoints)
}

#[derive(Clone, Default, Deserialize, Serialize)]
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

#[derive(Clone, Deserialize, Serialize)]
pub struct NetInfo {
    #[serde(rename = "PreferredDERP", default)]
    pub preferred_derp: i64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::from_str;

    // Hand-written from Tailscale v1.104.7 control/controlclient/direct.go:704-813
    // and tailcfg/tailcfg.go:890-958,1304-1369. Unsigned first registration.
    const REGISTER: &str = r#"{
        "Version":148,
        "NodeKey":"nodekey:1111111111111111111111111111111111111111111111111111111111111111",
        "OldNodeKey":"nodekey:0000000000000000000000000000000000000000000000000000000000000000",
        "NLKey":"nlpub:2222222222222222222222222222222222222222222222222222222222222222",
        "Auth":{"AuthKey":"fixture"},
        "Expiry":"0001-01-01T00:00:00Z","Followup":"",
        "Hostinfo":{"IPNVersion":"1.104.7","BackendLogID":"test","OS":"linux","Hostname":"alpha"},
        "Ephemeral":true,"NodeKeySignature":null
    }"#;

    // v1.104.7 control/controlclient/direct.go:1043-1059,1092-1141 and
    // tailcfg/tailcfg.go:1128-1135,1389-1398,1436-1548.
    const MAP: &str = r#"{
        "Version":148,"Compress":"zstd","KeepAlive":true,
        "NodeKey":"nodekey:1111111111111111111111111111111111111111111111111111111111111111",
        "DiscoKey":"discokey:3333333333333333333333333333333333333333333333333333333333333333",
        "Stream":true,
        "Hostinfo":{"IPNVersion":"1.104.7","BackendLogID":"test","OS":"linux","Hostname":"alpha","NetInfo":{"PreferredDERP":7}},
        "Endpoints":["192.0.2.1:41641","[2001:db8::1]:41641"],"EndpointTypes":[1,2]
    }"#;

    #[test]
    fn reads_registration_and_distinguishes_zero_expiry_from_logout() {
        let req: RegisterRequest = from_str(REGISTER).unwrap();
        assert_eq!(req.version, 148);
        assert_eq!(req.node_key, NodeKey([0x11; 32]));
        assert_eq!(req.old_node_key, NodeKey::default());
        assert_eq!(req.auth.unwrap().auth_key, "fixture");
        assert_eq!(req.hostinfo.unwrap().hostname, "alpha");
        assert!(req.ephemeral && req.expiry.is_none());
        let logout = REGISTER
            .replace("0001-01-01T00:00:00Z", "1970-01-01T00:02:03Z")
            .replace(r#""Auth":{"AuthKey":"fixture"},"#, "")
            .replace("null", r#""AQID""#);
        let req: RegisterRequest = from_str(&logout).unwrap();
        assert!(req.auth.is_none());
        assert_eq!(req.expiry.as_deref(), Some("1970-01-01T00:02:03Z"));
    }

    #[test]
    fn reads_streaming_and_short_map_requests() {
        let req: MapRequest = from_str(MAP).unwrap();
        assert_eq!(req.version, 148);
        assert_eq!(req.compress, "zstd");
        assert!(req.keep_alive && req.stream && !req.omit_peers);
        assert_eq!(req.node_key, NodeKey([0x11; 32]));
        assert_eq!(req.disco_key, DiscoKey([0x33; 32]));
        let host = req.hostinfo.unwrap();
        assert_eq!(host.os, "linux");
        assert_eq!(host.net_info.unwrap().preferred_derp, 7);
        assert_eq!(req.endpoints.unwrap()[1].to_string(), "[2001:db8::1]:41641");
        let short = MAP.replace(r#""Stream":true"#, r#""OmitPeers":true"#);
        let req: MapRequest = from_str(&short).unwrap();
        assert!(!req.stream && req.omit_peers);
    }

    #[test]
    fn accepts_64_endpoints_and_rejects_the_next() {
        for count in [64, 65] {
            let json = serde_json::json!({
                "Version":148, "NodeKey":NodeKey([1; 32]),
                "Endpoints":vec!["192.0.2.1:41641"; count]
            });
            assert_eq!(
                from_str::<MapRequest>(&json.to_string()).is_ok(),
                count == 64
            );
        }
    }

    #[test]
    fn distinguishes_empty_endpoints_from_absent_or_null() {
        let key = NodeKey([1; 32]);
        for (suffix, expected) in [
            ("", None),
            (r#","Endpoints":null"#, None),
            (r#","Endpoints":[]"#, Some(vec![])),
        ] {
            let json = format!(r#"{{"Version":148,"NodeKey":"{key}"{suffix}}}"#);
            let req: MapRequest = from_str(&json).unwrap();
            assert_eq!(req.endpoints, expected);
        }
    }
}
