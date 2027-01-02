use std::collections::HashSet;
use std::io::Read;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroU16;
use std::path::PathBuf;

use anyhow::{Context, Result, bail, ensure};
use hyper::Uri;
use nextmini_messages::Exit;
use serde::{Deserialize, Deserializer, Serialize};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::pki_types::ServerName;

use super::entry::Network;
use super::messages::{DerpMap, DerpNode};
use super::policy::Policy;

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
enum Login {
    #[default]
    Off,
    Operator,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TailnetConfig {
    pub listen: SocketAddr,
    pub server_url: String,
    pub key_file: PathBuf,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub relays: Option<PathBuf>,
    pub policy: Option<PathBuf>,
    /// The node through which the machines of `entry_user`, or those with a grant in `policy`,
    /// reach Nextmini's nodes.
    pub entry: Option<usize>,
    pub entry_user: Option<String>,
    /// The entry's UDP port for these machines. Without one, it is the number of the link port.
    pub entry_port: Option<NonZeroU16>,
    #[serde(default, deserialize_with = "resolver")]
    pub resolver: Option<Ipv4Addr>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exits: Vec<Exit>,
    node_key_days: Option<i32>,
    #[serde(default)]
    login: Login,
}

fn resolver<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Ipv4Addr>, D::Error> {
    Ipv4Addr::deserialize(d).map(Some).map_err(|_| {
        serde::de::Error::custom(
            "Set tailnet.resolver to an IPv4 address covered by tailnet.exits.",
        )
    })
}

impl std::fmt::Debug for TailnetConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TailnetConfig")
            .field("listen", &self.listen)
            .finish_non_exhaustive()
    }
}

impl TailnetConfig {
    pub(super) fn policy(&self, network: Option<&Network>) -> Result<Option<Policy>> {
        let Some(path) = &self.policy else {
            return Ok(None);
        };
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("Cannot read tailnet.policy {}", path.display()))?;
        Policy::parse(&text, network)
            .map(Some)
            .with_context(|| format!("Invalid tailnet.policy {}", path.display()))
    }

    pub(super) fn node_key_days(&self) -> Result<Option<i32>> {
        ensure!(
            self.node_key_days.is_none_or(|n| (1..=3650).contains(&n)),
            "Set tailnet.node_key_days to a number of days from 1 to 3650"
        );
        Ok(self.node_key_days)
    }

    pub fn login_url(&self) -> Option<String> {
        (self.login == Login::Operator)
            .then(|| format!("{}/login/", self.server_url.trim_end_matches('/')))
    }

    pub(super) fn relays(&self) -> Result<DerpMap> {
        let Some(path) = &self.relays else {
            tracing::info!("No tailnet.relays configured. Clients have no relay or STUN");
            return Ok(DerpMap::default());
        };
        // The controller sends this file to every connecting machine.
        const LIMIT: u64 = 1024 * 1024;
        let mut bytes = Vec::new();
        std::fs::File::open(path)
            .context("Cannot open tailnet.relays")?
            .take(LIMIT + 1)
            .read_to_end(&mut bytes)
            .context("Cannot read tailnet.relays")?;
        ensure!(bytes.len() as u64 <= LIMIT, "tailnet.relays exceeds 1 MiB");
        let mut map: DerpMap = serde_json::from_slice(&bytes).map_err(|e| {
            anyhow::anyhow!(
                "Invalid tailnet.relays at line {}, column {}",
                e.line(),
                e.column()
            )
        })?;
        let label = |s: &str| !s.trim().is_empty() && !s.contains(char::is_control);
        let mut names = HashSet::new();
        ensure!(
            !map.regions.is_empty(),
            "Expected regions in tailnet.relays"
        );
        for (&id, region) in &map.regions {
            // The client encodes HomeDERP as a port on its synthetic relay address.
            ensure!(
                (1..=65535).contains(&id)
                    && region.region_id == id
                    && label(&region.region_code)
                    && label(&region.region_name)
                    && !region.nodes.is_empty(),
                "Invalid tailnet.relays region {id}"
            );
            for (index, node) in region.nodes.iter().enumerate() {
                ensure!(
                    node.region_id == id
                        && label(&node.name)
                        && names.insert(&node.name)
                        && valid_relay(node),
                    "Invalid tailnet.relays node at Regions.{id}.Nodes[{index}]"
                );
            }
        }
        map.omit_default_regions = true;
        Ok(map)
    }

    pub(super) fn tls(&self) -> Result<Option<TlsAcceptor>> {
        let invalid = "Set tailnet.server_url to an http:// or https:// origin";
        let url: Uri = self.server_url.parse().context(invalid)?;
        ensure!(!self.server_url.contains(['@', '#']), invalid);
        let authority = url.authority().context(invalid)?;
        let host = authority.host();
        ensure!(
            self.login == Login::Off || url.scheme_str() == Some("https"),
            "Operator login requires HTTPS for tailnet.server_url"
        );
        ensure!(
            !host.is_empty()
                && (authority.as_str() == host || authority.port_u16().is_some())
                && url.path() == "/"
                && url.query().is_none(),
            invalid
        );
        match (url.scheme_str(), &self.tls_cert, &self.tls_key) {
            (Some("https"), Some(cert), Some(key)) => crate::tls::acceptor(cert, key).map(Some),
            (Some("https"), ..) => bail!("Set both tailnet.tls_cert and tailnet.tls_key for HTTPS"),
            (Some("http"), None, None) => {
                // The stock client switches to HTTPS after an outage for all other hosts.
                let ip = host.trim_matches(['[', ']']).parse::<IpAddr>();
                let private = match ip {
                    Ok(IpAddr::V4(addr)) => addr.is_private() || addr.is_loopback(),
                    Ok(IpAddr::V6(addr)) => addr.is_unique_local() || addr.is_loopback(),
                    Err(_) => host == "localhost",
                };
                ensure!(
                    private,
                    "Use HTTPS for tailnet.server_url unless the host is a private IP, loopback or localhost"
                );
                Ok(None)
            }
            (Some("http"), ..) => {
                bail!("Use https:// in tailnet.server_url or remove both TLS settings")
            }
            _ => bail!(invalid),
        }
    }
}

fn valid_relay(node: &DerpNode) -> bool {
    let stun = node.stun_port.unwrap_or(0);
    if !(-1..=65535).contains(&stun)
        || (node.stun_only && stun == -1)
        || ServerName::try_from(node.host_name.as_str()).is_err()
    {
        return false;
    }
    let host_ip = node.host_name.parse::<IpAddr>().ok();
    let mut enabled = false;
    for (address, v4) in [(&node.ipv4, true), (&node.ipv6, false)] {
        match address.as_deref().unwrap_or("") {
            "none" => continue,
            "" => enabled |= host_ip.is_none_or(|ip| ip.is_ipv4() == v4),
            s if s.parse::<IpAddr>().is_ok_and(|ip| ip.is_ipv4() == v4) => enabled = true,
            _ => return false,
        }
    }
    let cert = node.cert_name.as_deref().unwrap_or("");
    enabled
        && match cert.strip_prefix("sha256-raw:") {
            // The client compares pins to the lowercase hex string verbatim.
            Some(pin) => pin.len() == 64 && data_encoding::HEXLOWER.decode(pin.as_bytes()).is_ok(),
            None => cert.is_empty() || ServerName::try_from(cert).is_ok(),
        }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    fn settings(url: &str) -> TailnetConfig {
        toml::from_str::<Config>(&format!(
            r#"
            [tailnet]
            listen = "127.0.0.1:0"
            server_url = "{url}"
            key_file = "tailnet.key"
        "#
        ))
        .unwrap()
        .tailnet
        .unwrap()
    }

    #[test]
    fn policy_rejects_unknown_or_incomplete_grants_at_their_location() -> Result<()> {
        use serde_json::json;
        let path = std::env::temp_dir().join(format!("policy-{}.json", std::process::id()));
        let mut config = settings("http://localhost");
        assert!(config.policy(None)?.is_none());
        config.policy = Some(path.clone());
        let failure = || format!("{:#}", config.policy(None).err().expect("policy must fail"));
        assert!(failure().contains(&path.display().to_string()));
        let valid = json!({"src":["李","later"], "dst":["autogroup:self"], "ip":["tcp:1"]});
        fs::write(&path, json!({"grants":[valid]}).to_string())?;
        assert!(config.policy(None)?.is_some());
        for text in [
            "{}",
            r#"{"grants":[]}"#,
            r#"{"grants":[],"grants":[]}"#,
            r#"{"grants":[{"src":["*"],"dst":["*"],"ip":["*"]}],"acls":[]}"#,
            r#"{"grants":[[["*"],["*"],["*"]]]}"#,
            r#"[[{"src":["*"],"dst":["*"],"ip":["*"]}]]"#,
        ] {
            fs::write(&path, text)?;
            let error = failure();
            assert!(
                error.contains("grants") || error.contains("line"),
                "{error}"
            );
        }
        for (field, value) in [
            ("src", json!([])),
            ("dst", json!([])),
            ("ip", json!([])),
            ("src", json!(["alice", "*"])),
            ("src", json!(["autogroup:self"])),
            ("dst", json!(["autogroup:member"])),
            ("src", json!(["group:ops"])),
            ("dst", json!(["tag:web"])),
            ("dst", json!(["100.64.0.1"])),
            ("src", json!(["alice*"])),
            ("dst", json!([" "])),
            ("src", json!(["a".repeat(129)])),
            ("unexpected", json!(true)),
        ] {
            let mut grant = valid.clone();
            grant[field] = value.clone();
            fs::write(&path, json!({"grants":[valid,grant]}).to_string())?;
            let error = failure();
            assert!(
                error.contains("grants[1]") && error.contains(field),
                "{error}"
            );
            if value == json!(["alice", "*"]) {
                assert!(error.contains("autogroup:member"), "{error}");
            }
        }
        for port in [
            "tcp:0",
            "tcp:65536",
            "udp:2-1",
            "udp:1-65536",
            "udp:0-1",
            "tcp:+1",
            "tcp:1-2-3",
            "tcp:*",
            "TCP:1",
            "icmp:1",
            "tcp:",
            "80",
            "udp:1 ",
        ] {
            let mut grant = valid.clone();
            grant["ip"] = json!(["*", port]);
            fs::write(&path, json!({"grants":[grant]}).to_string())?;
            assert!(failure().contains("grants[0].ip[1]"), "{port}");
        }
        fs::remove_file(path)?;
        Ok(())
    }

    #[test]
    fn node_keys_last_forever_or_between_one_day_and_ten_years() {
        let mut config = settings("http://localhost");
        assert_eq!(config.node_key_days().unwrap(), None);
        for (days, valid) in [
            (-1, false),
            (0, false),
            (1, true),
            (3650, true),
            (3651, false),
        ] {
            config.node_key_days = Some(days);
            assert_eq!(config.node_key_days().is_ok(), valid, "{days}");
        }
    }

    #[test]
    fn missing_relay_setting_disables_derp_and_stun() -> Result<()> {
        let map = settings("http://localhost").relays()?;
        assert!(map.regions.is_empty() && map.omit_default_regions);
        Ok(())
    }

    #[test]
    fn reads_only_configured_relays_and_checks_every_node() -> Result<()> {
        use serde_json::json;
        let dir = std::env::temp_dir().join(format!("nextmini-relays-{}", std::process::id()));
        fs::create_dir(&dir)?;
        let path = dir.join("relays.json");
        let mut config = settings("http://localhost");
        config.relays = Some(path.clone());
        assert!(config.relays().is_err());
        let valid = json!({"Regions":{"999":{
            "RegionID":999, "RegionCode":"lab", "RegionName":"Testbed",
            "Nodes":[
                {"Name":"999a", "RegionID":999, "HostName":"relay.example", "IPv4":"none",
                 "IPv6":"2001:db8::1", "DERPPort":8443},
                {"Name":"999b", "RegionID":999, "HostName":"192.0.2.1", "IPv4":"192.0.2.1",
                 "IPv6":"none", "STUNPort":-1, "CertName":format!("sha256-raw:{}", "ab".repeat(32))}
            ]
        }}});
        fs::write(&path, valid.to_string())?;
        let map = config.relays()?;
        assert!(map.omit_default_regions);
        assert_eq!(map.regions[&999].nodes.len(), 2);
        let server = |name: &str, address: &str, port, pin| nextmini_messages::RelayServer {
            name: name.into(),
            address: address.into(),
            port,
            pin,
        };
        let servers = vec![
            server("relay.example", "2001:db8::1", 8443, None),
            server("192.0.2.1", "192.0.2.1", 443, Some([0xab; 32])),
        ];
        assert_eq!(map.home(), Some((999, servers)));
        let region = &valid["Regions"]["999"];
        let duplicate = format!(r#"{{"Regions":{{"999":{region},"999":{region}}}}}"#);
        let oversized = valid.to_string().replace("999", "65536");
        let rejected = [duplicate, oversized].map(|text| {
            fs::write(&path, text).unwrap();
            config.relays().is_err()
        });
        for (field, value) in [
            ("Name", json!("999a")),
            ("RegionID", json!(998)),
            ("HostName", json!("https://relay.example")),
            ("CertName", json!("sha256-raw:abc")),
            ("IPv4", json!("::1")),
            ("IPv6", json!("192.0.2.1")),
            ("IPv4", json!("none")),
            ("STUNPort", json!(-2)),
            ("STUNPort", json!(65536)),
            ("DERPPort", json!("example-password")),
            ("DERPPort", json!(65536)),
            ("STUNOnly", json!(true)),
            ("InsecureForTests", json!(true)),
        ] {
            let mut invalid = valid.clone();
            invalid["Regions"]["999"]["Nodes"][1][field] = value;
            fs::write(&path, invalid.to_string())?;
            let error = config.relays().err().expect(field);
            assert!(!format!("{error:?}").contains("example-password"));
        }
        for (field, value) in [
            ("RegionID", json!(1)),
            ("RegionCode", json!("")),
            ("Nodes", json!([])),
        ] {
            let mut invalid = valid.clone();
            invalid["Regions"]["999"][field] = value;
            fs::write(&path, invalid.to_string())?;
            assert!(config.relays().is_err(), "{field}");
        }
        fs::remove_dir_all(dir)?;
        assert_eq!(rejected, [true, true], "duplicate and oversized region IDs");
        Ok(())
    }

    #[test]
    fn operator_login_requires_https_and_rejects_unknown_modes() {
        let parse = |mode: &str| {
            toml::from_str::<TailnetConfig>(&format!(
                "listen='127.0.0.1:0'\nserver_url='http://localhost'\nkey_file='noise'\nlogin='{mode}'"
            ))
        };
        assert!(parse("off").unwrap().tls().is_ok());
        assert!(parse("operator").unwrap().tls().is_err());
        assert!(parse("other").is_err());
    }

    #[test]
    fn plain_http_requires_a_literal_private_or_loopback_host() {
        assert!(toml::from_str::<Config>("").unwrap().tailnet.is_none());
        for host in [
            "10.0.0.9",
            "172.16.0.1",
            "192.168.1.1",
            "127.0.0.2",
            "localhost",
            "[::1]",
            "[fd00::1]",
        ] {
            assert!(
                settings(&format!("http://{host}:8443"))
                    .tls()
                    .unwrap()
                    .is_none()
            );
        }
        for url in [
            "http://control.test",
            "http://192.0.2.1",
            "http://172.32.0.1",
            "http://[2001:db8::1]",
            "http://localhost.example",
            "http://localhost@control.test",
            "http://localhost:invalid",
            "http://127.0.0.1:65536",
            "http://[::1]:",
            "http://127.0.0.1/path",
            "tcp://localhost",
            "control.test",
        ] {
            let error = settings(url).tls().err().unwrap();
            assert!(error.to_string().contains("server_url"), "{url}");
        }
    }

    #[test]
    fn invalid_urls_cannot_leak_credentials_in_diagnostics() {
        let config = settings("http://alice:example-password@localhost");
        assert!(!format!("{config:?}").contains("example-password"));
        assert!(!format!("{:?}", config.tls().err().unwrap()).contains("example-password"));
    }

    #[test]
    fn https_requires_a_readable_matching_cert_and_private_key() -> anyhow::Result<()> {
        let mut config = settings("https://control.test:8443");
        let dir = std::env::temp_dir().join(format!("nextmini-tailnet-tls-{}", std::process::id()));
        fs::create_dir(&dir)?;
        let cert = dir.join("cert.pem");
        let key = dir.join("key.pem");
        assert!(config.tls().is_err());
        config.tls_cert = Some(cert.clone());
        assert!(config.tls().is_err());
        config.tls_key = Some(key.clone());
        assert!(config.tls().is_err());
        let pair = rcgen::generate_simple_self_signed(vec!["control.test".into()])?;
        fs::write(&cert, pair.cert.pem())?;
        assert!(config.tls().is_err());
        let other = rcgen::generate_simple_self_signed(vec!["control.test".into()])?;
        fs::File::create_new(&key)?.set_permissions(fs::Permissions::from_mode(0o600))?;
        fs::write(&key, other.signing_key.serialize_pem())?;
        assert!(config.tls().is_err());
        fs::write(&key, pair.signing_key.serialize_pem())?;
        assert!(config.tls()?.is_some());
        fs::set_permissions(&key, fs::Permissions::from_mode(0o640))?;
        assert!(config.tls().is_err());
        config.tls_cert = None;
        assert!(config.tls().is_err());
        fs::remove_dir_all(dir)?;
        Ok(())
    }
}
