use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use anyhow::{Context, Result, bail, ensure};
use hyper::Uri;
use serde::{Deserialize, Serialize};
use tokio_rustls::TlsAcceptor;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TailnetConfig {
    pub listen: SocketAddr,
    pub server_url: String,
    pub key_file: PathBuf,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
}

impl TailnetConfig {
    pub(super) fn tls(&self) -> Result<Option<TlsAcceptor>> {
        let invalid = "Set tailnet.server_url to an http:// or https:// origin";
        let url: Uri = self.server_url.parse().context(invalid)?;
        let host = url.host().context(invalid)?;
        ensure!(
            !host.is_empty()
                && !self.server_url.contains(['@', '#'])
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
            "http://127.0.0.1/path",
            "tcp://localhost",
            "control.test",
        ] {
            let error = settings(url).tls().err().unwrap();
            assert!(error.to_string().contains("server_url"), "{url}");
        }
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
