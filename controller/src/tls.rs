use std::fs::File;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use tokio_rustls::rustls::{self, ServerConfig, crypto::aws_lc_rs, server::NoServerSessionStorage};

pub fn open_private(path: &Path) -> Result<File> {
    let file =
        File::open(path).with_context(|| format!("Cannot open key file {}", path.display()))?;
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file(),
        "Expected a regular key file at {}",
        path.display()
    );
    ensure!(
        metadata.permissions().mode() & 0o077 == 0,
        "Restrict key file access to its owner with chmod 600 {}",
        path.display()
    );
    Ok(file)
}

pub fn acceptor(cert: &Path, key: &Path) -> Result<tokio_rustls::TlsAcceptor> {
    let chain = CertificateDer::pem_file_iter(cert)
        .with_context(|| format!("Cannot open TLS certificate {}", cert.display()))?
        .collect::<Result<Vec<_>, _>>()
        .context("Provide a PEM certificate chain in tls_cert")?;
    let key = PrivateKeyDer::from_pem_reader(open_private(key)?)
        .map_err(|_| anyhow::anyhow!("Provide a PEM private key in tls_key"))?;
    from_der(chain, key, rustls::DEFAULT_VERSIONS)
}

pub fn from_der(
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    versions: &[&'static rustls::SupportedProtocolVersion],
) -> Result<tokio_rustls::TlsAcceptor> {
    let mut config = ServerConfig::builder_with_provider(aws_lc_rs::default_provider().into())
        .with_protocol_versions(versions)?
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .context("Provide a valid certificate and matching private key in tls_cert and tls_key")?;
    config.session_storage = std::sync::Arc::new(NoServerSessionStorage {});
    config.send_tls13_tickets = 0;
    Ok(tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config)))
}
