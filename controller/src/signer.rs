use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use nextmini_messages::{InviteProof, QuicCertificates};
use rcgen::{
    BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, PKCS_ECDSA_P256_SHA256,
    PublicKeyData, SignatureAlgorithm, date_time_ymd,
};
use sha2::{Digest, Sha256};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer, pem::PemObject};
use tokio_rustls::rustls::server::ParsedCertificate;

const NAME: &str = "Nextmini signer";
const FILE: &str = "signer.pem";

pub struct Point<'a>(&'a [u8]);

impl<'a> Point<'a> {
    pub fn parse(bytes: &'a [u8]) -> Option<Self> {
        (bytes.len() == 65 && bytes[0] == 4).then_some(Self(bytes))
    }
}

impl PublicKeyData for Point<'_> {
    fn der_bytes(&self) -> &[u8] {
        self.0
    }

    fn algorithm(&self) -> &'static SignatureAlgorithm {
        &PKCS_ECDSA_P256_SHA256
    }
}

pub struct Signer {
    issuer: Issuer<'static, KeyPair>,
    certificate: String,
}

fn params() -> CertificateParams {
    let mut p = CertificateParams::default();
    p.not_before = date_time_ymd(1970, 1, 1);
    p.distinguished_name.push(DnType::CommonName, NAME);
    p.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    p
}

impl Signer {
    pub fn print_invite() -> Result<()> {
        let signer = Self::load_or_create()?;
        let pin = data_encoding::HEXLOWER.encode(&Sha256::digest(signer.der()?));
        let path = Path::new(FILE).canonicalize()?;
        writeln!(std::io::stderr(), "{}", path.display())?;
        writeln!(std::io::stdout(), "nminvite-{pin}-{}", signer.proof().0)?;
        Ok(())
    }

    fn der(&self) -> Result<CertificateDer<'static>> {
        Ok(CertificateDer::from_pem_slice(self.certificate.as_bytes())?)
    }

    pub fn acceptor(&self) -> Result<tokio_rustls::TlsAcceptor> {
        let key = PrivatePkcs8KeyDer::from(self.issuer.key().serialize_der());
        controller::tls::from_der(
            vec![self.der()?],
            key.into(),
            &[&tokio_rustls::rustls::version::TLS13],
        )
    }

    pub fn accepts(&self, presented: &InviteProof) -> bool {
        // Comparing digests avoids exposing a matching prefix of the reusable proof.
        Sha256::digest(&presented.0) == Sha256::digest(self.proof().0)
    }

    pub fn proof(&self) -> InviteProof {
        let digest = Sha256::new()
            .chain_update(b"Nextmini invite v1\0")
            .chain_update(self.issuer.key().serialized_der())
            .finalize();
        InviteProof(data_encoding::HEXLOWER.encode(&digest))
    }

    pub fn generate() -> Result<Self> {
        let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
        let ca = params();
        Ok(Self {
            certificate: ca.self_signed(&key)?.pem(),
            issuer: Issuer::new(ca, key),
        })
    }

    pub fn load_or_create() -> Result<Self> {
        let path = Path::new(FILE);
        let signer = Self::generate()?;
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
        {
            Ok(mut file) => {
                file.write_all(signer.issuer.key().serialize_pem().as_bytes())?;
                file.write_all(signer.certificate.as_bytes())?;
                file.sync_all()?;
                File::open(".")?.sync_all()?;
                tracing::warn!(
                    "Created signer.pem. If it replaces a lost signer, update any invites and restart all nodes"
                );
                Ok(signer)
            }
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                let file = controller::tls::open_private(path)?;
                let hint = "Restore signer.pem from backup, or delete it if no node has joined yet";
                ensure!(file.metadata()?.len() > 0, "signer.pem is empty. {hint}");
                Self::read(file).with_context(|| format!("signer.pem is damaged. {hint}"))
            }
            Err(e) => Err(e).context("Cannot create signer.pem"),
        }
    }

    fn read(file: File) -> Result<Self> {
        let text = std::io::read_to_string(file)?;
        let key = KeyPair::from_pkcs8_pem_and_sign_algo(&text, &PKCS_ECDSA_P256_SHA256)?;
        let certificate = text
            .strip_prefix(&key.serialize_pem())
            .context("Invalid private key")?;
        ensure!(
            certificate.starts_with("-----BEGIN CERTIFICATE-----\n")
                && certificate.ends_with("-----END CERTIFICATE-----\n")
                && certificate.matches("-----BEGIN").count() == 1,
            "Expected one certificate"
        );
        let der = CertificateDer::from_pem_slice(certificate.as_bytes())?;
        let cert = ParsedCertificate::try_from(&der)?;
        ensure!(
            cert.subject_public_key_info().as_ref() == key.subject_public_key_info(),
            "Mismatched signer key"
        );
        Ok(Self {
            issuer: Issuer::new(params(), key),
            certificate: certificate.into(),
        })
    }

    pub fn sign(&self, id: usize, key: &Point<'_>) -> Result<QuicCertificates> {
        let mut leaf = CertificateParams::new(vec![format!("node-{id}")])?;
        leaf.not_before = date_time_ymd(1970, 1, 1);
        Ok(QuicCertificates {
            signer: self.certificate.clone(),
            certificate: leaf.signed_by(key, &self.issuer)?.pem(),
        })
    }
}
