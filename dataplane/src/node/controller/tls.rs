use std::io::ErrorKind::{ConnectionReset, UnexpectedEof};
use std::sync::Arc;

use sha2::{Digest, Sha256};
use tokio::net::TcpStream;
use tokio_rustls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use tokio_rustls::rustls::crypto::{self, WebPkiSupportedAlgorithms, aws_lc_rs};
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use tokio_rustls::rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, Error, InvalidMessage, SignatureScheme,
    version::TLS13,
};
use tokio_rustls::{TlsConnector, client::TlsStream};

pub(super) async fn connect(
    tcp: TcpStream,
    host: &str,
    pin: [u8; 32],
) -> Result<TlsStream<TcpStream>, String> {
    let name = ServerName::try_from(host.to_owned()).map_err(|_| "invalid controller host")?;
    let hint = "TLS handshake failed. Check that the controller has require_invite = true";
    pinned(pin)?.connect(name, tcp).await.map_err(|e| {
        match e.get_ref().and_then(|err| err.downcast_ref::<Error>()) {
            Some(Error::InvalidCertificate(CertificateError::ApplicationVerificationFailure)) => {
                "the controller's certificate doesn't match the invite".into()
            }
            Some(Error::InvalidMessage(InvalidMessage::InvalidContentType)) => hint.into(),
            None if matches!(e.kind(), UnexpectedEof | ConnectionReset) => hint.into(),
            _ => e.to_string(),
        }
    })
}

/// Accepts only the server whose certificate has this SHA-256 hash.
pub(crate) fn pinned(pin: [u8; 32]) -> Result<TlsConnector, String> {
    let provider = aws_lc_rs::default_provider();
    let verifier = PinnedSigner {
        pin,
        algorithms: provider.signature_verification_algorithms,
    };
    let config = ClientConfig::builder_with_provider(provider.into())
        .with_protocol_versions(&[&TLS13])
        .map_err(|e| e.to_string())?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(config)))
}

// The pin identifies the signer across hosts. The handshake must still prove key ownership.
#[derive(Debug)]
struct PinnedSigner {
    pin: [u8; 32],
    algorithms: WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for PinnedSigner {
    fn verify_server_cert(
        &self,
        cert: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        if Sha256::digest(cert).as_slice() != self.pin {
            return Err(CertificateError::ApplicationVerificationFailure.into());
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        crypto::verify_tls12_signature(message, cert, signature, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        crypto::verify_tls13_signature(message, cert, signature, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}
