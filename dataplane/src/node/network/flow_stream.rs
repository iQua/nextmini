//! A separate QUIC connection carries independent, flow-controlled TCP streams.

use std::path::PathBuf;
use std::time::Duration;

use s2n_quic::provider::limits::Limits;
use s2n_quic::{Connection, client::Connect, connection};
use tokio::sync::watch;
use tracing::warn;

use super::quic::{self, StartResult};
use crate::node::home::Home;

const FLOW_WINDOW: u32 = 256 * 1024;
const MAX_FLOWS: u64 = 128;
const HANDSHAKE: Duration = Duration::from_secs(5);

fn limits(window: u32, local: u64, remote: u64) -> StartResult<Limits> {
    Ok(Limits::default()
        .with_max_open_local_bidirectional_streams(local)?
        .with_max_open_remote_bidirectional_streams(remote)?
        .with_max_open_local_unidirectional_streams(0)?
        .with_max_open_remote_unidirectional_streams(0)?
        .with_max_send_buffer_size(window)?
        .with_bidirectional_local_data_window(window.into())?
        .with_bidirectional_remote_data_window(window.into())?
        .with_data_window(u64::from(window) * local.max(remote))?
        .with_max_handshake_duration(HANDSHAKE)?)
}

#[derive(Clone)]
pub struct FlowLink {
    connection: connection::Handle,
    home: Home,
}

pub(crate) fn dial(address: String) -> watch::Receiver<Option<FlowLink>> {
    dial_with(address, FLOW_WINDOW, MAX_FLOWS, ".".into())
}

fn dial_with(
    address: String,
    window: u32,
    count: u64,
    directory: PathBuf,
) -> watch::Receiver<Option<FlowLink>> {
    let (publish, link) = watch::channel(None);
    tokio::spawn(async move {
        let home = match Home::flow() {
            Ok(home) => home,
            Err(error) => return warn!(%address, %error, "Failed to start a flow socket"),
        };
        home.clone().spawn(async move {
            let mut conn = tokio::select! {
                _ = publish.closed() => return,
                result = connect(&address, &home, window, count, &directory) => match result {
                    Ok(conn) => conn,
                    Err(error) => return warn!(%address, %error, "Failed to dial a flow peer"),
                }
            };
            let _ = publish.send(Some(FlowLink {
                connection: conn.handle(),
                home,
            }));
            // Only the client opens streams. Accept therefore wakes on connection loss.
            tokio::select! {
                _ = publish.closed() => {}
                _ = conn.accept_bidirectional_stream() => {}
            }
        });
    });
    link
}

async fn connect(
    address: &str,
    home: &Home,
    window: u32,
    count: u64,
    directory: &std::path::Path,
) -> StartResult<Connection> {
    let addr = address.parse::<std::net::SocketAddr>()?;
    let client = quic::client(Some(home.clone()), limits(window, count, 0)?, directory)?;
    let mut conn = client
        .connect(Connect::new(addr).with_server_name("Nextmini"))
        .await?;
    conn.keep_alive(true)?;
    Ok(conn)
}

#[cfg(test)]
mod tests {
    use super::*;
    use s2n_quic::provider::limits::{self as provider, Provider};
    use std::path::PathBuf;
    use tokio::runtime::Handle;
    use tokio::time::timeout;

    const WAIT: Duration = Duration::from_secs(3);

    #[test]
    fn ordinary_link_limits_are_identical_to_the_implicit_provider() {
        let before = provider::Default::default().start().unwrap();
        let now = Limits::default();
        // This also covers the parameters without getters.
        assert_eq!(format!("{before:?}"), format!("{now:?}"));
        assert_eq!(
            before.advertised_flow_control_limits(),
            now.advertised_flow_control_limits()
        );
    }

    #[test]
    fn only_the_dialer_may_open_up_to_128_flows_with_independent_credit() {
        assert_eq!(FLOW_WINDOW, 256 * 1024);
        assert_eq!(MAX_FLOWS, 128);
        for (local, remote) in [(0, MAX_FLOWS), (MAX_FLOWS, 0)] {
            let flow = limits(FLOW_WINDOW, local, remote).unwrap();
            let advertised = flow.advertised_flow_control_limits();
            assert_eq!(advertised.max_data.as_u64(), 32 * 1024 * 1024);
            assert_eq!(
                advertised.max_open_remote_bidirectional_streams.as_u64(),
                remote
            );
            assert_eq!(
                advertised.max_open_remote_unidirectional_streams.as_u64(),
                0
            );
            assert_eq!(
                advertised.stream_limits.max_data_bidi_local.as_u64(),
                FLOW_WINDOW as u64
            );
            assert_eq!(
                advertised.stream_limits.max_data_bidi_remote.as_u64(),
                FLOW_WINDOW as u64
            );
            assert_eq!(
                flow.stream_limits().max_send_buffer_size.as_u32(),
                FLOW_WINDOW
            );
            assert_eq!(
                flow.max_idle_timeout(),
                Limits::default().max_idle_timeout()
            );
            assert_eq!(
                flow.max_keep_alive_period(),
                Limits::default().max_keep_alive_period()
            );
            assert_eq!(flow.max_handshake_duration(), Duration::from_secs(5));
            assert_eq!(
                flow.stream_batch_size(),
                Limits::default().stream_batch_size()
            );
        }
    }

    // Use a fresh certificate, without changing this process's working directory.
    struct Credentials(PathBuf);

    impl Credentials {
        fn new() -> Self {
            let dir = std::env::temp_dir().join(format!("nextmini-flow-{}", rand::random::<u64>()));
            std::fs::create_dir(&dir).unwrap();
            let credentials = Self(dir);
            let status = std::process::Command::new("openssl")
                .current_dir(&credentials.0)
                .args([
                    "req",
                    "-x509",
                    "-newkey",
                    "ec",
                    "-pkeyopt",
                    "ec_paramgen_curve:prime256v1",
                    "-nodes",
                    "-keyout",
                    "server_key.pem",
                    "-out",
                    "server_cert.pem",
                    "-days",
                    "1",
                    "-subj",
                    "/CN=Nextmini",
                    "-addext",
                    "subjectAltName=DNS:Nextmini",
                    "-addext",
                    "basicConstraints=critical,CA:FALSE",
                ])
                .status()
                .unwrap();
            assert!(status.success());
            credentials
        }
    }

    impl Drop for Credentials {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).unwrap();
        }
    }

    async fn pair(window: u32, count: u64) -> (watch::Receiver<Option<FlowLink>>, Connection) {
        let dir = Credentials::new();
        let mut server = quic::server(
            "127.0.0.1:0".parse().unwrap(),
            None,
            &Default::default(),
            limits(window, 0, count).unwrap(),
            &dir.0,
        )
        .unwrap();
        let mut link = dial_with(
            server.local_addr().unwrap().to_string(),
            window,
            count,
            dir.0.clone(),
        );
        let peer = timeout(WAIT, server.accept()).await.unwrap().unwrap();
        timeout(WAIT, link.changed()).await.unwrap().unwrap();
        (link, peer)
    }

    #[tokio::test]
    async fn a_dial_uses_its_own_socket_thread_and_ends_when_forgotten() {
        let (link, mut peer) = pair(4096, 2).await;
        let home = link.borrow().as_ref().unwrap().home.clone();
        assert_ne!(Handle::current().id(), home.runtime.id());
        let other = link.clone();
        drop(link);
        assert!(other.has_changed().is_ok());
        drop(other);
        let end = timeout(WAIT, peer.accept_bidirectional_stream())
            .await
            .expect("dial stayed open");
        assert!(!matches!(end, Ok(Some(_))));
    }

    #[tokio::test]
    async fn a_closed_connection_releases_the_dial_sender() {
        let (mut link, peer) = pair(4096, 2).await;
        peer.close(1u8.into());
        assert!(timeout(WAIT, link.changed()).await.unwrap().is_err());
    }
}
