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
    // s2n batches MAX_STREAMS and MAX_DATA updates in tenths. Without spare
    // credit, 127 stalled streams can strand the last one or its replacement.
    // The dialer's local QUIC limit still enforces the exact concurrency cap.
    let credit = |n: u64| n + n / 8;
    Ok(Limits::default()
        .with_max_open_local_bidirectional_streams(local)?
        .with_max_open_remote_bidirectional_streams(credit(remote))?
        .with_max_open_local_unidirectional_streams(0)?
        .with_max_open_remote_unidirectional_streams(0)?
        .with_max_send_buffer_size(window)?
        .with_bidirectional_local_data_window(window.into())?
        .with_bidirectional_remote_data_window(window.into())?
        .with_data_window(u64::from(window) * credit(local.max(remote)))?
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
    use bytes::Bytes;
    use futures_util::FutureExt;
    use s2n_quic::provider::limits::{self as provider, Provider};
    use s2n_quic::stream::BidirectionalStream;
    use std::path::PathBuf;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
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
            assert_eq!(advertised.max_data.as_u64(), 36 * 1024 * 1024);
            let streams = flow.stream_limits();
            assert_eq!(
                streams.max_open_local_bidirectional_streams,
                local.try_into().unwrap()
            );
            assert_eq!(
                streams.max_open_local_unidirectional_streams,
                0_u64.try_into().unwrap()
            );
            assert_eq!(
                advertised.max_open_remote_bidirectional_streams.as_u64(),
                if remote == 0 { 0 } else { 144 }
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
        drop(home);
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

    async fn stream(link: &watch::Receiver<Option<FlowLink>>) -> BidirectionalStream {
        let mut link = link.borrow().clone().unwrap();
        timeout(WAIT, link.connection.open_bidirectional_stream())
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn a_full_stream_waits_for_credit_while_the_last_stream_keeps_working() {
        const N: usize = 4096;
        let (link, mut peer) = pair(N as u32, 3).await;
        timeout(WAIT, async {
            let mut stalled = Vec::new();
            for _ in 0..2 {
                let mut sender = stream(&link).await;
                sender.send(Bytes::from(vec![1; N])).await.unwrap();
                let receiver = peer.accept_bidirectional_stream().await.unwrap().unwrap();
                sender.flush().await.unwrap();
                sender.send(Bytes::from(vec![2; N])).await.unwrap();
                assert!(sender.write_u8(3).now_or_never().is_none());
                stalled.push((sender, receiver));
            }
            let mut active = stream(&link).await;
            active.write_u8(0).await.unwrap();
            let mut reading = peer.accept_bidirectional_stream().await.unwrap().unwrap();

            let mut buf = vec![0; N];
            for n in 0..8 {
                active.send(Bytes::from(vec![n; N - 1])).await.unwrap();

                reading.read_exact(&mut buf).await.unwrap();
                assert!(buf.iter().all(|&byte| byte == n));

                active.write_u8(n + 1).await.unwrap();
            }
            for (mut sender, mut receiver) in stalled {
                assert!(sender.write_u8(3).now_or_never().is_none());
                receiver.read_exact(&mut buf).await.unwrap();
                assert_eq!(buf, vec![1; N]);
                sender.write_u8(3).await.unwrap();
                receiver.read_exact(&mut buf).await.unwrap();
                assert_eq!(buf, vec![2; N]);
                assert_eq!(receiver.read_u8().await.unwrap(), 3);
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn one_byte_read_returns_credit_to_a_stalled_stream() {
        let (link, mut peer) = pair(1, 1).await;
        let mut sender = stream(&link).await;
        sender.write_u8(1).await.unwrap();
        let mut receiver = peer.accept_bidirectional_stream().await.unwrap().unwrap();
        sender.flush().await.unwrap();
        sender.write_u8(2).await.unwrap();
        assert!(sender.write_u8(3).now_or_never().is_none());
        assert_eq!(receiver.read_u8().await.unwrap(), 1);
        timeout(WAIT, sender.write_u8(3)).await.unwrap().unwrap();
        assert_eq!(receiver.read_u8().await.unwrap(), 2);
        assert_eq!(receiver.read_u8().await.unwrap(), 3);
    }

    #[tokio::test]
    async fn the_last_of_128_streams_can_transfer_more_than_one_window() {
        let (link, mut peer) = pair(FLOW_WINDOW, MAX_FLOWS).await;
        let mut stalled = Vec::new();
        let window = Bytes::from(vec![7; FLOW_WINDOW as usize]);
        timeout(Duration::from_secs(45), async {
            for _ in 1..MAX_FLOWS {
                let mut sender = stream(&link).await;
                sender.send(window.clone()).await.unwrap();
                let recv = peer.accept_bidirectional_stream().await.unwrap().unwrap();
                sender.flush().await.unwrap();
                sender.send(window.clone()).await.unwrap();
                assert!(sender.write_u8(42).now_or_never().is_none());
                stalled.push((sender, recv));
            }
        })
        .await
        .expect("could not fill all but one stream");
        let mut last = stream(&link).await;
        let mut total = 0;
        // Exceed the spare connection credit several times to exercise MAX_DATA.
        const WINDOWS: usize = 48;
        let result = timeout(Duration::from_secs(15), async {
            let send = async {
                for _ in 0..WINDOWS {
                    last.send(window.clone()).await.unwrap();
                }
                last.close().await.unwrap();
            };
            let drain = async {
                let mut rx = peer.accept_bidirectional_stream().await.unwrap().unwrap();
                while let Some(chunk) = rx.receive().await.unwrap() {
                    total += chunk.len();
                }
            };
            tokio::join!(send, drain)
        })
        .await;
        assert!(result.is_ok(), "last stream stopped at {total} bytes");
        assert_eq!(total, window.len() * WINDOWS);
    }

    #[tokio::test]
    async fn freeing_one_of_128_streams_admits_another() {
        let (link, mut peer) = pair(4096, MAX_FLOWS).await;
        let mut open = Vec::new();
        for _ in 0..MAX_FLOWS {
            let mut sender = stream(&link).await;
            sender.write_u8(1).await.unwrap();
            let recv = peer.accept_bidirectional_stream().await.unwrap().unwrap();
            open.push((sender, recv));
        }
        // Make the peer replenish more than one batch of MAX_STREAMS credit.
        for _ in 0..32 {
            let (mut sender, mut recv) = open.pop().unwrap();
            let mut waiting = std::pin::pin!(stream(&link));
            assert!((&mut waiting).now_or_never().is_none());
            sender.finish().unwrap();
            recv.finish().unwrap();
            assert_eq!(recv.read_u8().await.unwrap(), 1);
            assert!(recv.receive().await.unwrap().is_none());
            assert!(sender.receive().await.unwrap().is_none());
            sender.close().await.unwrap();
            recv.close().await.unwrap();
            drop((sender, recv));
            let mut replacement = waiting.await;
            replacement.write_u8(1).await.unwrap();
            let accepted = peer.accept_bidirectional_stream().await.unwrap().unwrap();
            open.push((replacement, accepted));
        }
    }
}
