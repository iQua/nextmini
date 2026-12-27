use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use s2n_quic::{Client, Server, client::Connect};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::broadcast;
use tokio::time::timeout;
use tokio_util::task::AbortOnDropHandle;

use super::listener::MAX_PENDING_HANDSHAKES;
use super::quic::QuicServer;
use super::scope::TransportScope;
use super::tcp::TcpServer;
use super::tcp_max::TcpMaxServer;
use super::udp::UdpServer;
use crate::node::config::LocalConfig;
use crate::node::controller::interface::ControllerInterfaceHandle;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::processor::{ProcessorHandle, ProcessorMessage};

const WAIT: Duration = Duration::from_secs(2);

fn reporter() -> ControllerReporterHandle {
    let (controller, _messages) = ControllerInterfaceHandle::test_handle();
    ControllerReporterHandle::new(controller, 60)
}

async fn expect_join(rx: &mut broadcast::Receiver<ProcessorMessage>) {
    assert!(matches!(
        timeout(WAIT, rx.recv()).await.expect("listener blocked on a previous handshake").unwrap(),
        ProcessorMessage::AddNode { scoped_node, .. }
            if scoped_node.remote_node_id == 3 && scoped_node.scope == TransportScope::Tree(1)
    ));
}

async fn listen_tcp() -> (
    SocketAddr,
    broadcast::Receiver<ProcessorMessage>,
    AbortOnDropHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (rx, server) = serve_tcp(listener);
    (addr, rx, server)
}

fn serve_tcp(
    listener: TcpListener,
) -> (broadcast::Receiver<ProcessorMessage>, AbortOnDropHandle<()>) {
    let config = LocalConfig::default();
    let processors = ProcessorHandle::new(config.clone());
    let rx = processors.broadcast_sender().subscribe();
    let server = TcpServer::new(config, processors, reporter());
    let task = tokio::spawn(async move { server.serve(listener).await });
    (rx, AbortOnDropHandle::new(task))
}

#[tokio::test]
async fn tcp_accepts_a_valid_peer_past_silent_and_invalid_handshakes() {
    let (addr, mut rx, _server) = listen_tcp().await;
    let mut idle = TcpStream::connect(addr).await.unwrap();
    idle.write_all(&[0]).await.unwrap();
    let mut invalid = TcpStream::connect(addr).await.unwrap();
    invalid
        .write_all(&[0xff; TransportScope::ENCODED_LEN])
        .await
        .unwrap();
    let mut peer = TcpStream::connect(addr).await.unwrap();
    peer.write_all(&TransportScope::Tree(1).encode_handshake(3))
        .await
        .unwrap();
    expect_join(&mut rx).await;
    assert_eq!(
        timeout(WAIT, invalid.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn tcp_bounds_pending_handshakes_and_releases_slots_after_the_deadline() {
    let (addr, mut rx, _server) = listen_tcp().await;
    let mut pending = Vec::new();
    for _ in 0..MAX_PENDING_HANDSHAKES {
        pending.push(TcpStream::connect(addr).await.unwrap());
    }
    let mut peer = TcpStream::connect(addr).await.unwrap();
    peer.write_all(&TransportScope::Tree(1).encode_handshake(3))
        .await
        .unwrap();
    assert!(
        timeout(Duration::from_millis(100), rx.recv())
            .await
            .is_err(),
        "a handshake started without a free slot"
    );

    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    tokio::time::resume();
    timeout(WAIT, async {
        for mut idle in pending {
            assert_eq!(idle.read(&mut [0]).await.unwrap(), 0);
        }
    })
    .await
    .expect("silent connections outlived the handshake deadline");
    expect_join(&mut rx).await;
}

#[tokio::test]
async fn tcp_admits_every_valid_peer_of_a_burst_above_the_handshake_limit() {
    // Every handshake has arrived before the only worker accepts the first peer.
    let peers = MAX_PENDING_HANDSHAKES + 36;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut streams = Vec::new();
    for id in 1..=peers {
        let mut peer = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        peer.write_all(&TransportScope::Default.encode_handshake(id))
            .await
            .unwrap();
        streams.push(peer);
    }

    let (mut rx, _server) = serve_tcp(listener);
    let mut joined = HashSet::new();
    while joined.len() < peers {
        match timeout(WAIT, rx.recv()).await {
            Ok(Ok(ProcessorMessage::AddNode { scoped_node, .. })) => {
                joined.insert(scoped_node.remote_node_id);
            }
            _ => panic!("only {} of {peers} valid peers joined", joined.len()),
        }
    }
}

#[tokio::test]
async fn max_accepts_a_socks_request_past_partial_max_and_socks_handshakes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = TcpMaxServer::new(ProcessorHandle::new(LocalConfig::default()));
    let _server = AbortOnDropHandle::new(tokio::spawn(async move { server.serve(listener).await }));
    let mut idle_max = TcpStream::connect(addr).await.unwrap();
    idle_max.write_all(&[6, 0]).await.unwrap();
    let mut idle_socks = TcpStream::connect(addr).await.unwrap();
    idle_socks.write_all(&[5, 1]).await.unwrap();
    let mut invalid = TcpStream::connect(addr).await.unwrap();
    invalid.write_all(&[0xff]).await.unwrap();
    let mut peer = TcpStream::connect(addr).await.unwrap();
    peer.write_all(&[5, 1, 0]).await.unwrap();
    let mut response = [0; 2];
    timeout(WAIT, peer.read_exact(&mut response))
        .await
        .expect("max listener blocked")
        .unwrap();
    assert_eq!(response, [5, 0]);
    let [high, low] = addr.port().to_be_bytes();
    peer.write_all(&[5, 1, 0, 1, 127, 0, 0, 1, high, low])
        .await
        .unwrap();
    let mut reply = [0; 10];
    timeout(WAIT, peer.read_exact(&mut reply))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply, [5, 0, 0, 1, 0, 0, 0, 0, 0, 0]);
    assert_eq!(
        timeout(WAIT, invalid.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}

// Use fresh credentials for real loopback QUIC connections, without relying on
// a node's working directory or checking a private key into the test suite.
struct Credentials(std::path::PathBuf);
impl Drop for Credentials {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

fn credentials() -> Credentials {
    let dir = std::env::temp_dir().join(format!("nextmini-quic-{}", rand::random::<u64>()));
    std::fs::create_dir(&dir).unwrap();
    let dir = Credentials(dir);
    let status = std::process::Command::new("openssl")
        .current_dir(&dir.0)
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
        .expect("OpenSSL is required for loopback QUIC tests");
    assert!(status.success());
    dir
}

fn quic_endpoints() -> (Server, Client) {
    let dir = credentials();
    let cert = dir.0.join("server_cert.pem");
    let key = dir.0.join("server_key.pem");
    let server = Server::builder()
        .with_tls((cert.as_path(), key.as_path()))
        .unwrap()
        .with_io("127.0.0.1:0")
        .unwrap()
        .start()
        .unwrap();
    let client = Client::builder()
        .with_tls(cert.as_path())
        .unwrap()
        .with_io("127.0.0.1:0")
        .unwrap()
        .start()
        .unwrap();
    (server, client)
}

async fn quic_join_after(bad_handshake: Option<&[u8]>) {
    let (server, client) = quic_endpoints();
    let addr = server.local_addr().unwrap();
    let config = LocalConfig::default();
    let processors = ProcessorHandle::new(config.clone());
    let mut rx = processors.broadcast_sender().subscribe();
    let listener = QuicServer::new(config, processors, reporter());
    let task = AbortOnDropHandle::new(tokio::spawn(async move { listener.serve(server).await }));
    let connect = || client.connect(Connect::new(addr).with_server_name("Nextmini"));
    let mut first = timeout(WAIT, connect()).await.unwrap().unwrap();
    if let Some(input) = bad_handshake {
        let mut stream = first.open_bidirectional_stream().await.unwrap();
        stream.send(Bytes::copy_from_slice(input)).await.unwrap();
        stream.finish().unwrap();
        let _ = timeout(WAIT, stream.receive())
            .await
            .expect("bad peer did not close");
        assert!(
            !task.is_finished(),
            "one malformed stream stopped the listener"
        );
    }
    let mut peer = timeout(WAIT, connect()).await.unwrap().unwrap();
    let mut stream = peer.open_bidirectional_stream().await.unwrap();
    stream
        .send(Bytes::copy_from_slice(
            &TransportScope::Tree(1).encode_handshake(3),
        ))
        .await
        .unwrap();
    expect_join(&mut rx).await;
}

#[tokio::test]
async fn quic_accepts_a_peer_while_an_earlier_connection_has_no_stream() {
    quic_join_after(None).await;
}

#[tokio::test]
async fn quic_keeps_listening_after_a_short_handshake() {
    quic_join_after(Some(b"abc")).await;
}

#[tokio::test]
async fn quic_keeps_listening_after_an_invalid_scope() {
    quic_join_after(Some(&[0xff; TransportScope::ENCODED_LEN])).await;
}

// The node is compiled both as a binary and as an embeddable library. Exercise
// startup in a child so the binary's fatal error cannot kill the test runner.
#[tokio::test]
async fn occupied_listener_reports_its_address_and_fails_the_node() {
    const CHILD: &str = "NEXTMINI_TEST_OCCUPIED_LISTENER";
    if let Ok(request) = std::env::var(CHILD) {
        tracing_subscriber::fmt().with_ansi(false).init();
        let (kind, addr) = request.split_once(' ').unwrap();
        let cfg = LocalConfig::default();
        let processors = ProcessorHandle::new(cfg.clone());
        match kind {
            "tcp" => {
                TcpServer::new(cfg, processors, reporter())
                    .start_listening(addr)
                    .await
            }
            "max" => TcpMaxServer::new(processors).start_listening(addr).await,
            "udp" => {
                UdpServer::new(cfg, processors, reporter())
                    .start_listening(addr)
                    .await
            }
            "quic" => {
                QuicServer::new(cfg, processors, reporter())
                    .start_listening(addr)
                    .await
            }
            _ => unreachable!(),
        }
        return;
    }

    let dir = credentials();
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    for kind in ["tcp", "max", "udp", "quic"] {
        let addr = if matches!(kind, "tcp" | "max") {
            tcp.local_addr().unwrap()
        } else {
            udp.local_addr().unwrap()
        };
        let output = timeout(
            WAIT,
            tokio::process::Command::new(std::env::current_exe().unwrap())
                .current_dir(&dir.0)
                .args([
                    "occupied_listener_reports_its_address_and_fails_the_node",
                    "--nocapture",
                ])
                .env(CHILD, format!("{kind} {addr}"))
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        let log = String::from_utf8_lossy(&output.stdout);
        assert!(
            log.contains(&addr.to_string()) && log.contains("ERROR"),
            "{kind}: {log}"
        );
        let expected = if option_env!("CARGO_BIN_NAME").is_some() {
            1
        } else {
            0
        };
        assert_eq!(output.status.code(), Some(expected), "{kind}: {log}");
    }
}
