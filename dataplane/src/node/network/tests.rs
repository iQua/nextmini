use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::time::Duration;

use bytes::Bytes;
use nextmini_messages::{Protocol, RouteForwardingMode, RoutingTableEntry};
use s2n_quic::{Client, Server, client::Connect};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::{broadcast, mpsc};
use tokio::time::timeout;
use tokio_util::task::AbortOnDropHandle;

use super::interface::{LinkPeer, NetworkInterfaceHandle, NetworkStream};
use super::listener::MAX_PENDING_HANDSHAKES;
use super::quic::{QuicServer, socket_io};
use super::scope::TransportScope;
use super::tcp::TcpServer;
use super::tcp_max::TcpMaxServer;
use super::udp::UdpServer;
use crate::node::config::LocalConfig;
use crate::node::controller::interface::ControllerInterfaceHandle;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::packet::Packet;
use crate::node::processor::{ProcessorHandle, ProcessorMessage};
use crate::node::scheduler::sched::SchedulerHandle;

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
    let mut answer = [0; 8];
    timeout(WAIT, invalid.read_exact(&mut answer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer, [7, 2, 0, 0, 0, 0, 0, 0]);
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
async fn a_listener_that_cannot_accept_waits_before_it_tries_again() {
    // `accept` fails at once on a socket that is readable and does not listen.
    let (listener, _) = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (peer, stream) = tokio::join!(
            TcpStream::connect(listener.local_addr().unwrap()),
            listener.accept()
        );
        drop(peer.unwrap());
        stream.unwrap()
    };
    let descriptor = std::os::fd::OwnedFd::from(listener.into_std().unwrap());
    let listener = TcpListener::from_std(descriptor.into()).unwrap();

    let (lines, mut attempts) = mpsc::unbounded_channel();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || LineSender(lines.clone()))
        .finish();
    let _log = tracing::subscriber::set_default(subscriber);
    let server = TcpServer::new(
        LocalConfig::default(),
        ProcessorHandle::new(LocalConfig::default()),
        reporter(),
    );
    let _ = timeout(Duration::from_millis(350), server.serve(listener)).await;
    let mut failed = 0;
    while let Ok(line) = attempts.try_recv() {
        failed += usize::from(line.contains("Failed to accept"));
    }
    assert!((1..=5).contains(&failed), "{failed} attempts");
}

struct LineSender(mpsc::UnboundedSender<String>);
impl std::io::Write for LineSender {
    fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
        let _ = self.0.send(String::from_utf8_lossy(line).into_owned());
        Ok(line.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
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
    let mut peer = socks(addr, addr.port()).await;
    expect_reply(&mut peer, 4).await;
    assert_eq!(
        timeout(WAIT, invalid.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}

async fn socks(addr: SocketAddr, port: u16) -> TcpStream {
    let mut peer = TcpStream::connect(addr).await.unwrap();
    peer.write_all(&[5, 1, 0]).await.unwrap();
    let mut response = [0; 2];
    timeout(WAIT, peer.read_exact(&mut response))
        .await
        .expect("max listener blocked")
        .unwrap();
    assert_eq!(response, [5, 0]);
    let [high, low] = port.to_be_bytes();
    peer.write_all(&[5, 1, 0, 1, 127, 0, 0, 1, high, low])
        .await
        .unwrap();
    peer
}

async fn expect_reply(peer: &mut TcpStream, code: u8) {
    let mut reply = [0; 10];
    timeout(WAIT, peer.read_exact(&mut reply))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply, [5, code, 0, 1, 0, 0, 0, 0, 0, 0]);
}

// The outside client and server both use loopback (ID 1). Only the forward path exists.
async fn max_node(node_id: usize, next: usize, peer: Option<SocketAddr>) -> SocketAddr {
    let processors = ProcessorHandle::new(LocalConfig {
        node_id,
        external_base_addr: [127, 0, 0, 0].into(),
        num_packet_processors: 1,
        ..Default::default()
    });
    if let Some(addr) = peer {
        processors.add_node_address(next, addr.to_string()).await;
    }
    processors
        .update_routing_table(vec![RoutingTableEntry {
            route_id: 7,
            src_node_id: 1,
            dst_node_id: 1,
            next_hops: vec![next],
            forward_mode: RouteForwardingMode::Unicast,
        }])
        .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { TcpMaxServer::new(processors).serve(listener).await });
    addr
}

#[tokio::test]
async fn max_socks_reports_the_outside_connection_directly_and_over_two_and_three_nodes() {
    let mut entry = max_node(4, 1, None).await;
    for node in (2..=4).rev() {
        if node != 4 {
            entry = max_node(node, node + 1, Some(entry)).await;
        }
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = server.local_addr().unwrap().port();
        let mut client = socks(entry, port).await;
        let (mut socket, _) = timeout(WAIT, server.accept()).await.unwrap().unwrap();
        socket.write_u8(42).await.unwrap();
        expect_reply(&mut client, 0).await;
        assert_eq!(client.read_u8().await.unwrap(), 42);
        client.write_u8(99).await.unwrap();
        assert_eq!(socket.read_u8().await.unwrap(), 99);
        drop(server);
        expect_reply(&mut socks(entry, port).await, 5).await;
    }
}

#[tokio::test]
async fn max_socks_keeps_listening_while_seventy_flows_wait_for_the_last_node() {
    let last = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay = max_node(3, 4, Some(last.local_addr().unwrap())).await;
    let entry = max_node(2, 3, Some(relay)).await;
    let mut pending = Vec::new();
    timeout(WAIT, async {
        for _ in 0..=70 {
            let client = socks(entry, last.local_addr().unwrap().port()).await;
            let (mut peer, _) = last.accept().await.unwrap();
            assert_eq!(
                client.try_read(&mut [0]).unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
            let mut bytes = [0; 42];
            peer.read_exact(&mut bytes).await.unwrap();
            assert_eq!((bytes[7], bytes[13], bytes[29]), (7, 63, 2));
            pending.push((client, peer));
        }
    })
    .await
    .unwrap();
    let (mut client, mut peer) = pending.pop().unwrap();
    peer.write_all(&[0, 42]).await.unwrap();
    expect_reply(&mut client, 0).await;
    assert_eq!(client.read_u8().await.unwrap(), 42);
    for (code, expected) in [(1, 1), (2, 2), (4, 4), (5, 5), (255, 1)] {
        let (mut client, mut peer) = pending.pop().unwrap();
        peer.write_u8(code).await.unwrap();
        expect_reply(&mut client, expected).await;
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(11)).await;
    tokio::time::resume();
    expect_reply(&mut pending[0].0, 1).await;
}

#[tokio::test]
async fn max_rejects_wrong_endpoints_and_forms_before_dialing() {
    use crate::node::header::{CONTROL, Header, TEST_HEADER};
    let local = max_node(1, 1, None).await;
    let exit = max_node(2, 1, None).await;
    let relay = max_node(3, 2, Some(exit)).await;
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let [hi, lo] = server.local_addr().unwrap().port().to_be_bytes();
    let header = Header {
        kind: CONTROL,
        path: 7,
        destination: 1,
        ..TEST_HEADER
    };
    let wrong_source = Header {
        source: 9,
        ..header
    };
    for (addr, form, dst, h, expected) in [
        (local, 2, 1, header, Some(2)),
        (exit, 2, 9, header, Some(4)),
        (exit, 3, 1, header, None),
        (relay, 2, 1, Header { hops: 1, ..header }, Some(4)),
        (relay, 2, 1, Header { path: 8, ..header }, Some(4)),
        (relay, 3, 1, Header { path: 8, ..header }, None),
        (relay, 2, 1, wrong_source, Some(4)),
    ] {
        let mut peer = TcpStream::connect(addr).await.unwrap();
        peer.write_u8(6).await.unwrap();
        peer.write_all(&h.to_bytes()).await.unwrap();
        peer.write_all(&[form, 127, 0, 0, 1, 127, 0, 0, dst, 1, 2, hi, lo])
            .await
            .unwrap();
        let mut reply = Vec::new();
        timeout(WAIT, peer.read_to_end(&mut reply))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply, expected.as_slice());
    }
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

fn quic_endpoints(home: Option<crate::node::home::Home>) -> (Server, Client) {
    let dir = credentials();
    let cert = dir.0.join("server_cert.pem");
    let key = dir.0.join("server_key.pem");
    let server = Server::builder()
        .with_tls((cert.as_path(), key.as_path()))
        .unwrap()
        .with_io(socket_io("127.0.0.1:0".parse().unwrap(), home.clone()).unwrap())
        .unwrap()
        .start()
        .unwrap();
    let client = Client::builder()
        .with_tls(cert.as_path())
        .unwrap()
        .with_io(socket_io("127.0.0.1:0".parse().unwrap(), home).unwrap())
        .unwrap()
        .start()
        .unwrap();
    (server, client)
}

async fn quic_join_after(bad_handshake: Option<&[u8]>) {
    let (server, client) = quic_endpoints(None);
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

struct Node {
    config: LocalConfig,
    processors: ProcessorHandle,
    messages: broadcast::Receiver<ProcessorMessage>,
    addr: SocketAddr,
    // Trusts this node's certificate, so it belongs to the peer that dials.
    quic_client: Option<Client>,
}

type ServerTask = Pin<Box<dyn Future<Output = ()> + Send>>;

impl Node {
    // Peers can dial the node at once, but it accepts them only when the task runs.
    async fn bind(node_id: usize, protocol: Protocol) -> (Self, ServerTask) {
        let config = LocalConfig {
            node_id,
            protocol: protocol.clone(),
            num_packet_processors: 2,
            ..Default::default()
        };
        let processors = ProcessorHandle::new(config.clone());
        let messages = processors.broadcast_sender().subscribe();
        let mut quic_client = None;
        let (addr, server): (_, ServerTask) = match protocol {
            Protocol::Tcp => {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let server = TcpServer::new(config.clone(), processors.clone(), reporter());
                (addr, Box::pin(async move { server.serve(listener).await }))
            }
            Protocol::Udp => {
                let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
                let addr = socket.local_addr().unwrap();
                let server = UdpServer::new(config.clone(), processors.clone(), reporter());
                (addr, Box::pin(async move { server.serve(socket).await }))
            }
            Protocol::Quic => {
                let (endpoint, client) = quic_endpoints(None);
                quic_client = Some(client);
                let addr = endpoint.local_addr().unwrap();
                let server = QuicServer::new(config.clone(), processors.clone(), reporter());
                (addr, Box::pin(async move { server.serve(endpoint).await }))
            }
        };
        let node = Self {
            config,
            processors,
            messages,
            addr,
            quic_client,
        };
        (node, server)
    }

    async fn dial(&self, peer: &Node) {
        let config = self.config.clone();
        let processors = self.processors.clone();
        let peer_id = peer.config.node_id;
        let scope = TransportScope::Default;
        let interface = if let Some(client) = &peer.quic_client {
            // The node's own QUIC client reads its certificate from the working directory.
            let connect = Connect::new(peer.addr).with_server_name("Nextmini");
            let mut connection = client.connect(connect).await.unwrap();
            let mut stream = connection.open_bidirectional_stream().await.unwrap();
            let handshake = scope.encode_handshake(config.node_id);
            stream
                .send(Bytes::copy_from_slice(&handshake))
                .await
                .unwrap();
            let stream = NetworkStream::Quic(stream);
            NetworkInterfaceHandle::new(
                config,
                stream,
                processors,
                reporter(),
                LinkPeer::Dialed(peer_id),
                scope,
            )
            .await
        } else {
            let addr = peer.addr.to_string();
            NetworkInterfaceHandle::new_as_client(
                config,
                peer_id,
                addr,
                scope,
                processors,
                reporter(),
            )
            .await
        };
        let scheduler = SchedulerHandle::new(self.config.clone(), interface);
        self.processors.add_node(peer_id, scope, scheduler).unwrap();
    }

    // An unread message holds a scheduler, which would keep a replaced link alive.
    async fn link_added(&mut self) {
        assert!(matches!(
            timeout(WAIT, self.messages.recv()).await,
            Ok(Ok(ProcessorMessage::AddNode { .. }))
        ));
    }

    fn address(&self) -> Ipv4Addr {
        (u32::from(self.config.user_space_base_addr) + self.config.node_id as u32).into()
    }

    async fn delivers_to(&self, peer: &Node) {
        let packet =
            Packet::build_ipv4_tcp_packet(self.address(), 4000, peer.address(), 5000, b"payload");
        let (sender, mut delivered) = mpsc::channel(1);
        peer.processors
            .connect_user_space_sender(packet.flow_id, sender);
        for node in [self, peer] {
            let route = RoutingTableEntry {
                route_id: 1,
                next_hops: vec![peer.config.node_id],
                src_node_id: self.config.node_id,
                dst_node_id: peer.config.node_id,
                forward_mode: RouteForwardingMode::Unicast,
            };
            node.processors.update_routing_table(vec![route]).await;
            node.processors.sync_workers().await;
        }
        self.processors.process_packet(packet.clone()).await;
        let (from, to) = (self.config.node_id, peer.config.node_id);
        let received = timeout(WAIT, delivered.recv())
            .await
            .unwrap_or_else(|_| panic!("node {from} lost its link to node {to}"));
        assert_eq!(received.unwrap().bytes(), packet.bytes());
    }
}

// Each node registers its own dial before its peer's link arrives. The second
// link replaces the first at both ends, so each node sends on the link that the
// other one has replaced.
async fn simultaneous_dials_deliver_both_ways(protocol: Protocol) {
    let (mut a, a_server) = Node::bind(1, protocol.clone()).await;
    let (mut b, b_server) = Node::bind(2, protocol).await;
    tokio::join!(a.dial(&b), b.dial(&a));
    a.link_added().await;
    b.link_added().await;
    let _servers = [a_server, b_server].map(|server| AbortOnDropHandle::new(tokio::spawn(server)));
    a.link_added().await;
    b.link_added().await;
    a.delivers_to(&b).await;
    b.delivers_to(&a).await;
}

#[tokio::test]
async fn nodes_that_dial_each_other_over_tcp_deliver_both_ways() {
    simultaneous_dials_deliver_both_ways(Protocol::Tcp).await;
}

#[tokio::test]
async fn nodes_that_dial_each_other_over_udp_deliver_both_ways() {
    simultaneous_dials_deliver_both_ways(Protocol::Udp).await;
}

#[tokio::test]
async fn nodes_that_dial_each_other_over_quic_deliver_both_ways() {
    simultaneous_dials_deliver_both_ways(Protocol::Quic).await;
}

#[cfg(target_os = "linux")]
async fn assert_stopped(task: tokio::task::JoinHandle<()>) {
    let result = timeout(WAIT, task).await.expect("runtime still running");
    assert!(result.unwrap_err().is_cancelled());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_socket_off_the_lanes_thread_lives_until_its_endpoint_drains() {
    use crate::node::home;
    let config = LocalConfig {
        protocol: Protocol::Quic,
        ..Default::default()
    };
    let homes = home::channel(&config).unwrap();
    let (server, client, stopped) = home::on_socket(Some(&homes), |socket| async {
        let (server, client) = quic_endpoints(socket);
        (server, client, tokio::spawn(std::future::pending::<()>()))
    })
    .await
    .unwrap();
    let addr = server.local_addr().unwrap();
    let connect = client.connect(Connect::new(addr).with_server_name("Nextmini"));
    let connection = timeout(WAIT, connect).await.unwrap().unwrap();
    connection.close(0u32.into());
    drop((connection, client, server));
    assert_stopped(stopped).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_dead_home_keeps_routing_until_redial_and_threads_end_with_the_node() {
    use crate::node::home;

    let (a, _) = Node::bind(1, Protocol::Quic).await;
    let (mut b, server) = Node::bind(2, Protocol::Quic).await;
    let _server = AbortOnDropHandle::new(tokio::spawn(server));
    a.dial(&b).await;
    b.link_added().await;
    let homes = a.processors.homes().unwrap();
    let other = b.processors.homes().unwrap().subscribe();

    // Close the newest link at the peer. The runtime's pending task is
    // cancelled on shutdown and does not itself hold a lease.
    let dial = || {
        let processors = a.processors.clone();
        home::on_socket(Some(homes), move |socket| async move {
            let socket = socket.unwrap();
            let (mut server, client) = quic_endpoints(Some(socket.clone()));
            let addr = server.local_addr().unwrap();
            let connect = Connect::new(addr).with_server_name("Nextmini");
            let connection = client.connect(connect).await.unwrap();
            let peer = server.accept().await.unwrap();
            socket.established(processors.homes().unwrap());
            processors.sync_workers().await;
            peer.close(0u32.into());
            drop(connection);
            let stopped = tokio::spawn(std::future::pending::<()>());
            (socket.runtime.id(), stopped)
        })
    };
    let (old, stopped) = timeout(WAIT, dial()).await.unwrap().unwrap();
    a.delivers_to(&b).await;
    assert!(!stopped.is_finished());
    let (new, last) = timeout(WAIT, dial()).await.unwrap().unwrap();
    assert_ne!(new, old);
    assert_eq!(homes.borrow().as_ref().unwrap().runtime.id(), new);
    assert_stopped(stopped).await;
    a.delivers_to(&b).await;
    assert!(!other.has_changed().unwrap());
    homes.send_replace(None);
    assert_stopped(last).await;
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

#[test]
fn link_hello_encodes_node_and_tree_in_eight_bytes() {
    for (scope, value) in [
        (TransportScope::Default, [0, 0]),
        (TransportScope::Tree(0), [0, 1]),
        (TransportScope::Tree(255), [1, 0]),
    ] {
        let hello = scope.encode_handshake(0x123456);
        assert_eq!(
            hello.as_slice(),
            &[7, 2, value[0], value[1], 0, 0x12, 0x34, 0x56]
        );
        assert_eq!(
            TransportScope::decode_handshake(&hello),
            Some((0x123456, scope))
        );
        for (index, byte) in [(0, 6), (1, 1), (1, 3), (2, 2), (4, 1)] {
            let mut invalid = hello;
            invalid[index] = byte;
            assert!(TransportScope::decode_handshake(&invalid).is_none());
        }
    }
}

const OLD_HELLO: &[u8] = &[0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0];
const VERSION_ONE: &[u8] = &[7, 1, 0, 0, 0, 0, 0, 3];

#[tokio::test]
async fn bad_udp_hellos_share_one_warning_before_a_valid_hello() {
    let (_guard, mut lines) = capture_logs();
    let (mut node, serve) = Node::bind(1, Protocol::Udp).await;
    let _server = AbortOnDropHandle::new(tokio::spawn(serve));
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    for _ in 0..10 {
        peer.send_to(VERSION_ONE, node.addr).await.unwrap();
    }
    let hello = TransportScope::Tree(1).encode_handshake(3);
    peer.send_to(&hello, node.addr).await.unwrap();
    expect_join(&mut node.messages).await;
    assert_eq!(read_log(&mut lines).matches("WARN").count(), 1);
}

fn capture_logs() -> (
    tracing::subscriber::DefaultGuard,
    mpsc::UnboundedReceiver<String>,
) {
    let (tx, lines) = mpsc::unbounded_channel();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || LineSender(tx.clone()))
        .finish();
    (tracing::subscriber::set_default(subscriber), lines)
}

fn read_log(lines: &mut mpsc::UnboundedReceiver<String>) -> String {
    let mut log = String::new();
    while let Ok(line) = lines.try_recv() {
        log.push_str(&line);
    }
    log
}

async fn check_incompatible_peer(protocol: Protocol, hello: &[u8]) {
    let (_log, mut lines) = capture_logs();
    let (node, serve) = Node::bind(1, protocol).await;
    let _server = AbortOnDropHandle::new(tokio::spawn(serve));
    let mut data = hello.to_vec();
    let packet =
        Packet::build_ipv4_tcp_packet([10, 0, 0, 3].into(), 4000, node.address(), 5000, b"old");
    let (tx, mut delivered) = mpsc::channel(1);
    node.processors
        .connect_user_space_sender(packet.flow_id, tx);
    node.processors
        .update_routing_table(vec![RoutingTableEntry {
            route_id: 1,
            src_node_id: 3,
            dst_node_id: 1,
            next_hops: vec![1],
            forward_mode: RouteForwardingMode::Unicast,
        }])
        .await;
    node.processors.sync_workers().await;
    let joins = node.processors.broadcast_sender().subscribe();
    data.extend_from_slice(&(packet.packet_size as u32).to_be_bytes());
    data.extend_from_slice(packet.bytes());
    async fn check(
        mut stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
        data: &[u8],
    ) {
        stream.write_all(data).await.unwrap();
        let mut answer = [0; 8];
        stream.read_exact(&mut answer).await.unwrap();
        assert_eq!(answer, [7, 2, 0, 0, 0, 0, 0, 1]);
        assert!(!matches!(stream.read(&mut [0]).await, Ok(1)));
    }
    if let Some(client) = &node.quic_client {
        let mut conn = client
            .connect(Connect::new(node.addr).with_server_name("Nextmini"))
            .await
            .unwrap();
        check(conn.open_bidirectional_stream().await.unwrap(), &data).await;
    } else {
        check(TcpStream::connect(node.addr).await.unwrap(), &data).await;
    }
    assert!(joins.is_empty(), "a bad hello installed a scheduler");
    assert!(delivered.try_recv().is_err());
    let log = read_log(&mut lines);
    assert!(
        log.contains("local_version=2")
            && log.contains(&format!("peer_version={}", hello[1]))
            && log.contains("peer_node=3"),
        "{log}"
    );
}

#[tokio::test]
async fn incompatible_tcp_hello_is_answered_and_closed_without_delivery() {
    for hello in [VERSION_ONE, OLD_HELLO] {
        timeout(WAIT, check_incompatible_peer(Protocol::Tcp, hello))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn incompatible_quic_hello_is_answered_and_closed_without_delivery() {
    for hello in [VERSION_ONE, OLD_HELLO] {
        timeout(WAIT, check_incompatible_peer(Protocol::Quic, hello))
            .await
            .unwrap();
    }
}

async fn dial_tcp() -> (
    TcpStream,
    NetworkInterfaceHandle,
    mpsc::Receiver<crate::node::processor::ProcessorPacket>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = LocalConfig {
        node_id: 1,
        protocol: Protocol::Tcp,
        ..Default::default()
    };
    let (processors, packets) = ProcessorHandle::new_sequential_stub_for_test(config.clone());
    let link = NetworkInterfaceHandle::new_as_client(
        config,
        3,
        listener.local_addr().unwrap().to_string(),
        TransportScope::Default,
        processors,
        reporter(),
    )
    .await;
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut hello = [0; 8];
    stream.read_exact(&mut hello).await.unwrap();
    assert_eq!(hello, [7, 2, 0, 0, 0, 0, 0, 1]);
    (stream, link, packets)
}

#[tokio::test]
async fn tcp_probes_and_data_share_one_header_history_across_writes() {
    use crate::node::header::{CONTROL, Header, PROBE, TEST_HEADER};
    use crate::node::processor::ProcessorPacket;

    let (mut peer, mut link, mut received) = dial_tcp().await;
    peer.write_all(&TransportScope::Default.encode_handshake(3))
        .await
        .unwrap();
    let mut data =
        Packet::build_ipv4_tcp_packet([10, 0, 0, 1].into(), 1, [10, 0, 0, 3].into(), 2, b"a");
    data.envelope.header = Some(TEST_HEADER);
    let mut payload = vec![0; 18];
    payload[0] = PROBE;
    let control = Header {
        kind: CONTROL,
        path: 0,
        ..TEST_HEADER
    };
    let probe = Packet::from_link(control, TransportScope::Default, payload.into());
    let mut expected = Vec::new();
    for (packet, repeated) in [
        (&data, false),
        (&data, true),
        (&probe, false),
        (&probe, true),
        (&data, false),
    ] {
        link.send(vec![packet.clone()]).await.unwrap();
        if repeated {
            expected.extend((0x8000_0000 | packet.packet_size as u32).to_be_bytes());
        } else {
            expected.extend(((Header::LEN + packet.packet_size) as u32).to_be_bytes());
            expected.extend(packet.envelope.header.unwrap().to_bytes());
        }
        expected.extend(packet.bytes());
    }
    let mut bytes = vec![0; expected.len()];
    timeout(WAIT, peer.read_exact(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bytes, expected);
    peer.write_all(&bytes).await.unwrap();
    for _ in 0..3 {
        let Some(ProcessorPacket::ProcessPacket(packet)) =
            timeout(WAIT, received.recv()).await.unwrap()
        else {
            panic!("missing packet")
        };
        assert_eq!(packet.envelope, data.envelope);
        assert_eq!(packet.bytes(), data.bytes());
    }
}

#[tokio::test]
async fn a_max_relay_forwards_on_the_packet_link_with_one_less_hop() {
    use crate::node::header::{Header, TEST_HEADER};
    let config = LocalConfig {
        node_id: 1,
        num_packet_processors: 2,
        operating_mode: nextmini_messages::OperatingMode::Max,
        ..Default::default()
    };
    let relay = ProcessorHandle::new(config.clone());
    let (mut peer, link, _rx) = dial_tcp().await;
    let scope = TransportScope::Default;
    peer.write_all(&scope.encode_handshake(3)).await.unwrap();
    relay
        .add_node(3, scope, SchedulerHandle::new(config, link))
        .unwrap();
    relay
        .update_routing_table(vec![RoutingTableEntry {
            route_id: 1,
            src_node_id: 2,
            dst_node_id: 3,
            next_hops: vec![3],
            forward_mode: RouteForwardingMode::Unicast,
        }])
        .await;
    relay.sync_workers().await;
    let header = Header {
        source: 2,
        destination: 3,
        ..TEST_HEADER
    };
    let mut ip =
        Packet::build_ipv4_tcp_packet([10, 0, 0, 2].into(), 1, [10, 0, 0, 3].into(), 2, b"data");
    ip.envelope.header = Some(header);
    relay.process_packet(ip.clone()).await;
    let mut reader = Default::default();
    let read = super::framing::read_record(&mut peer, scope, &mut reader);
    let got = timeout(WAIT, read).await.unwrap().unwrap();
    assert_eq!(got.bytes(), ip.bytes());
    assert_eq!(got.envelope.header, Some(Header { hops: 63, ..header }));
}

#[tokio::test]
async fn a_peer_closing_before_its_hello_answer_warns_once() {
    let (_guard, mut lines) = capture_logs();
    let (peer, _link, mut packets) = dial_tcp().await;
    drop(peer);
    assert!(timeout(WAIT, packets.recv()).await.unwrap().is_none());
    let log = read_log(&mut lines);
    let reason = "node 3, it closed the link before answering; it may run an older version";
    assert_eq!(log.matches(reason).count(), 1, "{log}");
}

#[tokio::test]
async fn dialer_logs_wrong_hello_and_closes_the_link() {
    let (_log, mut lines) = capture_logs();
    for reply in [
        VERSION_ONE,
        OLD_HELLO,
        &[7, 2, 0, 0, 0, 0, 0, 4],
        &[7, 2, 0, 1, 0, 0, 0, 3],
    ] {
        let (mut peer, link, mut packets) = dial_tcp().await;
        let _scheduler = SchedulerHandle::new(LocalConfig::default(), link);
        peer.write_all(reply).await.unwrap();
        assert!(!matches!(
            timeout(WAIT, peer.read(&mut [0])).await.unwrap(),
            Ok(1)
        ));
        assert!(packets.try_recv().is_err());
        let log = read_log(&mut lines);
        assert!(
            log.contains("local_version=2")
                && log.contains(&format!("peer_version={}", reply[1]))
                && log.contains("expected_node=3"),
            "{log}"
        );
    }
}

#[tokio::test]
async fn dialer_sends_at_once_and_accepts_a_hello_after_six_seconds() {
    use crate::node::processor::ProcessorPacket;
    let (_log, mut lines) = capture_logs();
    let (mut peer, mut link, mut packets) = dial_tcp().await;
    let mut packet = Packet::build_ipv4_tcp_packet(
        [10, 0, 0, 1].into(),
        4000,
        [10, 0, 0, 3].into(),
        5000,
        b"early",
    );
    packet.envelope.header = Some(crate::node::header::TEST_HEADER);
    link.send(vec![packet.clone()]).await.unwrap();
    let mut frame = vec![0; 32 + packet.packet_size];
    timeout(WAIT, peer.read_exact(&mut frame))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&frame[32..], packet.bytes());
    tokio::time::pause();
    let start = tokio::time::Instant::now();
    let delay = Duration::from_secs(6);
    timeout(delay, async {
        while !lines
            .recv()
            .await
            .unwrap()
            .contains("node 3 hasn't answered")
        {}
    })
    .await
    .expect("missing warning after five seconds of silence");
    assert!(start.elapsed() >= Duration::from_secs(4));
    tokio::time::advance(delay.saturating_sub(start.elapsed())).await;
    tokio::time::resume();
    peer.write_all(&[7, 2, 0, 0, 0, 0, 0, 3]).await.unwrap();
    peer.write_all(&frame).await.unwrap();
    let Some(ProcessorPacket::ProcessPacket(received)) =
        timeout(WAIT, packets.recv()).await.unwrap()
    else {
        panic!("lost response")
    };
    assert_eq!(received.bytes(), packet.bytes());
}

#[tokio::test]
async fn a_tree_hello_keeps_the_main_link_for_the_same_peer() {
    let (mut a, server) = Node::bind(1, Protocol::Tcp).await;
    let (b, _) = Node::bind(2, Protocol::Tcp).await;
    let _server = AbortOnDropHandle::new(tokio::spawn(server));
    b.dial(&a).await;
    a.link_added().await;
    let mut tree = TcpStream::connect(a.addr).await.unwrap();
    tree.write_all(&[7, 2, 0, 1, 0, 0, 0, 2]).await.unwrap();
    let mut answer = [0; 8];
    timeout(WAIT, tree.read_exact(&mut answer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer, [7, 2, 0, 1, 0, 0, 0, 1]);
    a.link_added().await;
    a.delivers_to(&b).await;
}

#[tokio::test]
async fn link_writer_counts_and_discards_unrouted_packets() {
    let (_log, mut lines) = capture_logs();
    let (mut peer, mut link, _) = dial_tcp().await;
    peer.write_all(&[7, 2, 0, 0, 0, 0, 0, 3]).await.unwrap();
    let packet =
        Packet::build_ipv4_tcp_packet([10, 0, 0, 1].into(), 1, [10, 0, 0, 3].into(), 2, b"a");
    let mut batch = vec![packet.clone(); 4];
    let mut good = packet.clone();
    good.envelope.header = Some(crate::node::header::TEST_HEADER);
    batch.push(good);
    link.send(batch).await.unwrap();
    assert_eq!(link.drops.count, 4);
    let mut reader = Default::default();
    let received = timeout(
        WAIT,
        super::framing::read_record(&mut peer, TransportScope::Default, &mut reader),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(received.bytes(), packet.bytes());
    assert_eq!(
        received.envelope.header,
        Some(crate::node::header::TEST_HEADER)
    );
    let log = read_log(&mut lines);
    assert_eq!(log.matches("unchosen").count(), 1, "{log}");
}

#[tokio::test]
async fn largest_lossless_frame_crosses_tcp_and_quic_links() {
    use crate::node::processor::ProcessorPacket;

    for protocol in [Protocol::Tcp, Protocol::Quic, Protocol::Udp] {
        let size = if matches!(protocol, Protocol::Udp) {
            9_000
        } else {
            65_479
        };
        let (mut a, _) = Node::bind(1, protocol.clone()).await;
        let (mut b, server) = Node::bind(2, protocol).await;
        let _server = AbortOnDropHandle::new(tokio::spawn(server));
        a.config.channel_backpressure = true;
        let mut packets;
        (a.processors, packets) = ProcessorHandle::new_sequential_stub_for_test(a.config.clone());
        a.messages = a.processors.broadcast_sender().subscribe();
        a.dial(&b).await;
        b.link_added().await;
        b.processors
            .update_routing_table(vec![RoutingTableEntry {
                route_id: 41,
                src_node_id: 2,
                dst_node_id: 1,
                next_hops: vec![1],
                forward_mode: RouteForwardingMode::Unicast,
            }])
            .await;
        b.processors.sync_workers().await;

        let frame =
            nextmini_messages::lossless_session::encode_block_data(321, 0, &vec![42; size - 28]);
        let packet = Packet::lossless(b.address(), a.address(), 321, None, frame);
        assert_eq!(packet.packet_size, size);
        b.processors.process_packet(packet.clone()).await;
        let Some(ProcessorPacket::ProcessPacket(got)) =
            timeout(WAIT, packets.recv()).await.unwrap()
        else {
            panic!("missing frame")
        };
        assert_eq!(got.packet_size, size);
        let h = got.envelope.header.unwrap();
        assert_eq!(h.label, 321);
        assert_eq!(
            (h.kind, h.path, h.hops, h.source, h.destination),
            (0x88b5, 41, 64, 2, 1)
        );
        assert_eq!(got.envelope.scope, TransportScope::Default);
        assert_eq!(got.bytes(), packet.bytes());
    }
}
