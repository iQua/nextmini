use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::time::Duration;

use bytes::Bytes;
use nextmini_messages::{Protocol, RouteForwardingMode, RoutingTableEntry};
use s2n_quic::{Client, Server, client::Connect};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_util::task::AbortOnDropHandle;

use super::hello;
use super::interface::NetworkInterfaceHandle;
use super::listener::MAX_PENDING_HANDSHAKES;
use super::neighbor::Neighbor;
use super::quic::{self, QuicServer};
use super::tcp::TcpServer;
use super::tcp_max::TcpMaxServer;
use crate::node::config::{Feature, LocalConfig, test_identity, test_signer};
use crate::node::controller::interface::ControllerInterfaceHandle;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::header::MAX_HOPS;
use crate::node::home::Home;
use crate::node::packet::Packet;
use crate::node::processor::{ProcessorHandle, ProcessorMessage};
use crate::node::scheduler::sched::SchedulerHandle;

const WAIT: Duration = Duration::from_secs(2);

fn reporter() -> ControllerReporterHandle {
    let (controller, _messages) = ControllerInterfaceHandle::test_handle();
    ControllerReporterHandle::new(controller, 60)
}

async fn expect_join(rx: &mut mpsc::UnboundedReceiver<ProcessorMessage>, id: usize) {
    assert!(matches!(
        timeout(WAIT, rx.recv()).await.expect("listener blocked on a previous handshake").unwrap(),
        ProcessorMessage::AddNode { node_id, .. } if node_id == id
    ));
}

async fn listen_tcp() -> (
    SocketAddr,
    mpsc::UnboundedReceiver<ProcessorMessage>,
    AbortOnDropHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (rx, server) = serve_tcp(listener);
    (addr, rx, server)
}

fn serve_tcp(
    listener: TcpListener,
) -> (
    mpsc::UnboundedReceiver<ProcessorMessage>,
    AbortOnDropHandle<()>,
) {
    let config = LocalConfig::default();
    let mut processors = ProcessorHandle::new(config.clone());
    let rx = processors.watch_workers();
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
    invalid.write_all(&[0xff; hello::LEN]).await.unwrap();
    let mut peer = TcpStream::connect(addr).await.unwrap();
    peer.write_all(&hello::encode(3)).await.unwrap();
    expect_join(&mut rx, 3).await;
    let mut answer = [0; 8];
    timeout(WAIT, invalid.read_exact(&mut answer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer, [7, 3, 0, 0, 0, 0, 0, 0]);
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
    peer.write_all(&hello::encode(3)).await.unwrap();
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
    expect_join(&mut rx, 3).await;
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
        peer.write_all(&hello::encode(id)).await.unwrap();
        streams.push(peer);
    }

    let (mut rx, _server) = serve_tcp(listener);
    let mut joined = HashSet::new();
    while joined.len() < peers {
        match timeout(WAIT, rx.recv()).await {
            Ok(Some(ProcessorMessage::AddNode { node_id, .. })) => {
                joined.insert(node_id);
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
        processors
            .add_node_address(next, addr.to_string(), addr.to_string())
            .await;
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
            assert_eq!((bytes[7], bytes[13], bytes[29]), (7, MAX_HOPS - 1, 2));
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
        (exit, 1, 1, header, None),
        (exit, 4, 1, header, None),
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

fn quic_endpoints(home: Option<Home>) -> (Server, Client) {
    let signer = test_signer();
    let server = quic::test_server(&test_identity(&signer, 1), home.clone(), Default::default());
    let client = quic::client(home, Default::default(), Some(&test_identity(&signer, 7))).unwrap();
    (server, client)
}

async fn quic_join_after(bad_handshake: Option<&[u8]>) {
    let (server, client) = quic_endpoints(None);
    let addr = server.local_addr().unwrap();
    let config = LocalConfig::default();
    let mut processors = ProcessorHandle::new(config.clone());
    let mut rx = processors.watch_workers();
    let listener = QuicServer::new(config, processors, reporter());
    let task = AbortOnDropHandle::new(tokio::spawn(async move { listener.serve(server).await }));
    let connect = || client.connect(Connect::new(addr).with_server_name("node-1"));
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
        .send(Bytes::copy_from_slice(&hello::encode(7)))
        .await
        .unwrap();
    expect_join(&mut rx, 7).await;
}

#[tokio::test]
async fn quic_accepts_a_peer_while_an_earlier_connection_has_no_stream() {
    quic_join_after(None).await;
}

#[tokio::test]
async fn quic_rejects_a_hello_for_another_node_and_keeps_listening() {
    quic_join_after(Some(&hello::encode(8))).await;
}

#[tokio::test]
async fn quic_keeps_listening_after_a_short_handshake() {
    quic_join_after(Some(b"abc")).await;
}

#[tokio::test]
async fn quic_keeps_listening_after_an_invalid_hello() {
    quic_join_after(Some(&[0xff; hello::LEN])).await;
}

#[tokio::test]
async fn tcp_transfers_open_fresh_hops_close_on_done_and_reset_on_failure() {
    use crate::node::transfer::{Opening, Options, route, send};

    let (src, _) = Node::bind(1, Protocol::Tcp).await;
    let (via, listen) = Node::bind(2, Protocol::Tcp).await;
    let _server = AbortOnDropHandle::new(tokio::spawn(listen));
    let end = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let id = Packet::lossless_flow_id(src.address(), [192, 168, 0, 3].into(), 87);
    for (node, next, addr) in [(&src, 2, via.addr), (&via, 3, end.local_addr().unwrap())] {
        node.processors
            .update_routing_table(vec![RoutingTableEntry {
                route_id: 8,
                src_node_id: 1,
                dst_node_id: 3,
                next_hops: vec![next],
                forward_mode: RouteForwardingMode::Unicast,
            }])
            .await;
        node.processors
            .add_node_address(next, String::new(), addr.to_string())
            .await;
    }
    let (mut rejected, deadline) = timeout(WAIT, async {
        let mut rejected = TcpStream::connect(via.addr).await.unwrap();
        let (mut wrong, _) = route(&src.processors, id, Some(8), None, 12, 4, 4096)
            .await
            .unwrap();
        wrong.header.path += 1;
        let deadline = tokio::time::Instant::now() + Options::default().silence;
        wrong.write(&mut rejected, WAIT).await.unwrap();

        // An unpublished path must not delay fresh hops on an installed path.
        for ok in [false, true] {
            let (open, next) = route(&src.processors, id, Some(8), None, 13, 4, 4096)
                .await
                .unwrap();
            let task = tokio::spawn(send(open, next, Options::default()));
            let mut peer = end.accept().await.unwrap().0;
            let received = Opening::read(&mut peer, WAIT).await.unwrap();
            let mut expected = open;
            assert!(expected.header.advance());
            assert_eq!(received, expected);
            let mut answer = [0; 13];
            if ok {
                answer[0] = 2;
                answer[4] = 3;
                peer.write_all(&answer).await.unwrap();
                let mut record = [0; 16];
                peer.read_exact(&mut record).await.unwrap();
                assert_eq!(&record[12..], &[0xaa; 4]);
                answer[0] = 4;
            }
            peer.write_all(&answer).await.unwrap();
            let result = task.await.unwrap().unwrap();
            let eof = peer.read(&mut [0]).await;
            if ok {
                assert_eq!(eof.unwrap(), 0);
                assert!(result.done.contains(&3));
            } else {
                assert_eq!(eof.unwrap_err().kind(), std::io::ErrorKind::ConnectionReset);
                assert!(result.lost.contains(&3));
            }
        }
        drop(end);
        let (open, next) = route(&src.processors, id, None, None, 14, 4, 4096)
            .await
            .unwrap();
        for links in [next, vec![]] {
            let result = send(open, links, Options::default()).await.unwrap();
            assert!(result.lost.contains(&3));
        }
        (rejected, deadline)
    })
    .await
    .unwrap();
    let error = tokio::time::timeout_at(deadline + WAIT, rejected.read(&mut [0]))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
    assert!(tokio::time::Instant::now() >= deadline);
}

async fn opening_burst(protocol: Protocol) {
    use crate::node::header::{Header, TEST_HEADER};
    use crate::node::transfer::Opening;

    async fn burst(from: &Node, to: &Node) {
        let (src, dst) = (from.config.node_id, to.config.node_id);
        to.processors
            .update_routing_table(vec![RoutingTableEntry {
                route_id: 1,
                src_node_id: src,
                dst_node_id: dst,
                next_hops: vec![dst],
                forward_mode: RouteForwardingMode::Unicast,
            }])
            .await;
        let client = to.signer.as_ref().map(|ca| {
            quic::client(None, Default::default(), Some(&test_identity(ca, src))).unwrap()
        });
        let id = Packet::lossless_flow_id(from.address(), to.address(), 42);
        let header = Header {
            source: src as u32,
            destination: dst as u32,
            ..TEST_HEADER
        };
        // Keep every opening pending at the receiver, including one past the limit.
        let mut held = Vec::<Box<dyn tokio::io::AsyncRead + Unpin>>::new();
        for key in 0..=MAX_PENDING_HANDSHAKES {
            let open = Opening::plain(header, id, key as u64, 1, 1);
            if let Some(client) = &client {
                let mut conn = quic::dial(client.clone(), to.addr, dst).await.unwrap();
                let mut stream = conn.open_bidirectional_stream().await.unwrap();
                open.write(&mut stream, WAIT).await.unwrap();
                held.push(Box::new(stream));
                let mut second = conn.open_bidirectional_stream().await.unwrap();
                let mut again = open;
                again.key += 1000;
                again.write(&mut second, WAIT).await.unwrap();
                held.push(Box::new(second));
            } else {
                let mut stream = TcpStream::connect(to.addr).await.unwrap();
                open.write(&mut stream, WAIT).await.unwrap();
                held.push(Box::new(stream));
            }
        }
        for stream in &mut held {
            assert_eq!(stream.read_u8().await.unwrap(), 1); // Here
            assert_eq!(stream.read_u32().await.unwrap(), dst as u32);
            assert_eq!(stream.read_u64().await.unwrap(), 0);
        }
    }

    let (a, first) = Node::bind(1, protocol.clone()).await;
    let (b, second) = Node::bind(2, protocol).await;
    let _a = AbortOnDropHandle::new(tokio::spawn(first));
    let _b = AbortOnDropHandle::new(tokio::spawn(second));
    timeout(Duration::from_secs(5), async {
        tokio::join!(burst(&a, &b), burst(&b, &a));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn tcp_transfer_openings_free_slots_in_both_directions_without_a_hello() {
    opening_burst(Protocol::Tcp).await;
}

#[tokio::test]
async fn quic_transfer_openings_free_slots_in_both_directions_without_a_hello() {
    opening_burst(Protocol::Quic).await;
}

#[tokio::test]
async fn transfer_openings_beside_wireguard_links_free_slots_in_both_directions() {
    opening_burst(Protocol::WireGuard).await;
}

#[tokio::test]
async fn beside_wireguard_links_the_quic_server_refuses_a_packet_link() {
    let (mut node, server) = Node::bind(1, Protocol::WireGuard).await;
    let _server = AbortOnDropHandle::new(tokio::spawn(server));
    let identity = test_identity(node.signer.as_ref().unwrap(), 7);
    let client = quic::client(None, Default::default(), Some(&identity)).unwrap();
    let mut conn = quic::dial(client, node.addr, 1).await.unwrap();
    let mut stream = conn.open_bidirectional_stream().await.unwrap();
    let hello = Bytes::copy_from_slice(&hello::encode(7));
    stream.send(hello).await.unwrap();
    // The node sends no hello of its own and closes the connection.
    let answer = timeout(WAIT, stream.receive()).await.unwrap();
    assert!(!matches!(answer, Ok(Some(_))), "{answer:?}");
    assert!(node.messages.try_recv().is_err(), "added a link");
}

struct Node {
    config: LocalConfig,
    processors: ProcessorHandle,
    messages: mpsc::UnboundedReceiver<ProcessorMessage>,
    addr: SocketAddr,
    signer: Option<rcgen::CertifiedIssuer<'static, rcgen::KeyPair>>,
}

type ServerTask = Pin<Box<dyn Future<Output = ()> + Send>>;

impl Node {
    // Peers can dial the node at once, but it accepts them only when the task runs.
    async fn bind(node_id: usize, protocol: Protocol) -> (Self, ServerTask) {
        Self::bind_with(node_id, protocol, false).await
    }

    async fn bind_with(
        node_id: usize,
        protocol: Protocol,
        channel_backpressure: bool,
    ) -> (Self, ServerTask) {
        let config = LocalConfig {
            channel_backpressure,
            node_id,
            protocol: protocol.clone(),
            transfer_port: 8082,
            num_packet_processors: 2,
            ..Default::default()
        };
        let mut processors = ProcessorHandle::new(config.clone());
        let messages = processors.watch_workers();
        let mut signer = None;
        let (addr, server): (_, ServerTask) = match protocol {
            Protocol::Tcp => {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let server = TcpServer::new(config.clone(), processors.clone(), reporter());
                (addr, Box::pin(async move { server.serve(listener).await }))
            }
            // Beside WireGuard links, the same server takes transfers only.
            Protocol::Quic | Protocol::WireGuard => {
                let ca = test_signer();
                let endpoint =
                    quic::test_server(&test_identity(&ca, node_id), None, Default::default());
                signer = Some(ca);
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
            signer,
        };
        (node, server)
    }

    async fn dial(&self, peer: &Node) {
        let mut config = self.config.clone();
        config.quic = peer
            .signer
            .as_ref()
            .map(|s| test_identity(s, config.node_id).into());
        let peer_id = peer.config.node_id;
        let interface = NetworkInterfaceHandle::new_as_client(
            config,
            peer_id,
            peer.addr.to_string(),
            self.processors.clone(),
            reporter(),
        )
        .await
        .unwrap();
        let scheduler = SchedulerHandle::new(self.config.clone(), interface);
        self.processors.add_link(peer_id, scheduler).await.unwrap();
    }

    // An unread message holds a scheduler, which would keep a replaced link alive.
    async fn link_added(&mut self) {
        assert!(matches!(
            timeout(WAIT, self.messages.recv()).await,
            Ok(Some(ProcessorMessage::AddNode { .. }))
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
async fn nodes_that_dial_each_other_over_quic_deliver_both_ways() {
    simultaneous_dials_deliver_both_ways(Protocol::Quic).await;
}

impl Node {
    /// Keeps node 2 connected, which the test plays itself.
    async fn keep(&self, peer: &TcpListener) -> (AbortOnDropHandle<()>, TcpStream) {
        let task = self.neighbor(peer).keep(false).0;
        (task, accept_link(peer).await)
    }

    fn neighbor(&self, peer: &TcpListener) -> Neighbor {
        Neighbor {
            config: self.config.clone(),
            id: 2,
            address: peer.local_addr().unwrap().to_string(),
            processors: self.processors.clone(),
            reporter: reporter(),
        }
    }

    async fn gets_link_from_node_2(&mut self) -> TcpStream {
        while self.messages.try_recv().is_ok() {}
        let mut link = TcpStream::connect(self.addr).await.unwrap();
        link.write_all(&hello::encode(2)).await.unwrap();
        link.read_exact(&mut [0; 8]).await.unwrap();
        // Only this loop's messages could keep a replaced link alive.
        while !matches!(
            timeout(WAIT, self.messages.recv()).await.unwrap(),
            Some(ProcessorMessage::AddNode { .. })
        ) {}
        link
    }
}

async fn accept_link(peer: &TcpListener) -> TcpStream {
    let (mut link, _) = timeout(WAIT, peer.accept())
        .await
        .expect("no dial")
        .unwrap();
    link.read_exact(&mut [0; 8]).await.unwrap();
    link.write_all(&hello::encode(2)).await.unwrap();
    link
}

async fn closes(link: &mut TcpStream) -> bool {
    let read = timeout(2 * WAIT, link.read(&mut [0])).await;
    matches!(read, Ok(Ok(0) | Err(_)))
}

async fn dials_again(peer: &TcpListener) -> bool {
    timeout(Duration::from_secs(2), peer.accept()).await.is_ok()
}

#[tokio::test]
async fn a_link_that_ends_is_dialed_again_and_keeps_its_rate() {
    use nextmini_messages::TokenBucketSpec;
    let (node, _) = Node::bind(1, Protocol::Tcp).await;
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_task, first) = node.keep(&peer).await;
    let route = RoutingTableEntry {
        route_id: 1,
        next_hops: vec![2],
        src_node_id: 1,
        dst_node_id: 2,
        forward_mode: RouteForwardingMode::Unicast,
    };
    node.processors.update_routing_table(vec![route]).await;
    let limit = TokenBucketSpec {
        rate: 1000,
        bucket_size: 1000,
    };
    node.processors.limit_rate(2, limit).await;
    drop(first);
    let mut second = accept_link(&peer).await;
    while node.processors.link(2).await.unwrap().is_none() {}
    let to = (node.address().to_bits() + 1).into();
    let packet = Packet::build_ipv4_tcp_packet(node.address(), 1, to, 2, &[0; 960]);
    let start = std::time::Instant::now();
    for _ in 0..3 {
        node.processors.process_packet(packet.clone()).await;
    }
    let mut records = Default::default();
    for _ in 0..3 {
        let read = super::framing::read_record(&mut second, &mut records);
        timeout(WAIT, read).await.unwrap().unwrap();
    }
    assert!(start.elapsed() > Duration::from_secs(1), "lost the rate");
}

#[tokio::test]
async fn a_node_dials_when_the_link_that_its_neighbor_dialed_ends() {
    let (mut node, server) = Node::bind(1, Protocol::Tcp).await;
    let _server = AbortOnDropHandle::new(tokio::spawn(server));
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let accepted = node.gets_link_from_node_2().await;
    let (_task, connected) = node.neighbor(&peer).keep(false);
    timeout(WAIT, connected).await.unwrap().unwrap();
    assert!(!dials_again(&peer).await, "dialed beside a working link");
    drop(accepted);
    accept_link(&peer).await;
}

// Two nodes that replace each other's link for ever, or that both give way, would leave the pair
// without a stable link.
#[tokio::test]
async fn of_two_crossed_links_the_node_with_the_higher_number_keeps_its_own() {
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut low, server) = Node::bind(1, Protocol::Tcp).await;
    let _low = AbortOnDropHandle::new(tokio::spawn(server));
    let (task, mut own) = low.keep(&peer).await;
    let accepted = low.gets_link_from_node_2().await;
    assert!(closes(&mut own).await, "two links stay open");
    assert!(!dials_again(&peer).await, "the lower node dialed again");
    drop(accepted);
    accept_link(&peer).await;
    drop(task);

    let (mut high, server) = Node::bind(3, Protocol::Tcp).await;
    let _high = AbortOnDropHandle::new(tokio::spawn(server));
    let (_task, mut own) = high.keep(&peer).await;
    let _accepted = high.gets_link_from_node_2().await;
    let _last = accept_link(&peer).await;
    assert!(closes(&mut own).await, "two links stay open");
    assert!(!dials_again(&peer).await, "the higher node went on dialing");
}

#[tokio::test]
async fn both_nodes_of_a_pair_settle_on_one_link_after_dialing_at_the_same_time() {
    let settle_pair = |protocol: Protocol, backpressure: bool| async move {
        let setting = format!("{protocol:?}, backpressure {backpressure}");
        let (mut a, a_server) = Node::bind_with(1, protocol.clone(), backpressure).await;
        let (mut b, b_server) = Node::bind_with(2, protocol, backpressure).await;
        let keep = |node: &Node, peer: &Node| {
            let mut config = node.config.clone();
            let signer = peer.signer.as_ref();
            config.quic = signer.map(|s| test_identity(s, config.node_id).into());
            let neighbor = Neighbor {
                config,
                id: peer.config.node_id,
                address: peer.addr.to_string(),
                processors: node.processors.clone(),
                reporter: reporter(),
            };
            neighbor.keep(false).0
        };
        let _links = [keep(&a, &b), keep(&b, &a)];
        let _servers =
            [a_server, b_server].map(|server| AbortOnDropHandle::new(tokio::spawn(server)));
        // Read every message, because an unread one keeps its link.
        let settle = |node: &mut Node| {
            let mut messages = std::mem::replace(&mut node.messages, mpsc::unbounded_channel().1);
            async move {
                let quiet = Duration::from_secs(4);
                while timeout(quiet, messages.recv())
                    .await
                    .is_ok_and(|m| m.is_some())
                {}
            }
        };
        let (a_settles, b_settles) = (settle(&mut a), settle(&mut b));
        timeout(Duration::from_secs(20), async {
            tokio::join!(a_settles, b_settles)
        })
        .await
        .unwrap_or_else(|_| panic!("{setting}: the nodes go on replacing each other's link"));
        a.delivers_to(&b).await;
        b.delivers_to(&a).await;
    };
    // Each pair waits for four seconds of quiet, so the four wait side by side.
    tokio::join!(
        settle_pair(Protocol::Tcp, false),
        settle_pair(Protocol::Tcp, true),
        settle_pair(Protocol::Quic, false),
        settle_pair(Protocol::Quic, true),
    );
}

#[tokio::test(start_paused = true)]
async fn a_neighbor_out_of_reach_is_logged_once_a_minute() {
    let (_log, mut lines) = capture_logs();
    let (node, _) = Node::bind(1, Protocol::Tcp).await;
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let neighbor = node.neighbor(&peer);
    drop(peer);
    let _task = neighbor.keep(false);
    tokio::time::sleep(Duration::from_secs(150)).await;
    let log = read_log(&mut lines);
    assert_eq!(log.matches("Cannot dial a neighbor").count(), 3, "{log}");
}

// The time of a socket with its own thread does not stand still, so this node has none.
#[tokio::test(start_paused = true)]
async fn a_silent_quic_neighbor_is_dialed_for_ever_without_a_growing_number_of_files() {
    let silent = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    silent.set_nonblocking(true).unwrap();
    let config = LocalConfig {
        node_id: 1,
        protocol: Protocol::Quic,
        feature: Feature::Concurrent,
        enforce_tcp_order: true,
        quic: Some(test_identity(&test_signer(), 1).into()),
        ..Default::default()
    };
    let neighbor = Neighbor {
        id: 2,
        address: silent.local_addr().unwrap().to_string(),
        processors: ProcessorHandle::new(config.clone()),
        reporter: reporter(),
        config,
    };
    let _task = neighbor.keep(false);
    tokio::time::sleep(Duration::from_secs(5)).await;
    let before = quic::open_files();
    let mut dialers = std::collections::HashSet::new();
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_secs(11)).await;
        while let Ok((_, from)) = silent.recv_from(&mut [0; 2048]) {
            dialers.insert(from);
        }
    }
    assert!(dialers.len() >= 15, "only {} attempts", dialers.len());
    let after = quic::open_files();
    assert!(after <= before + 4, "{before} files, later {after}");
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
    let connect = client.connect(Connect::new(addr).with_server_name("node-1"));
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
            let connect = Connect::new(addr).with_server_name("node-1");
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
    let mut home = homes.subscribe();
    let moved = home.wait_for(|home| home.as_ref().unwrap().runtime.id() == new);
    timeout(WAIT, moved).await.unwrap().unwrap();
    assert_stopped(stopped).await;
    a.delivers_to(&b).await;
    assert!(!other.has_changed().unwrap());
    homes.end();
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
        let cfg = LocalConfig {
            quic: Some(test_identity(&test_signer(), 1).into()),
            ..Default::default()
        };
        let processors = ProcessorHandle::new(cfg.clone());
        match kind {
            "tcp" => {
                TcpServer::new(cfg, processors, reporter())
                    .start_listening(addr)
                    .await
            }
            "max" => TcpMaxServer::new(processors).start_listening(addr).await,
            "quic" => {
                QuicServer::new(cfg, processors, reporter())
                    .start_listening(addr)
                    .await
            }
            _ => unreachable!(),
        }
        return;
    }

    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    for kind in ["tcp", "max", "quic"] {
        let addr = if matches!(kind, "tcp" | "max") {
            tcp.local_addr().unwrap()
        } else {
            udp.local_addr().unwrap()
        };
        let output = timeout(
            WAIT,
            tokio::process::Command::new(std::env::current_exe().unwrap())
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
fn link_hello_encodes_the_node_in_eight_bytes() {
    let hello = hello::encode(0x123456);
    assert_eq!(hello, [7, 3, 0, 0, 0, 0x12, 0x34, 0x56]);
    assert_eq!(hello::decode(&hello), Some(0x123456));
    for (index, byte) in [(0, 6), (1, 2), (1, 4), (2, 1), (3, 1), (4, 1)] {
        let mut invalid = hello;
        invalid[index] = byte;
        assert!(hello::decode(&invalid).is_none());
    }
}

const OLD_HELLO: &[u8] = &[0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0];
const VERSION_ONE: &[u8] = &[7, 1, 0, 0, 0, 0, 0, 3];
const VERSION_TWO: &[u8] = &[7, 2, 0, 0, 0, 0, 0, 3];
const VERSION_TWO_TREE: &[u8] = &[7, 2, 0, 1, 0, 0, 0, 3];
const OLD_HELLOS: [&[u8]; 4] = [OLD_HELLO, VERSION_ONE, VERSION_TWO, VERSION_TWO_TREE];
const ADVICE: &str = "Run the same Nextmini release on both sides";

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
    let (mut node, serve) = Node::bind(1, protocol).await;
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
    while node.messages.try_recv().is_ok() {}
    data.extend_from_slice(&(packet.packet_size as u32).to_be_bytes());
    data.extend_from_slice(packet.bytes());
    async fn check(
        mut stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
        data: &[u8],
    ) {
        stream.write_all(data).await.unwrap();
        let mut answer = [0; 8];
        stream.read_exact(&mut answer).await.unwrap();
        assert_eq!(answer, [7, 3, 0, 0, 0, 0, 0, 1]);
        assert!(!matches!(stream.read(&mut [0]).await, Ok(1)));
    }
    if let Some(signer) = &node.signer {
        let client =
            quic::client(None, Default::default(), Some(&test_identity(signer, 3))).unwrap();
        let mut conn = client
            .connect(Connect::new(node.addr).with_server_name("node-1"))
            .await
            .unwrap();
        check(conn.open_bidirectional_stream().await.unwrap(), &data).await;
    } else {
        check(TcpStream::connect(node.addr).await.unwrap(), &data).await;
    }
    assert!(
        node.messages.is_empty(),
        "a bad hello installed a scheduler"
    );
    assert!(delivered.try_recv().is_err());
    let log = read_log(&mut lines);
    assert!(
        log.contains("local_version=3")
            && log.contains(ADVICE)
            && log.contains(&format!("peer_version={}", hello[1]))
            && log.contains("peer_node=3"),
        "{log}"
    );
}

#[tokio::test]
async fn incompatible_tcp_hello_is_answered_and_closed_without_delivery() {
    for hello in OLD_HELLOS {
        timeout(WAIT, check_incompatible_peer(Protocol::Tcp, hello))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn incompatible_quic_hello_is_answered_and_closed_without_delivery() {
    for hello in OLD_HELLOS {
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
        processors,
        reporter(),
    )
    .await
    .unwrap();
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut hello = [0; 8];
    stream.read_exact(&mut hello).await.unwrap();
    assert_eq!(hello, [7, 3, 0, 0, 0, 0, 0, 1]);
    (stream, link, packets)
}

#[tokio::test]
async fn tcp_probes_and_data_share_one_header_history_across_writes() {
    use crate::node::header::{CONTROL, Header, PROBE, TEST_HEADER};
    use crate::node::processor::ProcessorPacket;

    let (mut peer, mut link, mut received) = dial_tcp().await;
    peer.write_all(&hello::encode(3)).await.unwrap();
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
    let probe = Packet::from_link(control, payload.into());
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
    peer.write_all(&hello::encode(3)).await.unwrap();
    relay
        .add_node(3, SchedulerHandle::new(config, link))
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
    let read = super::framing::read_record(&mut peer, &mut reader);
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
    let reason = "node 3, it closed the link before answering. It may run an older version or trust another signer";
    assert_eq!(log.matches(reason).count(), 1, "{log}");
}

#[tokio::test]
async fn dialer_logs_wrong_hello_and_closes_the_link() {
    let (_log, mut lines) = capture_logs();
    let other_node: &[u8] = &[7, 3, 0, 0, 0, 0, 0, 4];
    for reply in OLD_HELLOS.into_iter().chain([other_node]) {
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
            log.contains("local_version=3")
                && log.contains(ADVICE) == (reply != other_node)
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
    peer.write_all(&[7, 3, 0, 0, 0, 0, 0, 3]).await.unwrap();
    peer.write_all(&frame).await.unwrap();
    let Some(ProcessorPacket::ProcessPacket(received)) =
        timeout(WAIT, packets.recv()).await.unwrap()
    else {
        panic!("lost response")
    };
    assert_eq!(received.bytes(), packet.bytes());
}

#[tokio::test]
async fn an_old_tree_hello_is_refused_and_the_link_of_the_same_peer_still_delivers() {
    let (mut a, server) = Node::bind(1, Protocol::Tcp).await;
    let (b, _) = Node::bind(2, Protocol::Tcp).await;
    let _server = AbortOnDropHandle::new(tokio::spawn(server));
    b.dial(&a).await;
    a.link_added().await;
    let mut tree = TcpStream::connect(a.addr).await.unwrap();
    tree.write_all(&[7, 2, 0, 1, 0, 0, 0, 2]).await.unwrap();
    let mut answer = Vec::new();
    timeout(WAIT, tree.read_to_end(&mut answer))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer, [7, 3, 0, 0, 0, 0, 0, 1]);
    assert!(a.messages.is_empty(), "the old hello opened a link");
    a.delivers_to(&b).await;
}

#[tokio::test]
async fn link_writer_counts_and_discards_unrouted_packets() {
    let (_log, mut lines) = capture_logs();
    let (mut peer, mut link, _) = dial_tcp().await;
    peer.write_all(&[7, 3, 0, 0, 0, 0, 0, 3]).await.unwrap();
    let packet =
        Packet::build_ipv4_tcp_packet([10, 0, 0, 1].into(), 1, [10, 0, 0, 3].into(), 2, b"a");
    let mut batch = vec![packet.clone(); 4];
    let mut good = packet.clone();
    good.envelope.header = Some(crate::node::header::TEST_HEADER);
    batch.push(good);
    link.send(batch).await.unwrap();
    assert_eq!(link.drops.count, 4);
    let mut reader = Default::default();
    let received = timeout(WAIT, super::framing::read_record(&mut peer, &mut reader))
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
async fn an_old_lossless_packet_is_dropped_and_the_largest_ip_packet_after_it_arrives() {
    use crate::node::header::{Header, TEST_HEADER};
    use crate::node::processor::ProcessorPacket;

    for protocol in [Protocol::Tcp, Protocol::Quic] {
        let (mut a, _) = Node::bind(1, protocol.clone()).await;
        let (mut b, server) = Node::bind(2, protocol).await;
        let _server = AbortOnDropHandle::new(tokio::spawn(server));
        a.config.channel_backpressure = true;
        let mut packets;
        (a.processors, packets) = ProcessorHandle::new_sequential_stub_for_test(a.config.clone());
        a.messages = a.processors.watch_workers();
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

        let packet =
            Packet::build_ipv4_tcp_packet(b.address(), 1, a.address(), 2, &vec![42; 65_535 - 40]);
        // Its bytes are those of the good packet, so only the kind can tell them apart.
        let mut old = packet.clone();
        old.envelope.header = Some(Header {
            kind: 0x88b5,
            path: 41,
            hops: MAX_HOPS,
            source: 2,
            destination: 1,
            ..TEST_HEADER
        });
        b.processors.process_packet(old).await;
        b.processors.process_packet(packet.clone()).await;
        let Some(ProcessorPacket::ProcessPacket(got)) =
            timeout(WAIT, packets.recv()).await.unwrap()
        else {
            panic!("missing packet")
        };
        assert_eq!(got.envelope.header.unwrap().kind, 0x0800);
        assert_eq!(got.bytes(), packet.bytes());
    }
}
