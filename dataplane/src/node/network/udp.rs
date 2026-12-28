use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::BytesMut;
use futures_util::stream::{FuturesUnordered, StreamExt};
use socket2::SockRef;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, error, info, warn};

use crate::node::MAX_MTU;
use crate::node::config::LocalConfig;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::header::Header;
use crate::node::network::framing::{self, Drops};
use crate::node::network::interface::{LinkPeer, NetworkInterfaceHandle, NetworkStream};
use crate::node::network::listener::startup_failed;
use crate::node::network::scope::TransportScope;
use crate::node::packet::{Packet, PacketBuf};
use crate::node::processor::ProcessorHandle;
use crate::node::scheduler::sched::SchedulerHandle;

const SOCKET_BUFFER_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_PENDING_DATAGRAMS: usize = 2;
const RECEIVE_BUF_SIZE: usize = MAX_MTU + Header::LEN;
// Several datagrams share one allocation.
const RECEIVE_CHUNK_SIZE: usize = 4 * RECEIVE_BUF_SIZE;

struct PeerState {
    sender: mpsc::Sender<PacketBuf>,
    remote_node_id: usize,
    waiting: VecDeque<PacketBuf>,
}

/// A UDP listener that accepts handshake datagrams and multiplexes packets per peer.
pub struct UdpServer {
    config: LocalConfig,
    processors: ProcessorHandle,
    reporter: ControllerReporterHandle,
}

impl UdpServer {
    pub fn new(
        config: LocalConfig,
        processors: ProcessorHandle,
        reporter: ControllerReporterHandle,
    ) -> Self {
        Self {
            config,
            processors,
            reporter,
        }
    }

    pub async fn start_listening(&mut self, addr: &str) {
        let raw_socket = match UdpSocket::bind(addr).await {
            Ok(sock) => sock,
            Err(error) => return startup_failed("UDP", addr, error),
        };

        self.serve(raw_socket).await;
    }

    pub(super) async fn serve(&self, raw_socket: UdpSocket) {
        configure_socket_buffers(&raw_socket);

        let socket = Arc::new(raw_socket);
        let mut drops = Drops::default();
        let mut peers = HashMap::<SocketAddr, PeerState>::new();
        let mut recv_buf = BytesMut::new();
        // Keep the old limit of one waiting datagram per worker. Only a full
        // peer channel needs a reservation, and each such peer waits in FIFO order.
        let mut slots = match self.config.num_packet_processors {
            0 => DEFAULT_PENDING_DATAGRAMS,
            count => count,
        };
        let mut blocked = FuturesUnordered::new();
        let writable = |addr, sender: mpsc::Sender<PacketBuf>| async move {
            (addr, sender.reserve_owned().await)
        };

        loop {
            let received = if blocked.is_empty() {
                receive(&socket, &mut recv_buf).await
            } else {
                tokio::select! {
                    biased;
                    Some((addr, permit)) = blocked.next() => {
                        let peer = peers.get_mut(&addr).unwrap();
                        match permit {
                            Ok(permit) => {
                                mpsc::OwnedPermit::send(permit, peer.waiting.pop_front().unwrap());
                                slots += 1;
                                if !peer.waiting.is_empty() {
                                    blocked.push(writable(addr, peer.sender.clone()));
                                }
                            }
                            Err(e) => {
                                warn!("UDP packet delivery to node {} (addr {addr}) failed: {e}", peer.remote_node_id);
                                slots += peer.waiting.len();
                                peers.remove(&addr);
                            }
                        }
                        continue;
                    }
                    result = receive(&socket, &mut recv_buf), if slots > 0 => result,
                }
            };
            let (datagram, addr) = match received {
                Ok(res) => res,
                Err(e) => {
                    warn!("UDP server recv_from failed: {e}");
                    continue;
                }
            };
            if datagram.is_empty() {
                continue;
            }

            if let Ok(handshake) = datagram.as_ref().try_into() {
                let Some((remote_node_id, scope)) = TransportScope::decode_handshake(handshake)
                else {
                    drops.record("invalid UDP hello", None);
                    continue;
                };
                if peers.contains_key(&addr) {
                    debug!(
                        "UDP server received duplicate handshake from {addr} (node {remote_node_id}), ignoring."
                    );
                    continue;
                }

                let (sender, receiver) = mpsc::channel(self.config.channel_capacity);
                let stream = UdpStream::new(socket.clone(), addr, receiver);
                let interface = NetworkInterfaceHandle::new(
                    self.config.clone(),
                    NetworkStream::Udp(stream),
                    self.processors.clone(),
                    self.reporter.clone(),
                    LinkPeer::Accepted(remote_node_id),
                    scope,
                )
                .await;
                let scheduler = SchedulerHandle::new(self.config.clone(), interface);
                if let Err(e) = self.processors.add_node(remote_node_id, scope, scheduler) {
                    error!("Failed to add UDP peer {remote_node_id} (addr {addr}): {e}");
                    continue;
                }
                peers.insert(
                    addr,
                    PeerState {
                        sender,
                        remote_node_id,
                        waiting: VecDeque::new(),
                    },
                );
                info!("UDP {scope:?} connection established with node {remote_node_id} at {addr}.");
                continue;
            }

            let Some(peer) = peers.get_mut(&addr) else {
                debug!("UDP server received packet from unknown peer {addr}, dropping.");
                continue;
            };
            let frame = PacketBuf::from_bytes_mut(datagram);
            if peer.waiting.is_empty() {
                let Err(e) = peer.sender.try_send(frame) else {
                    continue;
                };
                blocked.push(writable(addr, peer.sender.clone()));
                peer.waiting.push_back(e.into_inner());
            } else {
                peer.waiting.push_back(frame);
            }
            slots -= 1;
        }
    }
}

/// UDP client for connecting to a remote node.
pub struct UdpClient {
    pub config: LocalConfig,
}

impl UdpClient {
    pub async fn connect(
        &self,
        remote_node_id: usize,
        remote_addr: &str,
        scope: TransportScope,
    ) -> UdpStream {
        let socket = Arc::new(
            UdpSocket::bind("0.0.0.0:0")
                .await
                .expect("Failed to bind UDP socket"),
        );

        configure_socket_buffers(socket.as_ref());

        let remote_addr: SocketAddr = remote_addr.parse().expect("Invalid UDP remote address");

        socket
            .connect(remote_addr)
            .await
            .expect("Failed to connect UDP socket");

        socket
            .send(&scope.encode_handshake(self.config.node_id))
            .await
            .expect("Failed to send UDP handshake");

        let (packet_sender, packet_receiver) = mpsc::channel(self.config.channel_capacity);
        let socket_for_recv = socket.clone();

        let receive_task = tokio::spawn(async move {
            let mut recv_buf = BytesMut::new();
            loop {
                match receive(&socket_for_recv, &mut recv_buf).await {
                    Ok((datagram, _)) => {
                        if datagram.is_empty() {
                            continue;
                        }

                        if datagram.len() == TransportScope::ENCODED_LEN {
                            continue;
                        }

                        let packet_buf = PacketBuf::from_bytes_mut(datagram);
                        if packet_sender.send(packet_buf).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        warn!(remote_node_id, "UDP client recv failed: {e}");
                        break;
                    }
                }
            }
        });

        let mut stream = UdpStream::new(socket, remote_addr, packet_receiver);
        stream.receive_task = Some(AbortOnDropHandle::new(receive_task));
        stream
    }
}

/// Stream state shared with the network interface for UDP communication.
pub struct UdpStream {
    pub socket: Arc<UdpSocket>,
    pub remote_addr: SocketAddr,
    pub receiver: mpsc::Receiver<PacketBuf>,
    // Only the client owns a socket reader. Server peers share the listener.
    pub(super) receive_task: Option<AbortOnDropHandle<()>>,
}

impl UdpStream {
    pub fn new(
        socket: Arc<UdpSocket>,
        remote_addr: SocketAddr,
        receiver: mpsc::Receiver<PacketBuf>,
    ) -> Self {
        Self {
            socket,
            remote_addr,
            receiver,
            receive_task: None,
        }
    }
}

/// Reads packets for a specific UDP peer from an in-memory queue.
pub struct UdpReader {
    scope: TransportScope,
    receiver: mpsc::Receiver<PacketBuf>,
    processors: ProcessorHandle,
}

impl UdpReader {
    pub fn new(
        receiver: mpsc::Receiver<PacketBuf>,
        processors: ProcessorHandle,
        scope: TransportScope,
    ) -> Self {
        Self {
            scope,
            receiver,
            processors,
        }
    }

    pub async fn run(&mut self) {
        let mut drops = Drops::default();
        while let Some(buf) = self.receiver.recv().await {
            let header = match framing::accept(&buf, false, &mut drops) {
                Ok(Some(header)) => header,
                Ok(None) => continue,
                Err(_) => {
                    drops.record("invalid UDP header", None);
                    continue;
                }
            };
            let packet =
                Packet::from_link(header, self.scope, buf.into_bytes().slice(Header::LEN..));
            self.processors.process_input(packet).await;
        }
    }
}

/// Sends packets to a specific UDP peer.
pub struct UdpWriter {
    datagram: Vec<u8>,
    socket: Arc<UdpSocket>,
    remote_addr: SocketAddr,
}

impl UdpWriter {
    pub fn new(socket: Arc<UdpSocket>, remote_addr: SocketAddr) -> Self {
        Self {
            socket,
            remote_addr,
            datagram: Vec::with_capacity(RECEIVE_BUF_SIZE),
        }
    }

    pub async fn write_packets(&mut self, packets: Vec<Packet>) -> std::io::Result<()> {
        for packet in packets {
            let header = packet
                .envelope
                .header
                .ok_or(std::io::ErrorKind::InvalidInput)?;
            self.datagram.clear();
            self.datagram.extend_from_slice(&header.to_bytes());
            self.datagram.extend_from_slice(packet.bytes());
            let written = self
                .socket
                .send_to(&self.datagram, self.remote_addr)
                .await
                .map_err(|e| std::io::Error::new(e.kind(), format!("udp send failed: {e}")))?;

            if written != self.datagram.len() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "UDP send_to wrote fewer bytes than expected",
                ));
            }
        }

        Ok(())
    }
}

/// Receives one datagram into spare capacity that always fits the largest packet.
async fn receive(
    socket: &UdpSocket,
    buf: &mut BytesMut,
) -> std::io::Result<(BytesMut, SocketAddr)> {
    if buf.capacity() < RECEIVE_BUF_SIZE {
        buf.reserve(RECEIVE_CHUNK_SIZE);
    }
    let (_, remote_addr) = socket.recv_buf_from(buf).await?;
    Ok((buf.split(), remote_addr))
}

fn configure_socket_buffers(socket: &UdpSocket) {
    let sock_ref = SockRef::from(socket);

    if let Err(e) = sock_ref.set_recv_buffer_size(SOCKET_BUFFER_BYTES) {
        warn!(
            "Failed to set UDP receive buffer size to {} bytes: {}",
            SOCKET_BUFFER_BYTES, e
        );
    }

    if let Err(e) = sock_ref.set_send_buffer_size(SOCKET_BUFFER_BYTES) {
        warn!(
            "Failed to set UDP send buffer size to {} bytes: {}",
            SOCKET_BUFFER_BYTES, e
        );
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::timeout;

    use super::*;

    const WAIT: Duration = Duration::from_secs(5);
    // Small datagrams use up part of the buffer before each large one arrives.
    const SIZES: [usize; 6] = [1400, 1400, 1400, 8960, 60, 9000];

    fn payload(round: usize, size: usize) -> Vec<u8> {
        (0..size).map(|i| (i + round) as u8).collect()
    }

    #[tokio::test]
    async fn peer_can_return_on_a_new_port_and_listener_shutdown_releases_the_socket() {
        use crate::node::controller::interface::ControllerInterfaceHandle;
        use crate::node::processor::{ProcessorMessage, ProcessorPacket};

        let config = LocalConfig {
            node_id: 1,
            num_packet_processors: 2,
            channel_capacity: 1,
            channel_backpressure: true,
            ..Default::default()
        };
        let (processors, mut packets) =
            ProcessorHandle::new_sequential_stub_for_test(config.clone());
        let mut joins = processors.broadcast_sender().subscribe();
        let reporter =
            ControllerReporterHandle::new(ControllerInterfaceHandle::test_handle().0, 60);
        let server = UdpServer::new(config, processors, reporter);
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = socket.local_addr().unwrap();
        let task = tokio::spawn(async move { server.serve(socket).await });

        let handshake = TransportScope::Tree(1).encode_handshake(3);
        let first = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let second = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let packet = Packet::build_ipv4_tcp_packet(
            [10, 0, 0, 3].into(),
            1234,
            [10, 0, 0, 1].into(),
            80,
            b"hello",
        );
        let header = crate::node::header::TEST_HEADER.to_bytes();
        let datagram = [&header[..], packet.bytes()].concat();
        let mut buf = [0; 128];
        for (i, peer) in [&first, &second].into_iter().enumerate() {
            peer.send_to(&handshake, addr).await.unwrap();
            let ProcessorMessage::AddNode {
                scoped_node,
                scheduler,
                ..
            } = timeout(WAIT, joins.recv()).await.unwrap().unwrap()
            else {
                panic!()
            };
            assert_eq!(scoped_node.remote_node_id, 3);
            assert_eq!(scoped_node.scope, TransportScope::Tree(1));
            if i == 1 {
                // Fill the last slot too before draining the original peer's queue.
                buf[29] = 5;
                first.send_to(&buf[..datagram.len()], addr).await.unwrap();
                for seq in 1..=5 {
                    let Some(ProcessorPacket::ProcessPacket(p)) =
                        timeout(WAIT, packets.recv()).await.unwrap()
                    else {
                        panic!()
                    };
                    assert_eq!(p.bytes()[1], seq);
                }
            }
            // A duplicate must not replace the live stream or obscure a later port change.
            peer.send_to(&handshake, addr).await.unwrap();
            peer.send_to(&[0; 48], addr).await.unwrap();
            peer.send_to(&datagram, addr).await.unwrap();
            let Some(ProcessorPacket::ProcessPacket(received)) =
                timeout(WAIT, packets.recv()).await.unwrap()
            else {
                panic!()
            };
            assert_eq!(received.bytes(), packet.bytes());
            assert_eq!(received.envelope.scope, TransportScope::Tree(1));
            assert!(joins.is_empty());
            scheduler.send(received).await;
            let (n, src) = timeout(WAIT, peer.recv_from(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(src, addr);
            assert_eq!(&buf[..n], datagram);
            if i == 0 {
                // One packet each in the processor channel, reader, peer channel and listener.
                for seq in 1..=4 {
                    buf[29] = seq;
                    peer.send_to(&buf[..n], addr).await.unwrap();
                }
            }
        }
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        timeout(WAIT, async {
            while UdpSocket::bind(addr).await.is_err() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("listener leaked a socket reader");
    }

    #[tokio::test]
    async fn client_receives_large_datagrams_after_small_ones() {
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client = UdpClient {
            config: LocalConfig::default(),
        };
        let addr = peer.local_addr().unwrap().to_string();
        let mut stream = client.connect(3, &addr, TransportScope::Tree(1)).await;
        let mut handshake = [0; 64];
        let (n, client_addr) = timeout(WAIT, peer.recv_from(&mut handshake))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(&handshake[..n], &[7, 1, 0, 2, 0, 0, 0, 0]);

        for (round, size) in SIZES.repeat(8).into_iter().enumerate() {
            let sent = payload(round, size);
            peer.send_to(&sent, client_addr).await.unwrap();
            let received = timeout(WAIT, stream.receiver.recv()).await.unwrap();
            let received = received.expect("the receive task stopped");
            assert!(received.as_slice() == sent, "datagram {round} was damaged");
        }
    }

    #[tokio::test]
    async fn dropping_an_idle_udp_client_stream_releases_its_socket() {
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client = UdpClient {
            config: LocalConfig::default(),
        };
        let stream = client
            .connect(
                2,
                &peer.local_addr().unwrap().to_string(),
                TransportScope::Default,
            )
            .await;
        let socket = Arc::downgrade(&stream.socket);
        drop(stream);
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while socket.strong_count() > 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("UDP receive task retained the old client socket");
    }

    #[tokio::test]
    async fn accepts_9028_bytes_after_small_datagrams() {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = socket.local_addr().unwrap();
        let mut buf = BytesMut::new();
        // Leave 9,016 bytes in the old 36,016-byte allocation.
        for size in [1_400; 19].into_iter().chain([400, 9_028]) {
            let sent = payload(0, size);
            peer.send_to(&sent, addr).await.unwrap();
            let (received, _) = timeout(WAIT, receive(&socket, &mut buf))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(received.len(), size);
            assert_eq!(received, sent);
        }
    }
}
