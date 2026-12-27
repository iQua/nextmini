use std::collections::HashMap;
use std::future::pending;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::BytesMut;
use socket2::SockRef;
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, mpsc};
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, error, info, warn};

use crate::node::RECEIVE_BUF_SIZE;
use crate::node::config::LocalConfig;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::network::interface::{NetworkInterfaceHandle, NetworkStream};
use crate::node::network::listener::startup_failed;
use crate::node::network::scope::TransportScope;
use crate::node::packet::{Packet, PacketBuf};
use crate::node::processor::ProcessorHandle;
use crate::node::scheduler::sched::SchedulerHandle;

const HANDSHAKE_MAGIC: u8 = 0xAA;
const HANDSHAKE_LEN: usize = 1 + TransportScope::ENCODED_LEN;
const SOCKET_BUFFER_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_UDP_WORKERS: usize = 2;
// Several datagrams share one allocation.
const RECEIVE_CHUNK_SIZE: usize = 4 * RECEIVE_BUF_SIZE;

#[derive(Clone, Debug)]
struct PeerState {
    sender: mpsc::Sender<PacketBuf>,
    remote_node_id: usize,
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
        let peers: Arc<Mutex<HashMap<SocketAddr, PeerState>>> =
            Arc::new(Mutex::new(HashMap::new()));

        let worker_count = determine_worker_count(self.config.num_packet_processors);

        for _ in 0..worker_count {
            let socket = Arc::clone(&socket);
            let peers = Arc::clone(&peers);
            let config = self.config.clone();
            let processors = self.processors.clone();
            let reporter = self.reporter.clone();

            tokio::spawn(async move {
                let mut recv_buf = BytesMut::new();
                loop {
                    let (datagram, remote_addr) = match receive(&socket, &mut recv_buf).await {
                        Ok(res) => res,
                        Err(e) => {
                            warn!("UDP server recv_from failed: {e}");
                            continue;
                        }
                    };

                    let len = datagram.len();
                    if len == 0 {
                        continue;
                    }

                    let frame = PacketBuf::from_bytes_mut(datagram);
                    let payload = frame.as_slice();
                    let is_handshake = payload[0] == HANDSHAKE_MAGIC && len == HANDSHAKE_LEN;

                    if is_handshake {
                        let mut handshake_buf = [0u8; TransportScope::ENCODED_LEN];
                        handshake_buf.copy_from_slice(&payload[1..]);
                        let Some((remote_node_id, scope)) =
                            TransportScope::decode_handshake(&handshake_buf)
                        else {
                            warn!("UDP server received invalid scoped transport handshake.");
                            continue;
                        };

                        {
                            let peers_guard = peers.lock().await;
                            if peers_guard.contains_key(&remote_addr) {
                                debug!(
                                    "UDP server received duplicate handshake from {remote_addr} (node {remote_node_id}), ignoring."
                                );
                                continue;
                            }
                        }

                        let (sender, receiver) = mpsc::channel(config.channel_capacity);
                        let udp_stream = UdpStream::new(socket.clone(), remote_addr, receiver);

                        let network_interface = NetworkInterfaceHandle::new(
                            config.clone(),
                            NetworkStream::Udp(udp_stream),
                            processors.clone(),
                            reporter.clone(),
                            remote_node_id,
                            scope,
                        )
                        .await;

                        let scheduler = SchedulerHandle::new(config.clone(), network_interface);

                        if let Err(e) = processors.add_node(remote_node_id, scope, scheduler) {
                            error!(
                                "Failed to add UDP peer {} (addr {}): {}",
                                remote_node_id, remote_addr, e
                            );
                            continue;
                        }

                        {
                            let mut peers_guard = peers.lock().await;
                            peers_guard.insert(
                                remote_addr,
                                PeerState {
                                    sender: sender.clone(),
                                    remote_node_id,
                                },
                            );
                        }

                        info!(
                            "UDP {:?} connection established with node {} at {}.",
                            scope, remote_node_id, remote_addr
                        );

                        continue;
                    }

                    let peer_sender = {
                        let peers_guard = peers.lock().await;
                        peers_guard
                            .get(&remote_addr)
                            .map(|state| (state.sender.clone(), state.remote_node_id))
                    };

                    if let Some((sender, remote_node_id)) = peer_sender {
                        if let Err(e) = sender.send(frame).await {
                            warn!(
                                "UDP packet delivery to node {} (addr {}) failed: {}",
                                remote_node_id, remote_addr, e
                            );

                            let mut peers_guard = peers.lock().await;
                            peers_guard.remove(&remote_addr);
                        }
                    } else {
                        debug!(
                            "UDP server received packet from unknown peer {remote_addr}, dropping."
                        );
                    }
                }
            });
        }

        pending::<()>().await;
    }
}

/// UDP client for connecting to a remote node.
pub struct UdpClient {
    pub config: LocalConfig,
}

impl UdpClient {
    pub async fn connect(
        &self,
        _remote_node_id: usize,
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

        let local_node_id = self.config.node_id;
        let mut handshake = [0u8; HANDSHAKE_LEN];
        handshake[0] = HANDSHAKE_MAGIC;
        handshake[1..].copy_from_slice(&scope.encode_handshake(local_node_id));

        socket
            .send(&handshake)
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

                        if datagram.len() == HANDSHAKE_LEN && datagram[0] == HANDSHAKE_MAGIC {
                            continue;
                        }

                        let packet_buf = PacketBuf::from_bytes_mut(datagram);
                        if packet_sender.send(packet_buf).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        warn!("UDP client recv failed: {e}");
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
    receiver: mpsc::Receiver<PacketBuf>,
    processors: ProcessorHandle,
}

impl UdpReader {
    pub fn new(
        receiver: mpsc::Receiver<PacketBuf>,
        processors: ProcessorHandle,
        scope: TransportScope,
    ) -> Self {
        let _ = scope;
        Self {
            receiver,
            processors,
        }
    }

    pub async fn run(&mut self) {
        while let Some(buf) = self.receiver.recv().await {
            let packet_size = buf.len();
            if packet_size < 20 {
                continue;
            }

            let packet = Packet::new(packet_size, buf);
            self.processors.process_packet(packet).await;
        }
    }
}

/// Sends packets to a specific UDP peer.
pub struct UdpWriter {
    socket: Arc<UdpSocket>,
    remote_addr: SocketAddr,
}

impl UdpWriter {
    pub fn new(socket: Arc<UdpSocket>, remote_addr: SocketAddr) -> Self {
        Self {
            socket,
            remote_addr,
        }
    }

    pub async fn write_packets(&mut self, packets: Vec<Packet>) -> std::io::Result<()> {
        for packet in packets {
            let slice = packet.bytes();
            let written = self
                .socket
                .send_to(slice, self.remote_addr)
                .await
                .map_err(|e| std::io::Error::new(e.kind(), format!("udp send failed: {e}")))?;

            if written != slice.len() {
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

fn determine_worker_count(num_packet_processors: usize) -> usize {
    if num_packet_processors == 0 {
        DEFAULT_UDP_WORKERS
    } else {
        num_packet_processors
    }
    .max(1)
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
    async fn client_receives_large_datagrams_after_small_ones() {
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client = UdpClient {
            config: LocalConfig::default(),
        };
        let addr = peer.local_addr().unwrap().to_string();
        let mut stream = client.connect(3, &addr, TransportScope::Tree(1)).await;
        let mut handshake = [0; 64];
        let (_, client_addr) = timeout(WAIT, peer.recv_from(&mut handshake))
            .await
            .unwrap()
            .unwrap();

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
}
