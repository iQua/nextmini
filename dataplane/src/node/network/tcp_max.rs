use std::io::{self, Error, ErrorKind};
use std::net::IpAddr;
use std::time::Duration;

use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::tcp::OwnedReadHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, interval_at, sleep, timeout_at};
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, warn};

use crate::node::config::LocalConfig;
use crate::node::controller::reporter::{ControllerReporterHandle, FlowMetric};
use crate::node::network::framing;
use crate::node::network::listener::{serve_tcp, startup_failed};
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;
use crate::node::{FlowId, NodeId};

/// How long packets of a flow may wait for its connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// A node that restarts refuses connections for a moment.
const RECONNECT_PAUSE: Duration = Duration::from_secs(1);

/// How many packets one write takes.
const WRITE_BATCH: usize = 32;

pub struct TcpMaxServer {
    // Retained for runtime scheduler initialization.
    processors: ProcessorHandle,
}

/// TcpMaxServer supports both SOCKS5 proxy requests and direct TCP max connections.
impl TcpMaxServer {
    pub fn new(processors: ProcessorHandle) -> Self {
        Self { processors }
    }

    /// Accepts incoming TCP connections.
    pub async fn start_listening(&mut self, addr: &str) {
        let listener = match TcpListener::bind(addr).await {
            Ok(listener) => listener,
            Err(error) => return startup_failed("TCP max", addr, error),
        };

        self.serve(listener).await;
    }

    pub(super) async fn serve(&self, listener: TcpListener) {
        serve_tcp(listener, |mut stream| {
            let processors = self.processors.clone();
            async move {
                keep_alive(&stream);
                let flow_id = match stream.read_u8().await? {
                    0x05 => {
                        let id = Self::read_socks5_request(&mut stream).await?;
                        Self::reply_socks5(&mut stream, 0).await?;
                        id
                    }
                    0x06 => stream.read_u128().await?,
                    _ => {
                        return Err(Error::new(
                            ErrorKind::InvalidData,
                            "unsupported max protocol",
                        ));
                    }
                };
                processors.inbound_max_request(flow_id, stream).await;
                Ok(())
            }
        })
        .await;
    }

    pub async fn reply_socks5(stream: &mut TcpStream, code: u8) -> io::Result<()> {
        stream.write_all(&[5, code, 0, 1, 0, 0, 0, 0, 0, 0]).await
    }

    /// After the listener reads version 5, leave the CONNECT reply to the caller.
    /// A proxy that knows the result of the downstream dial can report it here.
    pub async fn read_socks5_request(stream: &mut TcpStream) -> io::Result<FlowId> {
        // reads the number of verfication methods supported
        let mut nmethods = [0u8; 1];
        stream.read_exact(&mut nmethods).await?;

        // only supports no authentication for now
        let mut methods = vec![0u8; nmethods[0] as usize];
        stream.read_exact(&mut methods).await?;

        if !methods.contains(&0) {
            stream.write_all(&[0x05, 0xff]).await?;
            return Err(Error::new(
                ErrorKind::NotFound,
                "No supported authentication method",
            ));
        }
        stream.write_all(&[0x05, 0x00]).await?;

        // reads the request header
        let mut request_header = [0u8; 4];
        stream.read_exact(&mut request_header).await?;

        if request_header[0] != 0x05 {
            stream.write_all(&[0x05, 0xff]).await?;
            return Err(Error::new(ErrorKind::NotFound, "Not a SOCKS5 request"));
        }

        // only supports connect requests
        if request_header[1] != 0x01 {
            Self::reply_socks5(stream, 7).await?;
            return Err(Error::new(ErrorKind::NotFound, "Unsupported request type"));
        }

        // only supports TCP requests
        match request_header[3] {
            // ipv4 protocol
            0x01 => {
                // reads the server address and port number
                let mut server_address_buf = [0u8; 4];
                stream.read_exact(&mut server_address_buf).await?;
                let mut server_port_buf = [0u8; 2];
                stream.read_exact(&mut server_port_buf).await?;

                let server_ip = u32::from_be_bytes(server_address_buf);
                let server_port = u16::from_be_bytes(server_port_buf);

                // obtains the client address and port number
                let client_addr = stream.peer_addr()?;
                let client_port = client_addr.port();

                let client_ip = match client_addr.ip() {
                    IpAddr::V4(ipv4) => u32::from(ipv4),
                    IpAddr::V6(_) => {
                        return Err(Error::new(ErrorKind::Unsupported, "IPv6 not supported"));
                    }
                };

                // obtains the flow ID from the client address and port number
                let flow_id = ((client_ip as u128) << 96)
                    | ((server_ip as u128) << 64)
                    | ((client_port as u128) << 48)
                    | ((server_port as u128) << 32);

                Ok(flow_id)
            }

            _ => {
                stream.write_all(&[0x05, 0xff]).await?;
                Err(Error::new(ErrorKind::NotFound, "Unsupported request type"))
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct TcpMaxClient {
    config: LocalConfig,
    processor: ProcessorHandle,
    reporter: ControllerReporterHandle,
}

impl TcpMaxClient {
    pub fn new(
        config: LocalConfig,
        processor: ProcessorHandle,
        reporter: ControllerReporterHandle,
    ) -> Self {
        Self {
            config,
            processor,
            reporter,
        }
    }

    /// Creates the queue for `carry`.
    pub fn queue(&self) -> (mpsc::Sender<Packet>, mpsc::Receiver<Packet>) {
        mpsc::channel(self.config.queue_capacity.max(1))
    }

    /// Carries the packets of one flow over a connection of its own, in both directions, until the
    /// flow ends or the connection breaks. The queue closes then, and the next packet of the flow
    /// needs a new connection.
    pub async fn carry(
        self,
        flow_id: FlowId,
        remote_node_id: NodeId,
        connect: impl Future<Output = io::Result<TcpStream>>,
        mut packets: mpsc::Receiver<Packet>,
    ) {
        let mut batch = Vec::new();
        // False after a newer connection has replaced this one, which then only receives.
        let mut current = true;

        let connected = {
            let mut connect = std::pin::pin!(connect);
            loop {
                tokio::select! {
                    connected = &mut connect => break connected,
                    // Empties the queue, so that no sender ever waits for a node that is down.
                    count = packets.recv_many(&mut batch, WRITE_BATCH), if current => {
                        current = count > 0;
                        batch.truncate(packets.max_capacity());
                    }
                }
            }
        };
        let (read, mut write) = match connected {
            Ok(stream) => stream.into_split(),
            Err(error) => {
                warn!(flow_id, remote_node_id, %error, "Failed to connect a max-mode flow");
                return;
            }
        };

        let (report, mut reports) = watch::channel(Direction::Unused);
        let mut receiver =
            AbortOnDropHandle::new(tokio::spawn(receive(read, self.processor.clone(), report)));

        let send = async {
            let mut ticks = interval_at(Instant::now() + TICK, TICK);
            let (mut sent, mut received) = (Direction::Unused, Direction::Unused);
            let mut active = Instant::now();
            loop {
                if !batch.is_empty() {
                    framing::write_packets(&mut write, &batch).await?;
                    sent = batch.iter().fold(sent, Direction::after);
                    active = Instant::now();
                    self.reporter.send(vec![FlowMetric {
                        flow_id,
                        local_node_id: self.config.node_id,
                        remote_node_id,
                        bytes: batch.iter().map(|packet| packet.packet_size).sum(),
                    }]);
                    batch.clear();
                }
                tokio::select! {
                    count = packets.recv_many(&mut batch, WRITE_BATCH), if current => {
                        current = count > 0;
                        if !current {
                            // The flow now ends on the newer connection.
                            sent = Direction::Unused;
                        }
                    }
                    Ok(()) = reports.changed() => {
                        received = *reports.borrow_and_update();
                        active = Instant::now();
                    }
                    _ = ticks.tick() => {
                        if active.elapsed() >= allowed_silence(sent, received) {
                            // Sends what arrived in the meantime before it lets go.
                            packets.close();
                            if packets.is_empty() {
                                return io::Result::Ok(());
                            }
                        }
                    }
                }
            }
        };
        tokio::select! {
            _ = &mut receiver => {}
            result = send => if let Err(error) = result {
                warn!(flow_id, remote_node_id, %error, "Failed to send on a max-mode connection");
            }
        }
        debug!(flow_id, remote_node_id, "Closed a max-mode connection");
    }

    /// Connects to the max port of the next hop for this flow.
    pub async fn connect(flow_id: FlowId, addr: &str) -> io::Result<TcpStream> {
        let deadline = Instant::now() + CONNECT_TIMEOUT;
        let mut stream = loop {
            match connect_before(deadline, addr).await {
                Err(_) if Instant::now() + RECONNECT_PAUSE < deadline => {
                    sleep(RECONNECT_PAUSE).await;
                }
                result => break result?,
            }
        };
        // The first byte tells a max-mode connection from a SOCKS5 request.
        let mut header = [0x06; 17];
        header[1..].copy_from_slice(&flow_id.to_be_bytes());
        stream.write_all(&header).await?;
        Ok(stream)
    }

    /// Connects to a server outside the overlay. It gets the client's bytes and nothing else.
    pub async fn connect_external(addr: &str) -> io::Result<TcpStream> {
        connect_before(Instant::now() + CONNECT_TIMEOUT, addr).await
    }
}

async fn connect_before(deadline: Instant, addr: &str) -> io::Result<TcpStream> {
    let stream = timeout_at(deadline, TcpStream::connect(addr)).await??;
    // disables Nagle's algorithm to reduce extra latency in the outer TCP
    if let Err(error) = stream.set_nodelay(true) {
        warn!(addr, %error, "Failed to set TCP_NODELAY on a max-mode connection");
    }
    keep_alive(&stream);
    Ok(stream)
}

/// Lets the kernel find out that the peer has vanished. An idle or spliced connection has no other
/// way to notice.
fn keep_alive(stream: &TcpStream) {
    let probes = TcpKeepalive::new()
        .with_time(Duration::from_secs(60))
        .with_interval(Duration::from_secs(10));
    if let Err(error) = SockRef::from(stream).set_tcp_keepalive(&probes) {
        warn!(%error, "Failed to enable keepalive on a max-mode connection");
    }
}

/// Hands the packets of a flow to the processors until the connection ends. Reports the state of
/// this direction when it changes, and once per tick while packets arrive.
async fn receive(
    read: OwnedReadHalf,
    processors: ProcessorHandle,
    report: watch::Sender<Direction>,
) {
    let mut read = BufReader::with_capacity(32 * 1024, read);
    let mut received = Direction::Unused;
    let mut reported = Instant::now();
    loop {
        // A buffered frame can skip both socket reads, so charge them here. The other tasks of
        // this thread would starve otherwise.
        for _ in 0..2 {
            tokio::task::consume_budget().await;
        }
        match framing::read_packet(&mut read).await {
            Ok(packet) => {
                let before = received;
                received = received.after(&packet);
                if received != before || reported.elapsed() >= TICK {
                    reported = Instant::now();
                    let _ = report.send(received);
                }
                processors.process_packet(packet).await;
            }
            Err(error) if error.kind() == ErrorKind::UnexpectedEof => return,
            Err(error) => return warn!(%error, "Max-mode packet reader stopped"),
        }
    }
}

/// How often a flow checks for silence.
const TICK: Duration = Duration::from_secs(1);
/// The last acknowledgement of a closed TCP connection follows its FIN within this time. It is
/// longer than a tick, so that the reports of a direction in use cannot look like silence.
const CLOSED_SILENCE: Duration = Duration::from_secs(2);
/// For all flows that are not known to be open: UDP, ping, and TCP without a reply.
const IDLE_SILENCE: Duration = Duration::from_secs(60);
/// An open TCP connection may be idle. This is the minimum that RFC 5382 asks of a NAT.
const OPEN_SILENCE: Duration = Duration::from_secs(2 * 3600 + 4 * 60);

/// What the TCP packets in one direction of a flow say about the application's connection. Other
/// packets say nothing.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Direction {
    Unused,
    Open,
    Closed,
    Reset,
}

impl Direction {
    fn after(self, packet: &Packet) -> Self {
        match packet.tcp_flags() {
            None => self,
            Some(flags) if flags & Packet::TCP_RST != 0 => Self::Reset,
            Some(flags) if flags & Packet::TCP_FIN != 0 => Self::Closed,
            // The same addresses and ports are in use again.
            Some(flags) if flags & Packet::TCP_SYN != 0 => Self::Open,
            Some(_) if self == Self::Unused => Self::Open,
            Some(_) => self,
        }
    }
}

/// How long the connection of a flow may stay silent. The next packet opens a new one, but the
/// destination may have no way to connect back to the source. So a connection stays while a TCP
/// connection that uses both of its directions is open. If the replies take another path, only one
/// direction counts.
fn allowed_silence(sent: Direction, received: Direction) -> Duration {
    use Direction::{Closed, Open, Reset, Unused};
    match (sent, received) {
        (Reset, _) | (_, Reset) => CLOSED_SILENCE,
        (Closed, Closed | Unused) | (Unused, Closed) => CLOSED_SILENCE,
        (Unused, _) | (_, Unused) => IDLE_SILENCE,
        (Open, _) | (_, Open) => OPEN_SILENCE,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::FlowIdExt;

    #[tokio::test]
    async fn socks_request_leaves_the_connect_reply_to_the_caller() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(address).await.unwrap();
        let (mut proxy, peer) = listener.accept().await.unwrap();
        let [hi, lo] = address.port().to_be_bytes();
        // The listener has consumed the initial version byte.
        client
            .write_all(&[1, 0, 5, 1, 0, 1, 127, 0, 0, 1, hi, lo, 42])
            .await
            .unwrap();
        let id = TcpMaxServer::read_socks5_request(&mut proxy).await.unwrap();
        assert_eq!(id.dst_ip(), address.ip());
        assert_eq!(id.dst_port(), address.port());
        assert_eq!(id.src_port(), peer.port());
        assert_eq!(proxy.read_u8().await.unwrap(), 42);
        let mut method = [0; 2];
        client.read_exact(&mut method).await.unwrap();
        assert_eq!(method, [5, 0]);
        proxy.shutdown().await.unwrap();
        let mut early_reply = Vec::new();
        client.read_to_end(&mut early_reply).await.unwrap();
        assert!(early_reply.is_empty(), "premature reply {early_reply:?}");
    }

    fn packet(flags: u8) -> Packet {
        let packet =
            Packet::build_ipv4_tcp_packet([10, 0, 0, 1].into(), 1, [10, 0, 0, 2].into(), 2, b"");
        let mut bytes = packet.bytes().to_vec();
        bytes[33] = flags;
        Packet::from_vec(bytes)
    }

    #[test]
    fn a_connection_stays_until_both_directions_of_the_flow_have_ended() {
        const ACK: u8 = 0x10;
        let (syn, fin, rst) = (
            packet(Packet::TCP_SYN),
            packet(Packet::TCP_FIN | ACK),
            packet(Packet::TCP_RST),
        );
        let (ack, udp) = (packet(ACK), {
            let mut bytes = packet(0).bytes().to_vec();
            bytes[9] = 17;
            Packet::from_vec(bytes)
        });
        for (sent, received, expected) in [
            (vec![], vec![], IDLE_SILENCE),
            (vec![&udp], vec![&udp], IDLE_SILENCE),
            // No reply: refused behind another path, or filtered.
            (vec![&syn], vec![], IDLE_SILENCE),
            (vec![&syn, &ack], vec![&syn, &ack], OPEN_SILENCE),
            // The peer may still answer after a request that ended with a FIN.
            (vec![&syn, &fin], vec![&syn, &ack], OPEN_SILENCE),
            (vec![&syn, &fin, &ack], vec![&syn, &fin], CLOSED_SILENCE),
            // The replies take another path.
            (vec![&syn, &fin, &ack], vec![], CLOSED_SILENCE),
            (vec![], vec![&syn, &fin, &ack], CLOSED_SILENCE),
            (vec![&syn], vec![&rst], CLOSED_SILENCE),
            // A new connection with the same addresses and ports.
            (
                vec![&syn, &fin, &ack, &syn],
                vec![&syn, &fin, &syn],
                OPEN_SILENCE,
            ),
            (vec![&syn, &syn], vec![&rst, &syn], OPEN_SILENCE),
        ] {
            let [sent, received] = [sent, received].map(|packets| {
                packets
                    .into_iter()
                    .fold(Direction::Unused, Direction::after)
            });
            assert_eq!(
                allowed_silence(sent, received),
                expected,
                "{sent:?} {received:?}"
            );
        }
    }
}
