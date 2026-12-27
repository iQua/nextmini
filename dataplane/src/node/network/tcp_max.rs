use std::io::{self, Error, ErrorKind};
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::tcp::OwnedReadHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep, timeout_at};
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
                    0x05 => Self::handle_socks5_request(&mut stream).await?,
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

    /// Handles connection request from an external client using the SOCKS5 protocol.
    async fn handle_socks5_request(stream: &mut TcpStream) -> io::Result<FlowId> {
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
            let response = [0x05, 0x07, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
            stream.write_all(&response).await?;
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

                // sends a response indicating success
                let response = [0x05, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
                stream.write_all(&response).await?;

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

        let sent = Direction::default();
        let received = Arc::new(Direction::default());
        let mut receiver = AbortOnDropHandle::new(tokio::spawn(receive(
            read,
            self.processor.clone(),
            received.clone(),
        )));

        let send = async {
            let mut ticks = interval_at(Instant::now() + TICK, TICK);
            // A write that took minutes does not count as silence.
            ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
            let mut silent = Duration::ZERO;
            loop {
                if !batch.is_empty() {
                    framing::write_packets(&mut write, &batch).await?;
                    batch.iter().for_each(|packet| sent.record(packet));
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
                    }
                    _ = ticks.tick() => {
                        let (sent, received) = (sent.take(), received.take());
                        if (sent | received) & RECENT != 0 {
                            silent = Duration::ZERO;
                            continue;
                        }
                        silent += TICK;
                        // After a replacement, the flow ends on another connection.
                        let sent = if current { sent } else { 0 };
                        if silent >= allowed_silence(sent, received) {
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

/// Hands the packets of a flow to the processors until the connection ends.
async fn receive(read: OwnedReadHalf, processors: ProcessorHandle, received: Arc<Direction>) {
    let mut read = BufReader::with_capacity(32 * 1024, read);
    loop {
        // A buffered frame can skip both socket reads, so charge them here. The other tasks of
        // this thread would starve otherwise.
        for _ in 0..2 {
            tokio::task::consume_budget().await;
        }
        match framing::read_packet(&mut read).await {
            Ok(packet) => {
                received.record(&packet);
                processors.process_packet(packet).await;
            }
            Err(error) if error.kind() == ErrorKind::UnexpectedEof => return,
            Err(error) => return warn!(%error, "Max-mode packet reader stopped"),
        }
    }
}

/// How often a flow checks for silence.
const TICK: Duration = Duration::from_secs(1);
/// The last acknowledgement of a closed TCP connection follows its FIN within this time.
const CLOSED_SILENCE: Duration = Duration::from_secs(1);
/// For all flows that are not known to be open: UDP, ping, and TCP without a reply.
const IDLE_SILENCE: Duration = Duration::from_secs(60);
/// An open TCP connection may be idle. This is the minimum that RFC 5382 asks of a NAT.
const OPEN_SILENCE: Duration = Duration::from_secs(2 * 3600 + 4 * 60);

/// What one direction of a flow has carried: any packet since the last check, and TCP packets that
/// leave the application's connection open, close its direction or reset it.
#[derive(Default)]
struct Direction(AtomicU8);

const RECENT: u8 = 1;
const OPEN: u8 = 2;
const CLOSED: u8 = 4;
const RESET: u8 = 8;

impl Direction {
    fn record(&self, packet: &Packet) {
        let before = self.0.load(Ordering::Relaxed);
        let state = match packet.tcp_flags() {
            None => before,
            Some(flags) if flags & Packet::TCP_RST != 0 => RESET,
            Some(flags) if flags & Packet::TCP_FIN != 0 => CLOSED,
            // The same addresses and ports are in use again.
            Some(flags) if flags & Packet::TCP_SYN != 0 => OPEN,
            Some(_) if before & (CLOSED | RESET) != 0 => before,
            Some(_) => OPEN,
        } | RECENT;
        // Each direction has one writer. Most packets change nothing.
        if state != before {
            self.0.store(state, Ordering::Relaxed);
        }
    }

    /// Returns the state and starts a new check.
    fn take(&self) -> u8 {
        self.0.fetch_and(!RECENT, Ordering::Relaxed)
    }
}

/// How long the connection of a flow may stay silent. The next packet opens a new one, but the
/// destination may have no way to connect back to the source. So a connection stays while a TCP
/// connection that uses both of its directions is open. If the replies take another path, only one
/// direction counts.
fn allowed_silence(sent: u8, received: u8) -> Duration {
    let either = sent | received;
    if either & RESET != 0 || either & (OPEN | CLOSED) == CLOSED {
        CLOSED_SILENCE
    } else if sent & (OPEN | CLOSED) != 0 && received & (OPEN | CLOSED) != 0 {
        OPEN_SILENCE
    } else {
        IDLE_SILENCE
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            let directions = [sent, received].map(|packets| {
                let direction = Direction::default();
                packets.iter().for_each(|packet| direction.record(packet));
                direction.take();
                direction.take()
            });
            let [sent, received] = directions;
            assert_eq!((sent | received) & RECENT, 0);
            assert_eq!(
                allowed_silence(sent, received),
                expected,
                "{sent} {received}"
            );
        }
    }
}
