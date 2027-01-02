use std::io::{self, Error, ErrorKind};
use std::time::Duration;

use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::tcp::OwnedReadHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, interval_at, sleep, timeout_at};
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, warn};

use crate::node::config::LocalConfig;
use crate::node::connector::ConnectorMessage;
use crate::node::controller::reporter::{ControllerReporterHandle, FlowMetric};
use crate::node::header::{CONTROL, Header};
use crate::node::network::framing;
use crate::node::network::listener::{handoff, serve_tcp, startup_failed};
use crate::node::network::socks5;
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;
use crate::node::{FlowId, NodeId};

/// How long packets of a flow may wait for its connection.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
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
            Err(error) => return startup_failed(self.processors.config(), "TCP max", addr, error),
        };

        self.serve(listener).await;
    }

    pub(super) async fn serve(&self, listener: TcpListener) {
        serve_tcp(listener, |mut stream| {
            let processors = self.processors.clone();
            async move {
                keep_alive(&stream);
                let mut version = [0];
                let (id, opening) = if stream.peek(&mut version).await? == 1 && version == [5] {
                    (socks5::request(&mut stream).await?, None)
                } else {
                    let (header, form, id) = read_opening(&mut stream).await?;
                    if !matches!(form, STREAM | PACKETS) {
                        return Err(Error::new(
                            ErrorKind::InvalidData,
                            "invalid max opening form",
                        ));
                    }
                    (id, Some((header, form)))
                };
                let msg = ConnectorMessage::InboundMaxRequest(id, opening, stream);
                handoff(&processors, msg).await
            }
        })
        .await;
    }
}

pub(super) const OPENING_VERSION: u8 = 6;
pub(crate) const STREAM: u8 = 2;
pub(crate) const PACKETS: u8 = 3;

/// Each listener checks the returned form before reading its own payload.
pub(crate) async fn read_opening(
    stream: &mut (impl AsyncRead + Unpin),
) -> io::Result<(Header, u8, FlowId)> {
    if stream.read_u8().await? != OPENING_VERSION {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "unsupported flow opening",
        ));
    }
    let mut bytes = [0; 41];
    stream.read_exact(&mut bytes).await?;
    let form = bytes[28];
    let header = Header::parse(&bytes)
        .filter(|h| h.kind == CONTROL && h.path != 0)
        .ok_or_else(|| Error::new(ErrorKind::InvalidData, "invalid flow opening"))?;
    let mut id = [0; 16];
    id[..12].copy_from_slice(&bytes[29..]);
    Ok((header, form, FlowId::from_be_bytes(id)))
}

pub(crate) async fn write_opening(
    stream: &mut (impl AsyncWrite + Unpin),
    header: Header,
    form: u8,
    flow_id: FlowId,
) -> io::Result<()> {
    let mut bytes = [0; 42];
    bytes[0] = OPENING_VERSION;
    bytes[1..29].copy_from_slice(&header.to_bytes());
    bytes[29] = form;
    bytes[30..].copy_from_slice(&flow_id.to_be_bytes()[..12]);
    stream.write_all(&bytes).await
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
        mpsc::channel(self.config.queue_capacity().max(1))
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
    pub(crate) async fn connect(
        addr: &str,
        header: Header,
        form: u8,
        flow_id: FlowId,
    ) -> io::Result<TcpStream> {
        let deadline = Instant::now() + CONNECT_TIMEOUT;
        let mut stream = loop {
            match connect_before(deadline, addr).await {
                Err(_) if Instant::now() + RECONNECT_PAUSE < deadline => {
                    sleep(RECONNECT_PAUSE).await;
                }
                result => break result?,
            }
        };
        timeout_at(deadline, write_opening(&mut stream, header, form, flow_id)).await??;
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
pub(crate) fn keep_alive(stream: &TcpStream) {
    let probes = TcpKeepalive::new()
        .with_time(Duration::from_secs(60))
        .with_interval(Duration::from_secs(10));
    if let Err(error) = SockRef::from(stream).set_tcp_keepalive(&probes) {
        warn!(%error, "Failed to enable TCP keepalive");
    }
}

/// Hands the packets of a flow to the processors until the connection ends. Reports the state of
/// this direction when it changes, and once per tick while packets arrive.
async fn receive(
    read: OwnedReadHalf,
    mut processors: ProcessorHandle,
    report: watch::Sender<Direction>,
) {
    let mut read = BufReader::with_capacity(32 * 1024, read);
    let mut drops = framing::Drops::default();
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
                if !processors.is_local(packet.flow_id) {
                    drops.add(
                        1,
                        "nonlocal packet on max connection",
                        None,
                        Some(packet.flow_id),
                    );
                    continue;
                }
                let before = received;
                received = received.after(&packet);
                if received != before || reported.elapsed() >= TICK {
                    reported = Instant::now();
                    let _ = report.send(received);
                }
                processors.process_input(packet).await;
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
    use tokio::time::timeout;

    use super::*;

    // The kernel of a receiver that stands still answers the probes, so its sender waits on.
    #[tokio::test]
    async fn a_receiver_that_does_not_read_outlasts_the_keepalive() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut sender = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut receiver, _) = listener.accept().await.unwrap();
        keep_alive(&sender);
        let second = Duration::from_secs(1);
        let fast = TcpKeepalive::new()
            .with_time(second)
            .with_interval(second)
            .with_retries(2);
        SockRef::from(&sender).set_tcp_keepalive(&fast).unwrap();
        let mut sent = 0;
        while let Ok(n) = timeout(second, sender.write(&[7; 65536])).await {
            sent += n.unwrap();
        }
        tokio::time::sleep(6 * second).await;
        let send = async { sender.write_all(b"again").await };
        let mut bytes = vec![0; sent + 5];
        let (sent, received) = tokio::join!(send, receiver.read_exact(&mut bytes));
        sent.unwrap();
        received.unwrap();
        assert!(bytes.ends_with(b"again"));
    }

    #[tokio::test]
    async fn tcp_opening_carries_the_path_and_twelve_address_and_port_bytes() {
        let id = Packet::flow_id_from_parts([10, 0, 0, 1].into(), 1234, [10, 0, 0, 2].into(), 443);
        let expected = [
            6, 5, 64, 0x88, 0xb6, 0, 0, 1, 0, 255, 78, 129, 4, 64, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 0,
            0, 0, 0, 42, 3, 10, 0, 0, 1, 10, 0, 0, 2, 4, 210, 1, 187,
        ];
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let header = Header {
            kind: CONTROL,
            ..crate::node::header::TEST_HEADER
        };
        let addr = listener.local_addr().unwrap().to_string();
        let mut client = TcpMaxClient::connect(&addr, header, PACKETS, id)
            .await
            .unwrap();
        let (mut server, _) = listener.accept().await.unwrap();
        client.shutdown().await.unwrap();
        let mut bytes = Vec::new();
        server.read_to_end(&mut bytes).await.unwrap();
        assert_eq!(bytes, expected);
        let mut legacy = [0; 42];
        legacy[0] = 6;
        legacy[1..17].copy_from_slice(&id.to_be_bytes());
        assert!(read_opening(&mut &legacy[..]).await.is_err());
        assert!(read_opening(&mut &legacy[..17]).await.is_err());
        for (index, bad) in [(3, 8), (7, 0)] {
            let mut malformed = expected;
            malformed[index] = bad;
            assert!(read_opening(&mut &malformed[..]).await.is_err());
        }
        for form in 0..=u8::MAX {
            let mut opening = expected;
            opening[29] = form;
            assert_eq!(
                read_opening(&mut &opening[..]).await.unwrap(),
                (header, form, id)
            );
        }
        server.write_all(&expected).await.unwrap();
        server.write_u8(42).await.unwrap();
        assert_eq!(
            read_opening(&mut client).await.unwrap(),
            (header, PACKETS, id)
        );
        assert_eq!(client.read_u8().await.unwrap(), 42);
    }

    #[tokio::test]
    async fn opening_rejects_unknown_versions_and_truncation_without_panicking() {
        for version in 0..=u8::MAX {
            let mut bytes: [u8; 41] = std::array::from_fn(|_| rand::random());
            bytes[0] = version;
            for len in 0..=bytes.len() {
                let mut input = &bytes[..len];
                let result = read_opening(&mut input).await;
                if version != 6 && len > 0 {
                    assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
                    assert_eq!(input, &bytes[1..len]);
                } else {
                    assert_eq!(result.unwrap_err().kind(), ErrorKind::UnexpectedEof);
                }
            }
        }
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
