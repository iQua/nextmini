//! A separate QUIC connection carries independent, flow-controlled TCP streams.

use std::collections::HashMap;
use std::future::{pending, poll_fn};
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use futures_util::FutureExt;
use nextmini_messages::SplitTcp;
use s2n_quic::connection;
use s2n_quic::provider::limits::Limits;
use s2n_quic::stream::{BidirectionalStream, ReceiveStream, SendStream};
use socket2::SockRef;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, timeout, timeout_at};
use tracing::{debug, error, warn};

use super::listener::{ACCEPT_ERROR_PAUSE, serve_tcp, startup_failed};
use super::quic::{self, StartResult};
use super::tcp_max::STREAM;
use super::wireguard::{
    Website,
    owner::{Tunnel, Update},
};
use super::{socks5, tcp_max};
use crate::node::config::{CongestionControl, LocalConfig, QuicIdentity};
use crate::node::connector::FlowRoute;
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::controller::reporter::{ControllerReporterHandle, FlowMetric};
use crate::node::header::Header;
use crate::node::home::{self, Home};
use crate::node::local::turn::{Command, Turned, Turns};
use crate::node::packet::{Envelope, Packet};
use crate::node::processor::ProcessorHandle;
use crate::node::{FlowId, FlowIdExt, NodeId};

const FLOW_WINDOW: u32 = 512 * 1024;
const MAX_FLOWS: u64 = 128;
const COPY_SIZE: usize = 64 * 1024;
const HANDSHAKE: Duration = Duration::from_secs(5);
pub(crate) const OPEN_TIMEOUT: Duration = Duration::from_secs(10);
/// A program that doesn't use the proxy waits this long for the split path, then for the turn.
const TURN_TIMEOUT: Duration = Duration::from_secs(1);
const FIN_GRACE: Duration = Duration::from_secs(3);
const CLOSE_GRACE: Duration = Duration::from_secs(1);

pub(crate) const FAILED: u8 = 1;
pub(crate) const DENIED: u8 = 2;
pub(crate) const BUSY: u8 = 3;
pub(crate) const UNREACHABLE: u8 = 4;
pub(crate) const REFUSED: u8 = 5;

pub(crate) fn limits(window: u32, local: u64, remote: u64) -> StartResult<Limits> {
    // s2n batches MAX_STREAMS and MAX_DATA updates in tenths. Without spare
    // credit, 127 stalled streams can strand the last one or its replacement.
    // The dialer's local QUIC limit still enforces the exact concurrency cap.
    // All the listener's streams can be full. Finished ones count until read.
    let credit = |n: u64| n + n.div_ceil(8);
    Ok(Limits::default()
        .with_max_open_local_bidirectional_streams(local)?
        .with_max_open_remote_bidirectional_streams(credit(remote))?
        .with_max_open_local_unidirectional_streams(0)?
        .with_max_open_remote_unidirectional_streams(0)?
        .with_max_send_buffer_size(window)?
        .with_bidirectional_local_data_window(window.into())?
        .with_bidirectional_remote_data_window(window.into())?
        // s2n accepts no more than 4 GiB for a connection.
        .with_data_window(
            (u64::from(window) * credit(credit(local.max(remote)))).min(u32::MAX.into()),
        )?
        // The first ping after a packet can restart the 30 s idle timer once.
        // Waiting the default 22.5 s to ping can hide a dead relay for 52.5 s.
        .with_max_keep_alive_period(Duration::from_secs(3))?
        .with_max_handshake_duration(HANDSHAKE)?)
}

#[derive(Clone)]
pub struct FlowLink {
    connection: connection::Handle,
    websites: mpsc::Sender<oneshot::Sender<Result<BidirectionalStream, u8>>>,
    home: Home,
    /// How long the handshake took: one round trip and the work on both nodes.
    pub(crate) round_trip: Duration,
}

// A pending opener leaves a wakeup in s2n's queue. The dialer reuses one handle for
// all websites so a full link can never accumulate a waiter per browser connection.
fn try_website(handle: &mut connection::Handle) -> Result<BidirectionalStream, u8> {
    handle
        .open_bidirectional_stream()
        .now_or_never()
        .ok_or(BUSY)?
        .map_err(|_| UNREACHABLE)
}

pub(crate) fn dial(
    address: String,
    peer: NodeId,
    congestion: CongestionControl,
    identity: Option<Arc<QuicIdentity>>,
) -> watch::Receiver<Option<FlowLink>> {
    dial_with(address, FLOW_WINDOW, MAX_FLOWS, peer, congestion, identity)
}

pub(crate) fn dial_with(
    address: String,
    window: u32,
    count: u64,
    peer: NodeId,
    congestion: CongestionControl,
    identity: Option<Arc<QuicIdentity>>,
) -> watch::Receiver<Option<FlowLink>> {
    let (publish, link) = watch::channel(None);
    tokio::spawn(async move {
        let home = match Home::flow() {
            Ok(home) => home,
            Err(error) => return warn!(%address, %error, "Failed to start a flow socket"),
        };
        home.clone().spawn(async move {
            let connect = async {
                let addr = address.parse::<SocketAddr>()?;
                let limits = limits(window, count, 0)?;
                let client = quic::client(Some(home.clone()), congestion, limits, identity.as_deref())?;
                let start = Instant::now();
                let mut conn = quic::dial(client, addr, peer).await?;
                let round_trip = start.elapsed();
                debug!(peer, %address, ?round_trip, "Connected to a flow peer");
                conn.keep_alive(true)?;
                StartResult::Ok((conn, round_trip))
            };
            let (mut conn, round_trip) = tokio::select! {
                _ = publish.closed() => return,
                result = connect => match result {
                    Ok(dialed) => dialed,
                    Err(error) => return warn!(peer, %address, %error, "Failed to dial a flow peer"),
                }
            };
            let mut opener = conn.handle();
            let (websites, mut requests) = mpsc::channel(MAX_FLOWS as usize);
            let _ = publish.send(Some(FlowLink {
                connection: conn.handle(),
                websites,
                home,
                round_trip,
            }));
            // Only the client opens streams. Accept therefore wakes on connection loss.
            loop {
                tokio::select! {
                    // A lost ACK for the last FIN must leave time for a retransmission.
                    _ = publish.closed() => {
                        tokio::time::sleep(FIN_GRACE).await;
                        break;
                    }
                    _ = conn.accept_bidirectional_stream() => break,
                    Some(reply) = requests.recv() => {
                        if !reply.is_closed() {
                            let _ = reply.send(try_website(&mut opener));
                        }
                    }
                }
            }
            drop((requests, publish, opener, conn));
            // Let the socket send CONNECTION_CLOSE before its runtime exits.
            tokio::time::sleep(CLOSE_GRACE).await;
        });
    });
    link
}

/// Only handles and immutable settings cross from the listener to a flow.
pub(crate) struct Flows {
    pub(crate) config: LocalConfig,
    pub(crate) processors: ProcessorHandle,
    pub(crate) stats: FlowStatsReporterHandle,
    pub(crate) metrics: ControllerReporterHandle,
    /// The TUN reader, on a node that splits every connection.
    pub(crate) reader: Option<mpsc::UnboundedSender<Command>>,
}

impl Flows {
    pub(crate) async fn listen(self, turns: Option<Turns>, tunnel: Option<Tunnel>) {
        let port = self.config.max_server_port;
        let flows = Arc::new(self);
        let udp = SocketAddr::from((Ipv4Addr::UNSPECIFIED, port));
        let tcp = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        let socks = async {
            match TcpListener::bind(tcp).await {
                Ok(listener) => flows.clone().proxy(listener).await,
                Err(error) => startup_failed(&flows.config, "SOCKS5", &tcp.to_string(), error),
            }
        };
        let all = async {
            let Some(turns) = turns else {
                return pending().await;
            };
            // Only the node's own address, so that nobody outside Nextmini's network gets here.
            match TcpListener::bind((flows.config.local_address, 0)).await {
                Ok(listener) => flows.clone().turned(listener, turns, tunnel).await,
                Err(error) => {
                    startup_failed(&flows.config, "split TCP", "the TUN interface", error)
                }
            }
        };
        tokio::select! {
            result = flows.clone().serve(udp) => {
                if let Err(error) = result {
                    startup_failed(&flows.config, "QUIC flow", &udp.to_string(), error);
                }
            }
            _ = socks, if flows.config.split_tcp == SplitTcp::Proxy => {}
            () = all => {}
        }
    }

    async fn serve(self: Arc<Self>, addr: SocketAddr) -> StartResult<()> {
        home::listen(async move {
            let mut server = quic::server(
                addr,
                None,
                self.config.quic_congestion_control,
                limits(FLOW_WINDOW, 0, MAX_FLOWS)?,
                self.config.quic.as_deref(),
            )?;
            while let Some((mut conn, _)) = quic::accept(&mut server).await {
                let flows = self.clone();
                tokio::spawn(async move {
                    while let Ok(Some(stream)) = conn.accept_bidirectional_stream().await {
                        // Guard before spawning, even if the future never gets polled.
                        tokio::spawn(flows.clone().hop(Side::quic(stream)));
                    }
                });
            }
            Ok(())
        })
        .await?
    }

    async fn proxy(self: Arc<Self>, listener: TcpListener) {
        serve_tcp(listener, |mut tcp| {
            let entry = self.clone();
            async move {
                let request = socks5::request(&mut tcp).await?;
                let id = Packet::flow_id_from_parts(
                    entry.config.local_address,
                    request.src_port(),
                    request.dst_ip(),
                    request.dst_port(),
                );
                let client = Side::tcp(tcp)?;
                // Release the five-second handshake slot before waiting for a dial or stream.
                tokio::spawn(entry.route(id, None, client));
                Ok(None)
            }
        })
        .await;
    }

    /// Opens a split path for each SYN that the TUN reader holds, and hands the connection that the
    /// reader then turns to the listener to its task. All others have no business here.
    async fn turned(
        self: Arc<Self>,
        listener: TcpListener,
        mut turns: Turns,
        tunnel: Option<Tunnel>,
    ) {
        let port = match listener.local_addr() {
            Ok(addr) => addr.port(),
            Err(error) => {
                return startup_failed(&self.config, "split TCP", "the TUN interface", error);
            }
        };
        let _ = turns.commands.send(Command::Listen(port));
        let (send, mut requests) = mpsc::channel(MAX_FLOWS as usize);
        if let Some(owner) = tunnel.as_ref().filter(|_| self.config.is_entry()) {
            owner.update(Update::Listen(port, send)).await;
        }
        let mut waiting = HashMap::<SocketAddr, oneshot::Sender<TcpStream>>::new();
        loop {
            tokio::select! {
                Some(open) = requests.recv() => {
                    let id = open.id;
                    let (accepted, socket) = oneshot::channel();
                    waiting.retain(|_, accepted| !accepted.is_closed());
                    waiting.insert((id.src_ip(), open.port).into(), accepted);
                    let owner = tunnel.as_ref().unwrap().clone();
                    let client = Side(Some(Socket::Website(Box::new(open), owner, socket)), None);
                    tokio::spawn(self.clone().route(id, None, client));
                }
                Some(turned) = turns.asks.recv() => {
                    let (source, peer, target) = turned.key;
                    let own = self.config.local_address;
                    let id = Packet::flow_id_from_parts(own, source, peer, target);
                    let (accepted, socket) = oneshot::channel();
                    waiting.retain(|_, accepted| !accepted.is_closed());
                    waiting.insert((peer, source).into(), accepted);
                    let client = Side(Some(Socket::Held(socket)), Some(turned));
                    tokio::spawn(self.clone().route(id, None, client));
                }
                connection = listener.accept() => match connection {
                    Ok((tcp, peer)) => {
                        // Without a task the connection ends at once, with a reset.
                        let _ = SockRef::from(&tcp).set_linger(Some(Duration::ZERO));
                        if let Some(accepted) = waiting.remove(&peer) {
                            let _ = accepted.send(tcp);
                        }
                    }
                    Err(error) => {
                        error!(%error, "Failed to accept a split TCP connection");
                        tokio::time::sleep(ACCEPT_ERROR_PAUSE).await;
                    }
                }
            }
        }
    }

    async fn hop(self: Arc<Self>, mut incoming: Side) {
        let Some(Socket::Quic(stream)) = &mut incoming.0 else {
            return;
        };
        let Ok(Ok((header, STREAM, id))) =
            timeout(HANDSHAKE, tcp_max::read_opening(&mut stream.read)).await
        else {
            return;
        };
        self.route(id, Some(header), incoming).await;
    }

    fn virtual_ip(&self, ip: Ipv4Addr) -> bool {
        let base = self.config.virtual_base_addr.to_bits();
        ip.to_bits() > base && (ip.to_bits() ^ base) & self.config.local_netmask.to_bits() == 0
    }

    async fn route(self: Arc<Self>, id: FlowId, header: Option<Header>, incoming: Side) {
        let deadline = match &incoming.0 {
            Some(Socket::Website(open, ..)) => open.start + TURN_TIMEOUT,
            Some(Socket::Held(_)) => Instant::now() + TURN_TIMEOUT,
            _ => Instant::now() + OPEN_TIMEOUT,
        };
        let origin = match &incoming.0 {
            Some(Socket::Website(open, ..)) => Envelope::Exit(open.exit),
            _ => header.map_or(Envelope::Local, Envelope::Link),
        };
        let website = matches!(origin, Envelope::Exit(_))
            || header.is_some_and(|h| {
                self.config.entry == Some(h.source as NodeId)
                    && h.source != h.destination
                    && self.config.client(id.src_ip()).is_some()
                    && self.config.is_outside(id.dst_ip())
            });
        if id.dst_port() == 0
            || !website && (!self.virtual_ip(id.dst_ip()) || !self.virtual_ip(id.src_ip()))
        {
            self.run(id, incoming, Err(DENIED), None, deadline).await;
            return;
        }
        match timeout_at(deadline, self.processors.route_flow(id, origin)).await {
            Ok((route, previous)) => self.dispatch(id, incoming, route, previous, deadline).await,
            Err(_) => self.run(id, incoming, Err(FAILED), None, deadline).await,
        }
    }

    async fn dispatch(
        self: Arc<Self>,
        id: FlowId,
        mut incoming: Side,
        mut route: FlowRoute,
        previous: Option<NodeId>,
        deadline: Instant,
    ) {
        let next = match &mut route {
            FlowRoute::None => Err(UNREACHABLE),
            FlowRoute::Denied => Err(DENIED),
            FlowRoute::Here => Ok(None),
            FlowRoute::Next(peer, header, link) => {
                match timeout_at(deadline, link.wait_for(Option::is_some)).await {
                    Ok(Ok(value)) => Ok(value.clone().map(|link| (*peer, *header, link))),
                    Ok(Err(_)) => Err(UNREACHABLE),
                    Err(_) => Err(FAILED),
                }
            }
        };
        // Relays stay on the incoming socket. Move only the TCP client.
        let home = match &next {
            Ok(Some((_, _, link))) if !incoming.is_quic() => Some(link.home.clone()),
            _ => None,
        };
        let cancel = match &mut incoming.0 {
            Some(Socket::Website(open, ..)) => open.cancel.take(),
            _ => None,
        };
        let flow = async move {
            let run = self.run(id, incoming, next, previous, deadline);
            if let Some(cancel) = cancel {
                tokio::select! {
                    _ = cancel => {}
                    () = run => {}
                }
            } else {
                run.await;
            }
            // The dial stays subscribed until the last stream has finished.
            drop(route);
        };
        if let Some(home) = home {
            home.spawn(flow);
        } else {
            flow.await;
        }
    }

    async fn run(
        self: Arc<Self>,
        id: FlowId,
        mut a: Side,
        mut next: Result<Option<(NodeId, Header, FlowLink)>, u8>,
        previous: Option<NodeId>,
        deadline: Instant,
    ) {
        let mut report = Report::new(&self, id);
        if let Ok(Some((node, _, _))) = &next {
            report.up.peer = Some(*node);
            if a.rebind_client().is_err() {
                return;
            }
        }
        let outgoing = async {
            match &mut next {
                Ok(Some((_, header, link))) => {
                    link.open(*header, id, deadline, !self.virtual_ip(id.dst_ip()))
                        .await
                }
                Ok(None) if id.dst_ip() == self.config.local_address || self.config.to_exit(id) => {
                    self.connect_server(id).await
                }
                Ok(None) => Err(DENIED),
                Err(code) => Err(*code),
            }
        };
        let outgoing = tokio::select! {
            biased;
            outgoing = outgoing => outgoing,
            () = a.gone() => return,
        };
        let mut b = match outgoing {
            Ok(side) => side,
            Err(code) => {
                report.code = code;
                if a.answer(code).await.is_ok() {
                    report.reason = "connect failed";
                    a.finish();
                }
                return;
            }
        };
        let exit = match &a.0 {
            Some(Socket::Website(open, ..)) => Some(open.exit),
            _ => None,
        };
        if a.answer(0).await.is_err() {
            return;
        }
        report.down.peer = previous;
        if let Some(exit) = exit {
            self.stats.report_exit_flow(id, exit);
            report.up.started = true;
        } else {
            report.start(!a.is_quic(), !b.is_quic());
        }
        let (ar, aw) = a.split();
        let (br, bw) = b.split();
        match tokio::try_join!(copy(ar, bw, &mut report.up), copy(br, aw, &mut report.down)) {
            Ok(_) => {
                a.finish();
                b.finish();
                report.reason = "both directions finished";
            }
            Err(error) => {
                report.error = Some(error.kind());
                drop(report);
                tokio::join!(a.abort(), b.abort());
            }
        }
    }

    async fn connect_server(&self, id: FlowId) -> Result<Side, u8> {
        // Declared first, so that the reader hears of the end after the socket has closed.
        let mut turned = None;
        let client = (id.src_ip(), id.src_port());
        let own = self.config.local_address;
        let website = id.dst_ip() != own;
        if website {
            // A route to a secondary local address can name the primary one as its source.
            // Test the address itself before a TCP dial could reach a published port.
            match std::net::UdpSocket::bind((id.dst_ip(), 0)) {
                Err(error) if error.kind() == io::ErrorKind::AddrNotAvailable => {}
                _ => return Err(DENIED),
            }
        }
        let connect = async {
            let reader = self.reader.as_ref().filter(|_| !website && client.0 != own);
            let Some(reader) = reader else {
                return TcpStream::connect((id.dst_ip(), id.dst_port())).await;
            };
            // This socket dials the client, and the reader turns its packets to the server. So the
            // server sees the client's address.
            let socket = TcpSocket::new_v4()?;
            SockRef::from(&socket).set_linger(Some(Duration::ZERO))?;
            socket.bind((own, 0).into())?;
            let key = (socket.local_addr()?.port(), client.0, client.1);
            let (reply, registered) = oneshot::channel();
            let _ = reader.send(Command::Dial(key, id.dst_port(), reply));
            // Before the answer, the reader would take this for a program's new connection.
            turned = Some(registered.await.map_err(|_| io::ErrorKind::AddrInUse)?);
            socket.connect(client.into()).await
        };
        let mut server = match timeout(HANDSHAKE, connect).await {
            Ok(Ok(tcp)) => Side::tcp(tcp).map_err(|_| FAILED)?,
            Ok(Err(error)) if error.kind() == io::ErrorKind::ConnectionRefused => {
                return Err(REFUSED);
            }
            _ => return Err(FAILED),
        };
        server.1 = turned;
        Ok(server)
    }
}

impl FlowLink {
    pub(crate) fn runtime(&self) -> tokio::runtime::Handle {
        self.home.runtime.clone()
    }

    #[cfg(test)]
    pub(crate) fn sends_with_bbr(&self) -> bool {
        quic::sends_with_bbr(&self.connection)
    }

    pub(crate) async fn stream(&mut self) -> io::Result<BidirectionalStream> {
        // A cancelled s2n opener keeps its place in the wake queue. Re-poll
        // this same handle if a timed-out flow took the only wakeup.
        loop {
            let open = self.connection.open_bidirectional_stream();
            if let Ok(result) = timeout(Duration::from_millis(250), open).await {
                return result.map_err(io::Error::other);
            }
        }
    }

    async fn open(
        &mut self,
        header: Header,
        id: FlowId,
        deadline: Instant,
        website: bool,
    ) -> Result<Side, u8> {
        let request = async {
            // The entry can still release the SYN. Never queue it for stream credit, even at a relay.
            let stream = if website {
                let (reply, stream) = oneshot::channel();
                self.websites.try_send(reply).map_err(|error| match error {
                    mpsc::error::TrySendError::Full(_) => BUSY,
                    mpsc::error::TrySendError::Closed(_) => UNREACHABLE,
                })?;
                stream.await.map_err(|_| UNREACHABLE)??
            } else {
                self.stream().await.map_err(|_| UNREACHABLE)?
            };
            let mut side = Side::quic(stream);
            let Some(Socket::Quic(stream)) = &mut side.0 else {
                unreachable!()
            };
            tcp_max::write_opening(&mut stream.write, header, STREAM, id)
                .await
                .map_err(|_| UNREACHABLE)?;
            let code = stream.read.read_u8().await.map_err(|_| UNREACHABLE)?;
            match code {
                0 => Ok(side),
                FAILED | DENIED | BUSY | UNREACHABLE | REFUSED if code != BUSY || website => {
                    // The peer may stop reading as soon as it rejects the opening.
                    // A failed FIN cannot change an answer we already received.
                    let _ = stream.write.close().await;
                    side.finish();
                    Err(code)
                }
                _ => Err(FAILED),
            }
        };
        timeout_at(deadline, request).await.unwrap_or(Err(FAILED))
    }
}

enum Socket {
    Tcp(TcpStream),
    Website(Box<Website>, Tunnel, oneshot::Receiver<TcpStream>),
    /// A program's SYN that the TUN reader holds. The connection comes after the turn.
    Held(oneshot::Receiver<TcpStream>),
    Quic(Box<Stream>),
}

struct Stream {
    read: ReceiveStream,
    write: SendStream,
}

/// A dropped s2n stream would normally send FIN. Disarm only after a clean end.
/// The reader hears of the end of a turned connection after its socket has closed.
struct Side(Option<Socket>, Option<Turned>);

impl Side {
    fn tcp(tcp: TcpStream) -> io::Result<Self> {
        // Process exit can skip Drop. Arm the reset until the transfer ends cleanly.
        let socket = SockRef::from(&tcp);
        socket.set_linger(Some(Duration::ZERO))?;
        tcp.set_nodelay(true)?;
        tcp_max::keep_alive(&tcp);
        socket.set_send_buffer_size(FLOW_WINDOW as usize)?;
        socket.set_recv_buffer_size(FLOW_WINDOW as usize)?;
        Ok(Self(Some(Socket::Tcp(tcp)), None))
    }

    fn quic(stream: BidirectionalStream) -> Self {
        let (read, write) = stream.split();
        Self(Some(Socket::Quic(Box::new(Stream { read, write }))), None)
    }

    fn is_quic(&self) -> bool {
        matches!(self.0, Some(Socket::Quic(_)))
    }

    fn rebind_client(&mut self) -> io::Result<()> {
        self.0 = match self.0.take() {
            Some(Socket::Tcp(tcp)) => Some(Socket::Tcp(TcpStream::from_std(tcp.into_std()?)?)),
            other => other,
        };
        Ok(())
    }

    /// Waits until the previous node gives up its stream. It sends nothing before it has an answer.
    async fn gone(&mut self) {
        match &mut self.0 {
            Some(Socket::Quic(stream)) => drop(stream.read.receive().await),
            _ => pending().await,
        }
    }

    fn finish(mut self) {
        if let Some(Socket::Tcp(tcp)) = self.0.take() {
            let _ = SockRef::from(&tcp).set_linger(None);
        }
    }

    /// TCP resets at once. A QUIC stream first delivers what it has queued.
    /// Resetting a blocked stream would make s2n 0.94 report a final size above
    /// the peer's window, and the peer would close the whole connection.
    async fn abort(mut self) {
        if let Some(Socket::Quic(stream)) = &mut self.0 {
            let _ = stream.read.stop_sending(1u8.into());
            // A writer that has ended must see its end through `close`, or its slot is lost.
            let ready = poll_fn(|cx| stream.write.poll_send_ready(cx));
            let _ = match ready.now_or_never() {
                Some(Err(_)) => stream.write.close().await,
                _ => stream.write.flush().await,
            };
        }
    }

    async fn accept(socket: &mut oneshot::Receiver<TcpStream>) -> io::Result<Option<Socket>> {
        let tcp = timeout(TURN_TIMEOUT, socket).await?;
        let tcp = tcp.map_err(|_| io::ErrorKind::ConnectionAborted)?;
        // From here on, the task's own runtime drives the socket.
        Ok(Side::tcp(TcpStream::from_std(tcp.into_std()?)?)?.0.take())
    }

    async fn answer(&mut self, code: u8) -> io::Result<()> {
        match self.0.as_mut().unwrap() {
            Socket::Tcp(tcp) => socks5::reply(tcp, code).await?,
            Socket::Website(open, owner, socket) => {
                owner
                    .update(Update::Answer(open.id, open.order, code))
                    .await;
                if code == 0 {
                    self.0 = Self::accept(socket).await?;
                }
            }
            Socket::Held(socket) => {
                let turned = self.1.as_mut().unwrap();
                // The server's own refusal arrives through the tunnel.
                turned.failed = code != REFUSED;
                if code == 0 {
                    turned.turn();
                    self.0 = Self::accept(socket).await?;
                    turned.failed = false;
                }
            }
            Socket::Quic(stream) => {
                stream.write.write_u8(code).await?;
                if code != 0 {
                    stream.write.close().await?;
                    // Dropping the reader before FIN would send STOP_SENDING(0).
                    if timeout(HANDSHAKE, stream.read.receive()).await??.is_some() {
                        return Err(io::ErrorKind::InvalidData.into());
                    }
                }
            }
        }
        Ok(())
    }

    fn split(&mut self) -> (Reader<'_>, Writer<'_>) {
        match self.0.as_mut().unwrap() {
            Socket::Tcp(tcp) => {
                let (read, write) = tcp.split();
                (Reader::Tcp(read), Writer::Tcp(write))
            }
            Socket::Held(_) | Socket::Website(..) => unreachable!("The answer comes first"),
            Socket::Quic(stream) => (
                Reader::Quic(&mut stream.read),
                Writer::Quic(&mut stream.write),
            ),
        }
    }
}

impl Drop for Side {
    fn drop(&mut self) {
        if let Some(Socket::Quic(stream)) = &mut self.0 {
            // s2n 0.94 frees a slot once we have seen both halves end. Ending a half
            // that the peer has already ended doesn't count, so ask each once more.
            let _ = stream.write.reset(1u8.into());
            let _ = stream.write.finish();
            let _ = stream.read.stop_sending(1u8.into());
            let _ = stream.read.receive().now_or_never();
        }
    }
}

enum Reader<'a> {
    Tcp(tokio::net::tcp::ReadHalf<'a>),
    Quic(&'a mut ReceiveStream),
}

enum Writer<'a> {
    Tcp(tokio::net::tcp::WriteHalf<'a>),
    Quic(&'a mut SendStream),
}

/// After a write past an exactly full window, s2n 0.94 can sleep through writes to every
/// stream. A ping wakes it, and costs no packet when it leaves with the data.
async fn send(writer: &mut SendStream, chunk: bytes::Bytes) -> io::Result<()> {
    writer.send(chunk).await?;
    Ok(writer.connection().ping()?)
}

async fn copy(
    mut from: Reader<'_>,
    mut to: Writer<'_>,
    count: &mut Direction<'_>,
) -> io::Result<()> {
    let mut buffer = BytesMut::new();
    loop {
        let chunk = match &mut from {
            Reader::Tcp(reader) => {
                if buffer.capacity() < 4096 {
                    buffer.reserve(COPY_SIZE);
                }
                if reader.read_buf(&mut (&mut buffer).limit(COPY_SIZE)).await? == 0 {
                    break;
                }
                buffer.split().freeze()
            }
            Reader::Quic(reader) => match reader.receive().await? {
                Some(chunk) => chunk,
                None => break,
            },
        };
        let size = chunk.len();
        match &mut to {
            Writer::Quic(writer) => send(writer, chunk).await?,
            Writer::Tcp(writer) => writer.write_all(&chunk).await?,
        }
        count.wrote(size);
        tokio::task::consume_budget().await;
    }
    match to {
        Writer::Tcp(mut writer) => {
            // macOS rejects a linger change after shutdown and can discard the tail.
            #[cfg(target_os = "macos")]
            SockRef::from(writer.as_ref()).set_linger(None)?;
            writer.shutdown().await?;
        }
        // A FIN alone can lose the tail when this is the connection's last handle.
        Writer::Quic(writer) => writer.close().await?,
    }
    Ok(())
}

struct Direction<'a> {
    node: &'a Flows,
    id: FlowId,
    peer: Option<NodeId>,
    started: bool,
    bytes: usize,
    reported: usize,
    last_report: Instant,
}

impl<'a> Direction<'a> {
    fn new(node: &'a Flows, id: FlowId) -> Self {
        Self {
            node,
            id,
            peer: None,
            started: false,
            bytes: 0,
            reported: 0,
            last_report: Instant::now(),
        }
    }

    fn wrote(&mut self, n: usize) {
        self.bytes += n;
        if self.peer.is_some() && self.last_report.elapsed() >= Duration::from_secs(1) {
            self.flush();
        }
    }

    fn flush(&mut self) {
        if let Some(remote_node_id) = self.peer
            && self.reported != self.bytes
        {
            self.node.metrics.send(vec![FlowMetric {
                flow_id: self.id,
                local_node_id: self.node.config.node_id,
                remote_node_id,
                bytes: self.bytes - self.reported,
            }]);
            self.last_report = Instant::now();
            self.reported = self.bytes;
        }
    }
}

struct Report<'a> {
    up: Direction<'a>,
    down: Direction<'a>,
    reason: &'static str,
    code: u8,
    error: Option<io::ErrorKind>,
}

impl<'a> Report<'a> {
    fn new(node: &'a Flows, id: FlowId) -> Self {
        Self {
            up: Direction::new(node, id),
            down: Direction::new(node, id.reverse()),
            reason: "aborted",
            code: 0,
            error: None,
        }
    }

    fn start(&mut self, first: bool, last: bool) {
        for (direction, active) in [(&mut self.up, first), (&mut self.down, last)] {
            if active {
                direction.node.stats.report_app_flow(direction.id);
                direction.started = true;
            }
        }
    }
}

impl Drop for Report<'_> {
    fn drop(&mut self) {
        for direction in [&mut self.up, &mut self.down] {
            direction.flush();
            if direction.started {
                direction
                    .node
                    .stats
                    .report_flow_finished(direction.id, None);
            }
        }
        debug!(flow_id=%self.up.id, sent=self.up.bytes, received=self.down.bytes,
            reason=self.reason, code=self.code, error=?self.error, "Split TCP flow ended");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use s2n_quic::Connection;
    use s2n_quic::provider::limits::{self as provider, Provider};
    use tokio::runtime::Handle;

    use crate::node::config::{test_identity, test_signer};
    use crate::node::controller::interface::ControllerInterfaceHandle;
    use nextmini_messages::{
        DataplaneToController, Protocol, RouteForwardingMode, RoutingTableEntry,
    };
    use tokio::sync::mpsc;
    use tokio::task::JoinHandle;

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
        assert_eq!(FLOW_WINDOW, 512 * 1024);
        assert_eq!(MAX_FLOWS, 128);
        for (local, remote) in [(0, MAX_FLOWS), (MAX_FLOWS, 0)] {
            let flow = limits(FLOW_WINDOW, local, remote).unwrap();
            let advertised = flow.advertised_flow_control_limits();
            assert_eq!(advertised.max_data.as_u64(), 81 * 1024 * 1024);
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
            assert_eq!(flow.max_keep_alive_period(), Duration::from_secs(3));
            assert_eq!(flow.max_handshake_duration(), Duration::from_secs(5));
            assert_eq!(
                flow.stream_batch_size(),
                Limits::default().stream_batch_size()
            );
        }
    }

    #[tokio::test]
    async fn a_flow_dial_checks_the_next_hop_number() -> StartResult<()> {
        let signer = test_signer();
        let mut server = quic::test_server(&test_identity(&signer, 7), None, limits(4096, 0, 2)?);
        let addr = server.local_addr()?.to_string();
        let id = Some(Arc::new(test_identity(&signer, 1)));
        let before = quic::open_files();
        let mut wrong = dial(addr.clone(), 8, Default::default(), id.clone());
        assert!(timeout(WAIT, wrong.changed()).await?.is_err());
        quic::closes_files_down_to(before).await;
        let mut right = dial(addr, 7, Default::default(), id);
        timeout(WAIT, right.changed()).await??;
        assert_eq!(
            timeout(WAIT, quic::accept(&mut server)).await?.unwrap().1,
            1
        );
        Ok(())
    }

    async fn pair(window: u32, count: u64) -> (watch::Receiver<Option<FlowLink>>, Connection) {
        pair_with_limits(window, count, limits(window, 0, count).unwrap()).await
    }

    async fn pair_with_limits(
        window: u32,
        count: u64,
        server_limits: Limits,
    ) -> (watch::Receiver<Option<FlowLink>>, Connection) {
        let signer = test_signer();
        let mut server = quic::test_server(&test_identity(&signer, 1), None, server_limits);
        let mut link = dial_with(
            server.local_addr().unwrap().to_string(),
            window,
            count,
            1,
            Default::default(),
            Some(test_identity(&signer, 2).into()),
        );
        let (peer, id) = timeout(WAIT, quic::accept(&mut server))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(id, 2);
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
        let forgotten = Instant::now();
        drop(other);
        let end = timeout(
            Duration::from_secs(3) + WAIT,
            peer.accept_bidirectional_stream(),
        )
        .await
        .expect("dial stayed open");
        assert!(forgotten.elapsed() >= Duration::from_secs(3));
        assert!(!matches!(end, Ok(Some(_))));
    }

    #[tokio::test]
    async fn a_closed_connection_releases_the_dial_sender() {
        let (mut link, peer) = pair(4096, 2).await;
        let mut stale = link.borrow().clone().unwrap();
        peer.close(1u8.into());
        assert!(timeout(WAIT, link.changed()).await.unwrap().is_err());
        // The socket stays alive briefly to send CONNECTION_CLOSE. It has no streams to offer.
        let deadline = Instant::now() + TURN_TIMEOUT;
        assert!(matches!(
            stale.open(PATH, id(443), deadline, true).now_or_never(),
            Some(Err(UNREACHABLE))
        ));
    }

    #[tokio::test]
    async fn a_dial_releases_its_socket_thread_when_the_peer_disappears() {
        let server = Home::flow().unwrap();
        let short_idle = limits(4096, 0, 2)
            .unwrap()
            .with_max_idle_timeout(Duration::from_secs(1))
            .unwrap();
        let (mut link, _peer) = server
            .runtime
            .spawn(pair_with_limits(4096, 2, short_idle))
            .await
            .unwrap();
        let dial = link.borrow().as_ref().unwrap().home.runtime.clone();
        let stopped = dial.spawn(std::future::pending::<()>());

        // Stop the peer's socket without sending a QUIC close.
        drop(server);
        assert!(timeout(WAIT * 2, link.changed()).await.unwrap().is_err());
        drop(link);
        let end = timeout(WAIT, stopped)
            .await
            .expect("dial runtime stayed alive");
        assert!(end.unwrap_err().is_cancelled());
    }

    const PATH: Header = Header {
        kind: crate::node::header::CONTROL,
        path: 21,
        source: 2,
        destination: 1,
        ..crate::node::header::TEST_HEADER
    };

    async fn expect_opening(stream: &mut BidirectionalStream, flow: FlowId) {
        let opening = tcp_max::read_opening(stream).await.unwrap();
        assert_eq!(opening, (PATH, STREAM, flow));
    }

    fn id(port: u16) -> FlowId {
        Packet::flow_id_from_parts([127, 0, 0, 2].into(), 1234, Ipv4Addr::LOCALHOST, port)
    }

    async fn node(local: usize) -> (Arc<Flows>, mpsc::UnboundedReceiver<DataplaneToController>) {
        node_with(local, LocalConfig::default()).await
    }

    async fn node_with(
        local: usize,
        settings: LocalConfig,
    ) -> (Arc<Flows>, mpsc::UnboundedReceiver<DataplaneToController>) {
        let config = LocalConfig {
            node_id: local,
            local_address: [127, 0, 0, local as u8].into(),
            virtual_base_addr: [127, 0, 0, 0].into(),
            protocol: Protocol::Quic,
            num_packet_processors: 1,
            ..settings
        };
        let processors = ProcessorHandle::new(config.clone());
        let (controller, reports) = ControllerInterfaceHandle::test_handle();
        let stats = FlowStatsReporterHandle::new(controller.clone(), config.clone());
        let metrics = ControllerReporterHandle::new(controller, 1);
        processors
            .set_flowstats_reporter(stats.clone(), metrics.clone())
            .await;
        let route = |src, dst| RoutingTableEntry {
            route_id: src * 10 + dst,
            src_node_id: src,
            dst_node_id: dst,
            next_hops: vec![dst],
            forward_mode: RouteForwardingMode::Unicast,
        };
        processors
            .update_routing_table(vec![route(2, 1), route(1, 2), route(3, 1)])
            .await;
        (
            Arc::new(Flows {
                config,
                processors,
                stats,
                metrics,
                reader: None,
            }),
            reports,
        )
    }

    async fn tcp() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        (client, listener.accept().await.unwrap().0)
    }

    #[tokio::test]
    async fn only_a_clean_finish_disarms_the_tcp_reset() {
        let (mut app, socket) = tcp().await;
        let probe = SockRef::from(&socket).try_clone().unwrap();
        let side = Side::tcp(socket).unwrap();
        assert_eq!(probe.linger().unwrap(), Some(Duration::ZERO));
        side.finish();
        assert_eq!(probe.linger().unwrap(), None);
        drop(probe);
        assert_eq!(app.read(&mut [0]).await.unwrap(), 0);
    }

    async fn stream(link: &watch::Receiver<Option<FlowLink>>) -> BidirectionalStream {
        let mut link = link.borrow().clone().unwrap();
        timeout(WAIT, link.connection.open_bidirectional_stream())
            .await
            .unwrap()
            .unwrap()
    }

    async fn reset(stream: &mut BidirectionalStream) {
        let error = timeout(WAIT, stream.receive()).await.unwrap().unwrap_err();
        assert!(
            matches!(error, s2n_quic::stream::Error::StreamReset {error, ..} if error == 1u8.into()),
            "{error:?}"
        );
    }

    async fn assert_tcp_reset(stream: &mut TcpStream) {
        let error = timeout(WAIT, stream.read(&mut [0]))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
    }

    async fn reply(client: &mut TcpStream, code: u8) {
        let mut bytes = [0; 10];
        timeout(WAIT, client.read_exact(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bytes, [5, code, 0, 1, 0, 0, 0, 0, 0, 0]);
    }

    #[tokio::test]
    async fn socks_waits_for_the_real_answer_and_preserves_every_code_and_the_opening() {
        let (entry, _reports) = node(2).await;
        let (link, mut peer) = pair(4096, 4).await;
        for code in [0, 1, 2, 4, 5] {
            let (mut client, proxy) = tcp().await;
            let start = Side::tcp(proxy).unwrap();
            let route = FlowRoute::Next(1, PATH, link.clone());
            entry
                .clone()
                .dispatch(id(443), start, route, None, Instant::now() + OPEN_TIMEOUT)
                .await;
            let mut request = timeout(WAIT, peer.accept_bidirectional_stream())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let mut header = [0; 42];
            request.read_exact(&mut header).await.unwrap();
            assert_eq!(
                header,
                [
                    6, 5, 64, 0x88, 0xb6, 0, 0, 21, 0, 255, 78, 129, 4, 64, 0, 0, 2, 0, 0, 0, 1, 0,
                    0, 0, 0, 0, 0, 0, 42, 2, 127, 0, 0, 2, 127, 0, 0, 1, 4, 210, 1, 187
                ]
            );
            assert!(client.read_u8().now_or_never().is_none(), "early success");
            request.write_u8(code).await.unwrap();
            if code != 0 {
                request.close().await.unwrap();
            }
            reply(&mut client, code).await;
            client.shutdown().await.unwrap();
            if code == 0 {
                request.close().await.unwrap();
            }
            assert!(request.receive().await.unwrap().is_none());
            assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
        }
    }

    #[tokio::test]
    async fn a_failed_dial_reaches_the_socks_client_as_host_unreachable() {
        let (entry, _reports) = node(2).await;
        entry
            .processors
            .add_node_address(1, "bad address".into(), "bad link".into())
            .await;
        let (mut client, proxy) = tcp().await;
        entry.route(id(443), None, Side::tcp(proxy).unwrap()).await;
        reply(&mut client, 4).await;
    }

    #[tokio::test]
    async fn proxy_rejects_non_virtual_destinations_and_replaces_loopback_at_entry() {
        let (entry, _reports) = node(2).await;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let serving = tokio::spawn(entry.proxy(listener));
        for (ip, code) in [
            ([192, 168, 0, 1], 2),
            ([172, 16, 8, 4], 2),
            ([127, 0, 0, 0], 2),
            ([127, 0, 0, 1], 4),
        ] {
            let mut client = TcpStream::connect(addr).await.unwrap();
            client.write_all(&[5, 1, 0, 5, 1, 0, 1]).await.unwrap();
            client.write_all(&ip).await.unwrap();
            client.write_u16(443).await.unwrap();
            assert_eq!(
                timeout(WAIT, client.read_u16()).await.unwrap().unwrap(),
                0x0500
            );
            reply(&mut client, code).await;
        }
        serving.abort();
        assert!(serving.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn opening_failures_reset_only_their_stream_and_the_last_node_checks_its_own_ip() {
        let (exit, _reports) = node(1).await;
        let (link, mut peer) = pair(4096, 4).await;
        for payload in [&[7][..], &[6, 0, 1][..], &[6][..], &[][..], &[6; 17][..]] {
            let mut sender = stream(&link).await;
            sender.write_all(payload).await.unwrap();
            if payload.len() > 1 {
                sender.finish().unwrap();
            }
            let received = peer.accept_bidirectional_stream().await.unwrap().unwrap();
            let mut hop = std::pin::pin!(exit.clone().hop(Side::quic(received)));
            if payload == [6] || payload.is_empty() {
                tokio::time::pause();
                assert!((&mut hop).now_or_never().is_none());
                tokio::time::advance(Duration::from_secs(4)).await;
                assert!((&mut hop).now_or_never().is_none());
                // Timers round the deadline up to the next millisecond.
                timeout(Duration::from_millis(1002), &mut hop)
                    .await
                    .unwrap();
                tokio::time::resume();
            } else {
                timeout(WAIT, hop).await.unwrap();
            }
            reset(&mut sender).await;
        }
        // This route has a local sink, but the requested address belongs to a different node.
        let mut sender = stream(&link).await;
        tcp_max::write_opening(&mut sender, PATH, STREAM, id(443).reverse())
            .await
            .unwrap();
        let mut incoming = peer.accept_bidirectional_stream().await.unwrap().unwrap();
        expect_opening(&mut incoming, id(443).reverse()).await;
        let task = tokio::spawn(exit.dispatch(
            id(443).reverse(),
            Side::quic(incoming),
            FlowRoute::Here,
            None,
            Instant::now() + OPEN_TIMEOUT,
        ));
        assert_eq!(timeout(WAIT, sender.read_u8()).await.unwrap().unwrap(), 2);
        assert!(sender.receive().await.unwrap().is_none());
        sender.close().await.unwrap();
        task.await.unwrap();
    }

    #[tokio::test]
    async fn giving_up_an_opening_gives_up_the_rest_of_the_way() {
        let (relay, _reports) = node(2).await;
        let (before, mut incoming) = pair(4096, 2).await;
        let (after, mut next) = pair(4096, 2).await;
        let mut sender = stream(&before).await;
        tcp_max::write_opening(&mut sender, PATH, STREAM, id(80))
            .await
            .unwrap();
        let mut received = incoming
            .accept_bidirectional_stream()
            .await
            .unwrap()
            .unwrap();
        expect_opening(&mut received, id(80)).await;
        let task = tokio::spawn(relay.dispatch(
            id(80),
            Side::quic(received),
            FlowRoute::Next(1, PATH, after.clone()),
            None,
            Instant::now() + OPEN_TIMEOUT,
        ));
        let mut onward = next.accept_bidirectional_stream().await.unwrap().unwrap();
        expect_opening(&mut onward, id(80)).await;
        assert!(!task.is_finished());
        // The next node hasn't answered yet.
        drop(Side::quic(sender));
        timeout(WAIT, task)
            .await
            .expect("the relay still waits")
            .unwrap();
        reset(&mut onward).await;
    }

    #[tokio::test]
    async fn the_peer_can_stop_reading_after_rejecting_the_opening() {
        let (link, mut peer) = pair(4096, 2).await;
        let mut dialer = link.borrow().clone().unwrap();
        let reject = async {
            let mut stream = peer.accept_bidirectional_stream().await.unwrap().unwrap();
            expect_opening(&mut stream, id(80)).await;
            stream.stop_sending(0u8.into()).unwrap();
            stream.write_u8(REFUSED).await.unwrap();
            stream.close().await.unwrap();
        };
        let (answer, ()) = timeout(WAIT, async {
            tokio::join!(
                dialer.open(PATH, id(80), Instant::now() + OPEN_TIMEOUT, false),
                reject
            )
        })
        .await
        .unwrap();
        assert_eq!(answer.err(), Some(REFUSED));
    }

    struct Connected {
        client: TcpStream,
        server: TcpStream,
        task: JoinHandle<()>,
        peer: Connection,
        link: watch::Receiver<Option<FlowLink>>,
        up: mpsc::UnboundedReceiver<DataplaneToController>,
        down: mpsc::UnboundedReceiver<DataplaneToController>,
        flow_id: FlowId,
    }

    async fn connected_flow() -> Connected {
        let (entry, up) = node(2).await;
        let (exit, down) = node(1).await;
        let (link, mut conn) = pair(FLOW_WINDOW, 4).await;
        let (mut app, proxy) = tcp().await;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let flow_id = id(listener.local_addr().unwrap().port());
        // Select the installed route, then use the connection with the test certificate.
        let _ = entry.processors.route_flow(flow_id, Envelope::Local).await;
        entry
            .dispatch(
                flow_id,
                Side::tcp(proxy).unwrap(),
                FlowRoute::Next(1, PATH, link.clone()),
                None,
                Instant::now() + OPEN_TIMEOUT,
            )
            .await;
        let stream = conn.accept_bidirectional_stream().await.unwrap().unwrap();
        let task = tokio::spawn(exit.hop(Side::quic(stream)));
        let (server, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
        reply(&mut app, 0).await;
        Connected {
            client: app,
            server,
            task,
            peer: conn,
            link,
            up,
            down,
            flow_id,
        }
    }

    #[tokio::test]
    async fn both_half_closes_preserve_the_final_64_kib_after_the_connector_forgets_the_link() {
        for reverse in [false, true] {
            let Connected {
                client: a,
                server: b,
                task,
                link,
                ..
            } = connected_flow().await;
            drop(link);
            let (mut first, mut second) = if reverse { (b, a) } else { (a, b) };
            timeout(WAIT, async {
                first.write_all(b"first").await.unwrap();
                first.shutdown().await.unwrap();
                let mut data = Vec::new();
                second.read_to_end(&mut data).await.unwrap();
                assert_eq!(data, b"first");
                let tail = vec![42; 65536];
                second.write_all(&tail).await.unwrap();
                second.shutdown().await.unwrap();
                data.clear();
                first.read_to_end(&mut data).await.unwrap();
                assert_eq!(data, tail);
                task.await.unwrap();
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn a_slow_reader_gets_the_entire_upload_after_the_last_dial_is_forgotten() {
        for step in 1..=60 {
            let Connected {
                mut client,
                mut server,
                task,
                peer: _peer,
                link,
                ..
            } = connected_flow().await;
            SockRef::from(&server).set_recv_buffer_size(65536).unwrap();
            drop(link);
            let payload = vec![7; (12 + step) * 32768];
            let upload = async {
                client.write_all(&payload).await.unwrap();
                client.shutdown().await.unwrap();
                let mut reply = Vec::new();
                client.read_to_end(&mut reply).await.unwrap();
                assert_eq!(reply, b"ok");
            };
            let mut data = Vec::with_capacity(payload.len());
            let receive = async {
                server.readable().await.unwrap();
                // Simulate a slow application that replies before reading its upload.
                tokio::time::sleep(Duration::from_millis(50)).await;
                server.write_all(b"ok").await.unwrap();
                server.shutdown().await.unwrap();
                tokio::time::sleep(Duration::from_millis(50)).await;
                server.read_to_end(&mut data).await.unwrap();
                assert!(
                    data == payload,
                    "received {} of {}",
                    data.len(),
                    payload.len()
                );
            };
            timeout(WAIT, async { tokio::join!(upload, receive) })
                .await
                .unwrap_or_else(|_| panic!("received {} of {}", data.len(), payload.len()));
            timeout(WAIT, task)
                .await
                .expect("missing server FIN ACK")
                .unwrap();
        }
    }

    #[tokio::test]
    async fn tcp_resets_propagate_in_both_directions() {
        for reverse in [false, true] {
            let Connected {
                client: a,
                server: b,
                task,
                link: _link,
                ..
            } = connected_flow().await;
            let (first, mut second) = if reverse { (b, a) } else { (a, b) };
            SockRef::from(&first)
                .set_linger(Some(Duration::ZERO))
                .unwrap();
            drop(first);
            assert_tcp_reset(&mut second).await;
            timeout(WAIT, task).await.unwrap().unwrap();
        }
    }

    #[tokio::test]
    async fn cancelling_a_flow_resets_both_ends_and_reports_the_abort() {
        let Connected {
            mut client,
            mut server,
            task,
            link: _link,
            up,
            down,
            flow_id,
            ..
        } = connected_flow().await;
        client.write_all(b"abc").await.unwrap();
        let mut data = [0; 3];
        timeout(WAIT, server.read_exact(&mut data))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&data, b"abc");
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_tcp_reset(&mut server).await;
        assert_tcp_reset(&mut client).await;
        timeout(WAIT, async {
            tokio::join!(
                reports(up, flow_id, 3, 21),
                reports(down, flow_id.reverse(), 0, 12)
            )
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn breaking_a_blocked_flow_delivers_its_queue_and_spares_its_neighbour() {
        for forgotten in [false, true] {
            let (entry, _reports) = node(2).await;
            let (link, mut peer) = pair(FLOW_WINDOW, 4).await;
            let mut neighbour = stream(&link).await;
            neighbour.write_u8(1).await.unwrap();
            let mut other = peer.accept_bidirectional_stream().await.unwrap().unwrap();
            assert_eq!(other.read_u8().await.unwrap(), 1);

            let (mut app, proxy) = tcp().await;
            entry
                .dispatch(
                    id(80),
                    Side::tcp(proxy).unwrap(),
                    FlowRoute::Next(1, PATH, link.clone()),
                    None,
                    Instant::now() + OPEN_TIMEOUT,
                )
                .await;
            let mut blocked = peer.accept_bidirectional_stream().await.unwrap().unwrap();
            expect_opening(&mut blocked, id(80)).await;
            blocked.write_u8(0).await.unwrap();
            reply(&mut app, 0).await;
            if forgotten {
                drop(link);
            }
            // Fill the peer's window, the send buffer and both TCP buffers.
            let data = vec![7; COPY_SIZE];
            while let Ok(n) = timeout(Duration::from_millis(200), app.write(&data)).await {
                n.unwrap();
            }

            blocked.reset(1u8.into()).unwrap();
            assert_tcp_reset(&mut app).await;
            for n in [2, 3] {
                neighbour.write_u8(n).await.unwrap();
                let received = timeout(WAIT, other.read_u8()).await.unwrap();
                assert_eq!(received.expect("the neighbour broke as well"), n);
                if n == 2 {
                    let mut size = 0;
                    while size < 2 * FLOW_WINDOW as usize - COPY_SIZE {
                        let chunk = timeout(WAIT, blocked.receive()).await.unwrap().unwrap();
                        size += chunk.expect("a broken flow ended normally").len();
                    }
                    while !matches!(blocked.receive().now_or_never(), Some(Err(_))) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn an_unpolled_flow_resets_instead_of_sending_fin() {
        let (exit, _) = node(1).await;
        let (link, mut peer) = pair(4096, 1).await;
        let mut sender = stream(&link).await;
        sender.write_u8(6).await.unwrap();
        let received = peer.accept_bidirectional_stream().await.unwrap().unwrap();
        drop(exit.hop(Side::quic(received)));
        reset(&mut sender).await;
    }

    #[tokio::test]
    async fn broken_streams_return_their_slots() {
        // One signal from the peer at a time, since each can hide the loss of another.
        async fn reuse(case: &str, listener: bool, abort: bool) -> usize {
            let (link, mut peer) = pair(FLOW_WINDOW, 4).await;
            for opened in 0..8 {
                let mut link = link.borrow().clone().unwrap();
                let open = link.connection.open_bidirectional_stream();
                let Ok(ours) = timeout(WAIT, open).await else {
                    return opened;
                };
                let mut ours = ours.unwrap();
                ours.write_u8(1).await.unwrap();
                let mut theirs = peer.accept_bidirectional_stream().await.unwrap().unwrap();
                assert_eq!(theirs.read_u8().await.unwrap(), 1);
                if listener {
                    std::mem::swap(&mut ours, &mut theirs);
                }
                match case {
                    "peer resets" => theirs.reset(1u8.into()).unwrap(),
                    "peer stops" => theirs.stop_sending(1u8.into()).unwrap(),
                    _ => {
                        // The other direction can break while `copy` waits for this close.
                        assert!(ours.close().now_or_never().is_none());
                        assert_eq!(theirs.receive().await.unwrap(), None);
                    }
                }
                // Polling our halves would tell us their end, so only wait for the signal.
                tokio::time::sleep(Duration::from_millis(60)).await;
                let ours = Side::quic(ours);
                if abort {
                    timeout(WAIT, ours.abort()).await.unwrap();
                } else {
                    drop(ours);
                }
                drop(Side::quic(theirs));
            }
            8
        }
        let mut runs = Vec::new();
        for case in ["peer resets", "peer stops", "closed"] {
            for listener in [false, true] {
                for abort in [false, true] {
                    runs.push(async move {
                        let opened = reuse(case, listener, abort).await;
                        (case, listener, abort, opened)
                    });
                }
            }
        }
        let mut lost = futures_util::future::join_all(runs).await;
        lost.retain(|run| run.3 < 8);
        assert!(lost.is_empty(), "(case, listener, abort, opened): {lost:?}");
    }

    #[tokio::test]
    async fn a_full_stream_waits_for_credit_while_the_last_stream_keeps_working() {
        const N: usize = 4096;
        let (link, mut peer) = pair(N as u32, 3).await;
        timeout(WAIT, async {
            let mut stalled = Vec::new();
            for _ in 0..2 {
                let (answer, mut sender) = stream(&link).await.split();
                sender.send(Bytes::from(vec![1; N])).await.unwrap();
                let receiver = peer.accept_bidirectional_stream().await.unwrap().unwrap();
                sender.flush().await.unwrap();
                send(&mut sender, Bytes::from(vec![2; N])).await.unwrap();
                assert!(sender.write_u8(3).now_or_never().is_none());
                stalled.push((sender, receiver, answer));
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
            for (mut sender, mut receiver, _answer) in stalled {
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
    async fn a_flow_that_exactly_fills_its_window_does_not_hold_up_the_next_stream() {
        let (entry, _reports) = node(2).await;
        // s2n only goes to sleep when no ACK is due. Most rounds get there, but not all.
        for _ in 0..8 {
            let (link, mut peer) = pair(4096, 2).await;
            let (mut app, proxy) = tcp().await;
            let proxy = Side::tcp(proxy).unwrap();
            let next = FlowRoute::Next(1, PATH, link.clone());
            let deadline = Instant::now() + OPEN_TIMEOUT;
            tokio::spawn(entry.clone().dispatch(id(1), proxy, next, None, deadline));
            let mut full = peer.accept_bidirectional_stream().await.unwrap().unwrap();
            expect_opening(&mut full, id(1)).await;
            full.write_u8(0).await.unwrap();
            reply(&mut app, 0).await;
            let mut other = stream(&link).await;
            other.write_u8(1).await.unwrap();
            let mut reading = peer.accept_bidirectional_stream().await.unwrap().unwrap();
            app.write_all(&[7; 4096 - 42]).await.unwrap(); // The opening took 42 bytes.
            tokio::time::sleep(Duration::from_millis(60)).await;
            reading.write_u8(1).await.unwrap();
            tokio::time::sleep(Duration::from_millis(60)).await;
            app.write_all(&[7; 4096]).await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
            other.write_u8(2).await.unwrap();
            let both = timeout(Duration::from_secs(1), reading.read_u16()).await;
            assert_eq!(both.expect("held up").unwrap(), 0x0102);
        }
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
    async fn a_full_link_answers_website_openings_immediately_without_harming_the_held_stream() {
        let (link, mut peer) = pair(4096, 1).await;
        let mut first = stream(&link).await;
        first.write_u8(1).await.unwrap();
        let mut active = peer.accept_bidirectional_stream().await.unwrap().unwrap();
        let mut opener = link.borrow().clone().unwrap().connection;
        for _ in 0..8 {
            assert!(matches!(try_website(&mut opener), Err(BUSY)));
        }
        assert_eq!(active.read_u8().await.unwrap(), 1);
        active.write_u8(2).await.unwrap();
        assert_eq!(timeout(WAIT, first.read_u8()).await.unwrap().unwrap(), 2);
    }

    #[tokio::test]
    async fn busy_websites_do_not_leave_a_queue_of_abandoned_openers() {
        let (link, mut peer) = pair(4096, 2).await;
        let mut held = Vec::new();
        for _ in 0..2 {
            let mut tx = stream(&link).await;
            tx.write_u8(1).await.unwrap();
            let mut rx = peer.accept_bidirectional_stream().await.unwrap().unwrap();
            assert_eq!(rx.read_u8().await.unwrap(), 1);
            held.push((tx, rx));
        }
        let website = Packet::flow_id_from_parts(
            [127, 0, 0, 129].into(),
            3333,
            [203, 0, 113, 17].into(),
            443,
        );
        for _ in 0..32 {
            let mut busy = link.borrow().clone().unwrap();
            assert!(matches!(
                busy.open(PATH, website, Instant::now() + TURN_TIMEOUT, true)
                    .await,
                Err(BUSY)
            ));
        }
        // The dialer can have one wait position. The next free slot must wake a real waiter.
        let mut waiter = link.borrow().clone().unwrap();
        let (ready, registered) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut next = std::pin::pin!(waiter.connection.open_bidirectional_stream());
            assert!(futures_util::poll!(&mut next).is_pending());
            ready.send(()).unwrap();
            next.await
        });
        registered.await.unwrap();
        for (mut tx, mut rx) in held {
            tx.finish().unwrap();
            rx.finish().unwrap();
            assert!(rx.receive().await.unwrap().is_none());
            assert!(tx.receive().await.unwrap().is_none());
            tx.close().await.unwrap();
            rx.close().await.unwrap();
        }
        timeout(WAIT, task)
            .await
            .expect("stale openers consumed both wakeups")
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn excess_streams_wait_for_a_slot_or_fail_after_ten_seconds() {
        let (link, mut peer) = pair(4096, 1).await;
        let mut first = stream(&link).await;
        first.write_u8(1).await.unwrap();
        let mut received = peer.accept_bidirectional_stream().await.unwrap().unwrap();
        let mut excess = link.borrow().clone().unwrap();
        tokio::time::pause();
        {
            let mut late =
                std::pin::pin!(excess.open(PATH, id(81), Instant::now() + OPEN_TIMEOUT, false));
            assert!((&mut late).now_or_never().is_none());
            tokio::time::advance(Duration::from_secs(9)).await;
            assert!((&mut late).now_or_never().is_none());
            assert!(matches!(
                timeout(Duration::from_millis(1002), &mut late).await,
                Ok(Err(1))
            ));
        }
        tokio::time::resume();
        let mut another = link.borrow().clone().unwrap();
        let (polled, pending) = tokio::sync::oneshot::channel();
        let waiting = tokio::spawn(async move {
            let mut open =
                std::pin::pin!(another.open(PATH, id(80), Instant::now() + OPEN_TIMEOUT, false));
            assert!(futures_util::poll!(&mut open).is_pending());
            polled.send(()).unwrap();
            open.await
        });
        pending.await.unwrap();
        first.finish().unwrap();
        received.finish().unwrap();
        assert_eq!(received.read_u8().await.unwrap(), 1);
        assert_eq!(received.read(&mut [0]).await.unwrap(), 0);
        assert_eq!(first.read(&mut [0]).await.unwrap(), 0);
        first.close().await.unwrap();
        received.close().await.unwrap();
        drop((first, received));

        let serve = async {
            let mut accepted = peer.accept_bidirectional_stream().await.unwrap().unwrap();

            expect_opening(&mut accepted, id(80)).await;

            accepted.write_u8(0).await.unwrap();
            accepted.close().await.unwrap();
        };
        let (result, ()) = timeout(WAIT, async { tokio::join!(waiting, serve) })
            .await
            .unwrap();
        assert!(result.unwrap().is_ok());
    }

    #[tokio::test]
    async fn the_exit_refuses_unauthorized_website_openings_on_a_real_quic_link() {
        let (exit, _reports) = node_with(
            1,
            LocalConfig {
                entry: Some(2),
                allow_exit: true,
                ..Default::default()
            },
        )
        .await;
        let (link, mut peer) = pair(4096, 4).await;
        let client = [127, 0, 0, 129].into();
        let site = [203, 0, 113, 7].into();
        let mut denied = async |path, source, target| {
            let mut sender = stream(&link).await;
            let id = Packet::flow_id_from_parts(source, 1234, target, 443);
            tcp_max::write_opening(&mut sender, path, STREAM, id)
                .await
                .unwrap();
            let incoming = peer.accept_bidirectional_stream().await.unwrap().unwrap();
            let task = tokio::spawn(exit.clone().hop(Side::quic(incoming)));
            assert_eq!(
                timeout(WAIT, sender.read_u8()).await.unwrap().unwrap(),
                DENIED
            );
            sender.close().await.unwrap();
            task.await.unwrap();
        };
        denied(PATH, client, site).await;
        exit.processors
            .set_exits(&nextmini_messages::ExitRoutes {
                split_tcp: true,
                private: vec!["10.20.0.0/16".parse().unwrap()],
                ..Default::default()
            })
            .await;
        denied(
            Header {
                source: 3,
                path: 31,
                ..PATH
            },
            client,
            site,
        )
        .await;
        denied(PATH, [127, 0, 0, 2].into(), site).await;
        denied(PATH, client, [169, 254, 169, 254].into()).await;
        denied(PATH, client, [10, 21, 0, 7].into()).await;
        exit.processors.set_exits(&Default::default()).await;
        denied(PATH, client, site).await;
    }

    #[tokio::test]
    async fn a_website_on_a_local_address_is_refused_before_tcp_connects() {
        let (exit, _reports) = node(2).await;
        let service = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let result = exit
            .connect_server(id(service.local_addr().unwrap().port()))
            .await;
        assert!(matches!(result, Err(DENIED)));
        assert!(service.accept().now_or_never().is_none());
    }

    #[tokio::test]
    async fn a_packet_opening_resets_only_its_stream_and_a_refused_server_still_returns_five() {
        let (exit, _reports) = node(1).await;
        let (link, mut peer) = pair(4096, 3).await;
        let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        for form in [tcp_max::PACKETS, STREAM, STREAM] {
            let mut sender = stream(&link).await;
            tcp_max::write_opening(&mut sender, PATH, form, id(port))
                .await
                .unwrap();
            let incoming = peer.accept_bidirectional_stream().await.unwrap().unwrap();
            let task = tokio::spawn(exit.clone().hop(Side::quic(incoming)));
            if form == tcp_max::PACKETS {
                reset(&mut sender).await;
            } else {
                assert_eq!(timeout(WAIT, sender.read_u8()).await.unwrap().unwrap(), 5);
                sender.close().await.unwrap();
                assert!(sender.receive().await.unwrap().is_none());
            }
            task.await.unwrap();
        }
    }

    async fn reports(
        mut rx: mpsc::UnboundedReceiver<DataplaneToController>,
        flow_id: FlowId,
        bytes: u64,
        route: usize,
    ) {
        let mut seen = [false; 3];
        let mut total = 0;
        while !seen.into_iter().all(|v| v) || total < bytes {
            match rx.recv().await.unwrap() {
                DataplaneToController::AppFlowStart { appflows } => {
                    assert_eq!(appflows.len(), 1);
                    assert_eq!(appflows[0].flow_id, flow_id.to_be_bytes());
                    assert_eq!(
                        (appflows[0].src_node_id, appflows[0].dst_node_id),
                        (route / 10, route % 10)
                    );
                    seen[0] = true;
                }
                DataplaneToController::FlowFinished { flows } => {
                    assert_eq!(flows.len(), 1);
                    assert_eq!(flows[0].flow_id, flow_id.to_be_bytes());
                    assert!(flows[0].controller_id.is_none());
                    seen[1] = true;
                }
                DataplaneToController::RouteAssigned { assignments } => {
                    assert_eq!(assignments.len(), 1);
                    assert_eq!(assignments[0].flow_id, flow_id.to_be_bytes());
                    assert_eq!(assignments[0].route_id, route);
                    seen[2] = true;
                }
                DataplaneToController::Metrics { metrics } => {
                    for metric in metrics {
                        assert_eq!(metric.flow_id, flow_id.to_be_bytes());
                        assert_eq!(
                            (metric.local_node_id, metric.remote_node_id),
                            (route / 10, route % 10)
                        );
                        total += metric.bytes;
                    }
                }
                other => panic!("unexpected report: {other:?}"),
            }
        }
        assert_eq!(total, bytes);
    }

    #[tokio::test]
    async fn endpoints_report_start_finish_route_and_only_the_payload_written_to_the_neighbour() {
        let Connected {
            mut client,
            mut server,
            task,
            link: _link,
            up,
            down,
            flow_id,
            ..
        } = connected_flow().await;
        client.write_all(b"request").await.unwrap();
        server.write_all(b"answer").await.unwrap();
        client.shutdown().await.unwrap();
        server.shutdown().await.unwrap();
        let mut data = Vec::new();
        server.read_to_end(&mut data).await.unwrap();
        assert_eq!(data, b"request");
        data.clear();
        client.read_to_end(&mut data).await.unwrap();
        assert_eq!(data, b"answer");
        task.await.unwrap();
        timeout(WAIT, async {
            tokio::join!(
                reports(up, flow_id, 7, 21),
                reports(down, flow_id.reverse(), 6, 12)
            )
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn the_last_of_128_streams_can_transfer_more_than_one_window() {
        let (link, mut peer) = pair(FLOW_WINDOW, MAX_FLOWS).await;
        let mut stalled = Vec::new();
        let window = Bytes::from(vec![7; FLOW_WINDOW as usize]);
        timeout(Duration::from_secs(45), async {
            // Finished at the dialer, but unread at the listener, where they still hold credit.
            for _ in 0..16 {
                let (mut answer, mut sender) = stream(&link).await.split();
                sender.send(window.clone()).await.unwrap();
                let mut recv = peer.accept_bidirectional_stream().await.unwrap().unwrap();
                recv.finish().unwrap();
                sender.close().await.unwrap();
                assert!(answer.receive().await.unwrap().is_none());
                stalled.push((sender, recv, answer));
            }
            for _ in 1..MAX_FLOWS {
                let (answer, mut sender) = stream(&link).await.split();
                sender.send(window.clone()).await.unwrap();
                let recv = peer.accept_bidirectional_stream().await.unwrap().unwrap();
                sender.flush().await.unwrap();
                send(&mut sender, window.clone()).await.unwrap();
                assert!(sender.write_u8(42).now_or_never().is_none());
                stalled.push((sender, recv, answer));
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

    #[tokio::test]
    async fn the_proxy_can_connect_to_a_local_route_sink() {
        let (local, _) = node(1).await;
        local
            .processors
            .update_routing_table(vec![RoutingTableEntry {
                route_id: 11,
                src_node_id: 1,
                dst_node_id: 1,
                next_hops: vec![1],
                forward_mode: RouteForwardingMode::Unicast,
            }])
            .await;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let (mut app, client) = tcp().await;
        let flow = Packet::flow_id_from_parts(
            Ipv4Addr::LOCALHOST,
            1234,
            Ipv4Addr::LOCALHOST,
            listener.local_addr().unwrap().port(),
        );
        let task = tokio::spawn(local.route(flow, None, Side::tcp(client).unwrap()));
        reply(&mut app, 0).await;
        let (mut server, _) = listener.accept().await.unwrap();
        app.write_all(b"local").await.unwrap();
        app.shutdown().await.unwrap();
        let mut data = Vec::new();
        timeout(WAIT, server.read_to_end(&mut data))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(data, b"local");
        server.shutdown().await.unwrap();
        timeout(WAIT, task).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_relay_passes_multiple_windows_and_counts_only_forwarded_bytes() {
        let (relay, mut metrics) = node(3).await;
        let (link1, mut conn1) = pair(FLOW_WINDOW, 2).await;
        let (link2, mut conn2) = pair(FLOW_WINDOW, 2).await;
        let flow = id(443);
        let mut sender = stream(&link1).await;
        tcp_max::write_opening(&mut sender, PATH, STREAM, flow)
            .await
            .unwrap();
        let mut inbound = conn1.accept_bidirectional_stream().await.unwrap().unwrap();
        expect_opening(&mut inbound, flow).await;
        let task = tokio::spawn(relay.dispatch(
            flow,
            Side::quic(inbound),
            FlowRoute::Next(1, PATH, link2),
            Some(2),
            Instant::now() + OPEN_TIMEOUT,
        ));
        let mut sink = timeout(WAIT, conn2.accept_bidirectional_stream())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        expect_opening(&mut sink, flow).await;
        assert!(sender.read_u8().now_or_never().is_none());
        sink.write_u8(0).await.unwrap();
        assert_eq!(sender.read_u8().await.unwrap(), 0);

        let mut data: Vec<u8> = (0..(6 * FLOW_WINDOW + 57))
            .map(|i| (i % 251) as u8)
            .collect();
        let mut totals = [0; 2];
        for reverse in [false, true] {
            let (from, to) = if reverse {
                (&mut sink, &mut sender)
            } else {
                (&mut sender, &mut sink)
            };
            let mut actual = Vec::new();
            let mut sent = false;
            let mut acked = false;
            let write = async {
                from.write_all(&data).await?;
                sent = true;
                from.close().await.map_err(io::Error::from)?;
                acked = true;
                io::Result::Ok(())
            };
            timeout(WAIT, async {
                tokio::try_join!(write, to.read_to_end(&mut actual))
            })
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "reverse={reverse} sent={sent} acked={acked} received={}/{} relay finished={}",
                    actual.len(),
                    data.len(),
                    task.is_finished()
                )
            })
            .unwrap();
            assert!(actual == data);
            data.truncate(data.len() - 12345);
        }
        timeout(WAIT, task).await.unwrap().unwrap();
        let expected = [
            (6 * FLOW_WINDOW + 57) as u64,
            (6 * FLOW_WINDOW + 57 - 12345) as u64,
        ];
        timeout(WAIT, async {
            while totals != expected {
                let DataplaneToController::Metrics { metrics: batch } =
                    metrics.recv().await.unwrap()
                else {
                    panic!("app report from a relay")
                };
                for m in batch {
                    assert_eq!(m.local_node_id, 3);
                    let i = m.remote_node_id - 1;
                    assert_eq!(m.flow_id, [flow, flow.reverse()][i].to_be_bytes());
                    totals[i] += m.bytes;
                    assert!(totals[i] <= expected[i]);
                }
            }
        })
        .await
        .unwrap();
    }
}
