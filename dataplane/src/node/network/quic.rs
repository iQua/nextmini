use std::io::{Error, ErrorKind};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use tokio::io::Result;

use nextmini_messages::{Protocol, SplitTcp};
use s2n_quic::provider::event::{ConnectionInfo, ConnectionMeta, Subscriber, events};
use s2n_quic::provider::{congestion_controller, io, limits::Limits, tls::default as tls};
use s2n_quic::stream::BidirectionalStream;
use s2n_quic::stream::{ReceiveStream, SendStream};
use s2n_quic::{Client, Connection, Server, client};
use tracing::{debug, info, warn};

use crate::node::config::{CongestionControl, LocalConfig, QuicIdentity};
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::header::Header;
use crate::node::home::{self, Home};
use crate::node::network::framing::{self, RunFinder};
use crate::node::network::hello;
use crate::node::network::interface::NetworkStream;
use crate::node::network::listener::{Handshakes, IncomingLinks, startup_failed};
use crate::node::network::raise_receive_buffer;
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;

/// The receive buffer to ask for on each QUIC socket. The default of about 208 KiB on Linux
/// overflows whenever the socket task waits for a turn, and every overflow costs a retransmission.
const RECEIVE_BUFFER_BYTES: usize = 4 * 1024 * 1024;

fn bind_socket(addr: SocketAddr, minimum: usize) -> Result<std::net::UdpSocket> {
    let socket = std::net::UdpSocket::bind(addr)?;
    raise_receive_buffer(&socket, minimum)?;
    Ok(socket)
}

fn socket_io(addr: SocketAddr, home: Option<Home>) -> Result<impl io::Provider> {
    let socket = bind_socket(addr, RECEIVE_BUFFER_BYTES)?;
    #[cfg(target_os = "linux")]
    {
        Ok(super::own_io::Io(socket, home))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = home;
        io::Default::builder().with_rx_socket(socket)?.build()
    }
}

/// Names a port that is taken before the node reports that it is ready. The listeners start later.
/// Call this while the sockets of WireGuard links are open, because their ports count as well.
pub(crate) fn check_side_ports(config: &LocalConfig) -> std::result::Result<(), String> {
    let taken = |kind, port, name, e| {
        format!(
            "cannot open {kind} port {port}, the controller's {name}: {e}. The ports of this node's links must differ from it"
        )
    };
    let max = ("max_server_port", config.max_server_port);
    let quic = [("transfer_port", config.transfer_port), max];
    let mut open = Vec::new();
    if config.protocol != Protocol::Tcp {
        for (name, port) in quic.into_iter().filter(|(_, port)| *port != 0) {
            let socket = std::net::UdpSocket::bind(("0.0.0.0", port));
            open.push(socket.map_err(|e| taken("UDP", port, name, e))?);
        }
    }
    // The SOCKS5 proxy, or max mode, which has it on the same port.
    let (name, port) = max;
    let tcp = config.protocol == Protocol::Tcp;
    if port != 0 && (tcp || config.split_tcp == SplitTcp::Proxy) {
        let address = if tcp { "0.0.0.0" } else { "127.0.0.1" };
        std::net::TcpListener::bind((address, port)).map_err(|e| taken("TCP", port, name, e))?;
    }
    Ok(())
}

pub(crate) type StartResult<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

struct NodeNames;

#[cfg(not(test))]
const SUBSCRIBER: NodeNames = NodeNames;
#[cfg(test)]
const SUBSCRIBER: (NodeNames, DeliveryRates) = (NodeNames, DeliveryRates);

impl tls::callbacks::VerifyHostNameCallback for NodeNames {
    fn verify_host_name(&self, _: &str) -> bool {
        // The listener has no expected name yet. Check the entire list after TLS.
        true
    }
}

impl Subscriber for NodeNames {
    type ConnectionContext = Option<usize>;

    fn create_connection_context(
        &mut self,
        _: &ConnectionMeta,
        _: &ConnectionInfo,
    ) -> Option<usize> {
        None
    }

    fn on_tls_exporter_ready(
        &mut self,
        id: &mut Option<usize>,
        _: &ConnectionMeta,
        event: &events::TlsExporterReady,
    ) {
        *id = event.session.peer_cert_chain_der().ok().and_then(|chain| {
            let der = chain.first()?.as_slice().into();
            let cert = webpki::EndEntityCert::try_from(&der).ok()?;
            let mut names = cert.valid_dns_names();
            let name = names.next()?;
            let number = name.strip_prefix("node-")?.parse::<usize>().ok()?;
            (names.next().is_none()
                && number <= nextmini_messages::MAX_WIRE_ID
                && name == format!("node-{number}"))
            .then_some(number)
        });
    }
}

fn peer_id(conn: &Connection) -> Option<usize> {
    conn.query_event_context(|id: &Option<usize>| *id)
        .ok()
        .flatten()
}

pub(super) async fn accept(server: &mut Server) -> Option<(Connection, usize)> {
    while let Some(conn) = server.accept().await {
        if let Some(id) = peer_id(&conn) {
            return Some((conn, id));
        }
        conn.close(1u8.into());
    }
    None
}

/// Takes the client, because s2n-quic ends its socket only if the client goes before its last
/// connection. Nothing would wake the socket's task after a failed handshake.
pub(super) async fn dial(client: Client, addr: SocketAddr, peer: usize) -> Result<Connection> {
    let request = client::Connect::new(addr).with_server_name(format!("node-{peer}"));
    let attempt = client.connect(request);
    drop(client);
    let conn = attempt.await.map_err(Error::other)?;
    if peer_id(&conn) != Some(peer) {
        return Err(Error::other("expected a single matching QUIC node name"));
    }
    Ok(conn)
}

pub(super) fn server(
    addr: SocketAddr,
    socket: Option<Home>,
    congestion: CongestionControl,
    limits: Limits,
    identity: Option<&QuicIdentity>,
) -> StartResult<Server> {
    let id = identity.ok_or("missing QUIC identity")?;
    let tls = tls::Server::builder()
        .with_empty_trust_store()?
        .with_client_authentication()?
        .with_verify_host_name_callback(NodeNames)?
        .with_trusted_certificate(&id.chain.signer)?
        .with_certificate(&id.chain.certificate, &id.key)?
        .build()?;
    let builder = Server::builder()
        .with_tls(tls)?
        .with_event(SUBSCRIBER)?
        .with_io(socket_io(addr, socket)?)?
        .with_limits(limits)?;
    Ok(match congestion {
        CongestionControl::Cubic => builder
            .with_congestion_controller(congestion_controller::Cubic::default())?
            .start()?,
        CongestionControl::Bbr => builder
            .with_congestion_controller(congestion_controller::Bbr::default())?
            .start()?,
    })
}

pub(super) fn client(
    socket: Option<Home>,
    congestion: CongestionControl,
    limits: Limits,
    identity: Option<&QuicIdentity>,
) -> StartResult<Client> {
    let id = identity.ok_or("missing QUIC identity")?;
    let tls = tls::Client::builder()
        .with_empty_trust_store()?
        .with_certificate(&id.chain.signer)?
        .with_client_identity(&id.chain.certificate, &id.key)?
        .build()?;
    let builder = Client::builder()
        .with_tls(tls)?
        .with_event(SUBSCRIBER)?
        .with_io(socket_io(SocketAddr::from(([0, 0, 0, 0], 0)), socket)?)?
        .with_limits(limits)?;
    Ok(match congestion {
        CongestionControl::Cubic => builder
            .with_congestion_controller(congestion_controller::Cubic::default())?
            .start()?,
        CongestionControl::Bbr => builder
            .with_congestion_controller(congestion_controller::Bbr::default())?
            .start()?,
    })
}

pub struct QuicServer(Arc<IncomingLinks>, Option<Home>);

impl QuicServer {
    pub fn new(
        config: LocalConfig,
        processors: ProcessorHandle,
        reporter: ControllerReporterHandle,
    ) -> Self {
        Self(IncomingLinks::new(config, processors, reporter), None)
    }

    pub async fn start_listening(&mut self, addr: &str) {
        let links = self.0.clone();
        let address = addr.to_owned();
        let listen = move |socket| async move {
            let listener = Self(links, socket);
            match listener.bind(&address) {
                Ok(server) => listener.serve(server).await,
                Err(error) => startup_failed(&listener.0.config, "QUIC", &address, error),
            }
        };
        // Beside WireGuard links, this socket carries transfers only.
        let result = if self.0.config.protocol == Protocol::WireGuard {
            home::listen(listen(None)).await
        } else {
            home::on_socket(self.0.processors.homes(), listen).await
        };
        if let Err(error) = result {
            startup_failed(&self.0.config, "QUIC", addr, error);
        }
    }

    fn bind(&self, addr: &str) -> StartResult<Server> {
        server(
            addr.parse()?,
            self.1.clone(),
            self.0.config.quic_congestion_control,
            crate::node::transfer::limits()?,
            self.0.config.quic.as_deref(),
        )
    }

    pub(super) async fn serve(&self, mut server: Server) {
        let mut pending = Handshakes::default();
        while let Some((mut connection, id)) = pending.accept(accept(&mut server)).await {
            let Ok(peer) = connection.remote_addr() else {
                continue;
            };
            let links = self.0.clone();
            let socket = self.1.clone();
            let handshake = async move {
                let _ = connection.keep_alive(true);
                let stream = connection
                    .accept_bidirectional_stream()
                    .await
                    .map_err(std::io::Error::other)?
                    .ok_or_else(|| {
                        std::io::Error::other("connection closed before first stream")
                    })?;
                let transfer = links
                    .clone()
                    .handshake(stream, NetworkStream::Quic, Some(id))
                    .await?;
                if transfer.is_some() {
                    tokio::spawn(async move {
                        let mut pending = Handshakes::default();
                        while let Ok(Some(stream)) = pending
                            .accept(connection.accept_bidirectional_stream())
                            .await
                        {
                            pending.spawn(peer, links.clone().transfer(stream));
                        }
                    });
                } else if let Some(socket) = socket {
                    socket.established(links.processors.homes().unwrap());
                }
                Ok(transfer)
            };
            pending.spawn(peer, handshake);
        }
    }
}

pub struct QuicClient {
    pub config: LocalConfig,
}

fn link_client_limits() -> Result<Limits> {
    // The shared listener advertises a larger transfer window. Bound ordinary
    // unacknowledged data to the default stream window at the sender instead.
    // Dialing again is cheap, so notice soon that a peer was asleep or out of reach. The
    // listener follows the shorter timeout, for this connection only.
    Limits::default()
        .with_max_send_buffer_size(3_750_000)
        .and_then(|limits| limits.with_max_keep_alive_period(Duration::from_secs(3)))
        .and_then(|limits| limits.with_max_idle_timeout(Duration::from_secs(10)))
        .map_err(Error::other)
}

impl QuicClient {
    pub async fn connect(
        &self,
        remote_node_id: usize,
        remote_addr: &str,
    ) -> Result<BidirectionalStream> {
        self.connect_on(remote_node_id, remote_addr, None).await
    }

    pub(super) async fn connect_on(
        &self,
        remote_node_id: usize,
        remote_addr: &str,
        socket: Option<Home>,
    ) -> Result<BidirectionalStream> {
        let addr = remote_addr
            .parse()
            .map_err(|error| Error::new(ErrorKind::InvalidInput, error))?;
        let client = client(
            socket,
            self.config.quic_congestion_control,
            link_client_limits()?,
            self.config.quic.as_deref(),
        )
        .map_err(Error::other)?;
        let connection = dial(client, addr, remote_node_id).await?;
        let stream = open_link(connection, self.config.node_id).await?;
        info!("Connected to node {} with QUIC.", remote_node_id);
        Ok(stream)
    }
}

// A listener can refuse our certificate between connect and the first write.
async fn open_link(mut connection: Connection, local: usize) -> Result<BidirectionalStream> {
    connection.keep_alive(true).map_err(Error::other)?;
    let mut stream = connection
        .open_bidirectional_stream()
        .await
        .map_err(Error::other)?;
    stream
        .send(Bytes::copy_from_slice(&hello::encode(local)))
        .await
        .map_err(Error::other)?;
    Ok(stream)
}

/// An actor that reads packets from a QUIC stream.
pub struct QuicReader<S = ReceiveStream> {
    stream: S,
    processors: ProcessorHandle,
}

impl<S, E> QuicReader<S>
where
    S: Stream<Item = std::result::Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    pub fn new(stream: S, processors: ProcessorHandle) -> Self {
        Self { stream, processors }
    }

    pub async fn run(mut self) {
        let (mut finder, mut runs) = (RunFinder::default(), Vec::new());
        while let Some(chunk) = self.stream.next().await {
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(error) => {
                    warn!(%error, "QUIC packet reader stopped");
                    return;
                }
            };
            let result = finder.add(chunk, &mut runs);
            for run in runs.drain(..) {
                self.processors.process_run(run).await;
            }
            if let Err(error) = result {
                warn!(%error, "QUIC packet reader stopped");
                return;
            }
            // Data may arrive as fast as this loop takes it.
            tokio::task::consume_budget().await;
        }
        debug!("QUIC packet reader reached EOF");
    }
}

/// An actor that writes packets to a QUIC stream.
pub struct QuicWriter {
    stream: SendStream,
    last: Option<Header>,
}

impl QuicWriter {
    pub fn new(stream: SendStream) -> Self {
        Self { stream, last: None }
    }

    /// Writes multiple packets to the QUIC network stream.
    pub async fn write_packets(&mut self, packets: Vec<Packet>) -> Result<()> {
        framing::write_records(&mut self.stream, &packets, &mut self.last).await
    }
}

#[cfg(test)]
pub(crate) fn test_server(id: &QuicIdentity, socket: Option<Home>, limits: Limits) -> Server {
    server(
        "127.0.0.1:0".parse().unwrap(),
        socket,
        Default::default(),
        limits,
        Some(id),
    )
    .unwrap()
}

#[cfg(test)]
pub(super) fn test_client(id: &QuicIdentity, socket: Option<Home>) -> Client {
    client(socket, Default::default(), Limits::default(), Some(id)).unwrap()
}

/// Of the two algorithms, only BBR measures how fast data arrives.
#[cfg(test)]
struct DeliveryRates;

#[cfg(test)]
struct Measured(bool);

#[cfg(test)]
impl Subscriber for DeliveryRates {
    type ConnectionContext = Measured;

    fn create_connection_context(&mut self, _: &ConnectionMeta, _: &ConnectionInfo) -> Measured {
        Measured(false)
    }

    fn on_delivery_rate_sampled(
        &mut self,
        measured: &mut Measured,
        _: &ConnectionMeta,
        _: &events::DeliveryRateSampled,
    ) {
        measured.0 = true;
    }
}

/// The first acknowledgment of the handshake decides this, so it holds once a dial has succeeded.
#[cfg(test)]
pub(super) fn sends_with_bbr(connection: &s2n_quic::connection::Handle) -> bool {
    connection
        .query_event_context(|measured: &Measured| measured.0)
        .unwrap()
}

/// The open files of this process. Each thread with a socket has files of its own, too. Nextest
/// runs every test in its own process, so no other test opens files meanwhile.
#[cfg(test)]
pub(super) fn open_files() -> usize {
    std::fs::read_dir("/dev/fd").unwrap().count()
}

#[cfg(test)]
pub(super) async fn closes_files_down_to(before: usize) {
    for _ in 0..300 {
        if open_files() <= before {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{before} files were open before, and now {}", open_files());
}

#[cfg(test)]
mod tests {
    use futures_util::stream;
    use socket2::SockRef;
    use tokio::time::timeout;

    use super::*;
    use crate::node::config::{test_identity, test_signer};

    const WAIT: Duration = Duration::from_secs(3);

    #[test]
    fn ordinary_quic_send_buffers_bound_both_directions() {
        let buffer = |limits: Limits| limits.stream_limits().max_send_buffer_size.as_u32();
        let client = link_client_limits().unwrap();
        let listener = crate::node::transfer::limits().unwrap();
        assert_eq!((buffer(client), buffer(listener)), (3_750_000, 4 << 20));
    }

    #[tokio::test]
    async fn a_dialed_link_sends_with_the_chosen_congestion_control() -> StartResult<()> {
        let signer = test_signer();
        let server = test_server(&test_identity(&signer, 7), None, Limits::default());
        let addr = server.local_addr()?.to_string();
        for choice in [CongestionControl::Cubic, CongestionControl::Bbr] {
            let bbr = choice == CongestionControl::Bbr;
            let config = LocalConfig {
                quic: Some(test_identity(&signer, 1).into()),
                quic_congestion_control: choice,
                ..Default::default()
            };
            let link = timeout(WAIT, QuicClient { config }.connect(7, &addr)).await??;
            assert_eq!(sends_with_bbr(&link.connection()), bbr);
        }
        Ok(())
    }

    #[tokio::test]
    async fn the_number_is_available_immediately_on_accept() -> StartResult<()> {
        let signer = test_signer();
        let identity = test_identity(&signer, 7);
        let homes = home::channel(&LocalConfig {
            protocol: nextmini_messages::Protocol::Quic,
            ..Default::default()
        });
        let mut server = home::on_socket(homes.as_ref(), move |socket| async move {
            test_server(&identity, socket, Limits::default())
        })
        .await?;
        let addr = server.local_addr()?;
        let other = Home::flow()?;
        for id in 1..=200 {
            let client = test_client(&test_identity(&signer, id), None);
            let pending = other
                .runtime
                .spawn(async move { dial(client, addr, 7).await });
            let conn = timeout(WAIT, server.accept()).await?.unwrap();
            assert_eq!(peer_id(&conn), Some(id));
            pending.await??;
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_dial_closes_its_socket_and_ends_its_thread() -> StartResult<()> {
        let signer = test_signer();
        let silent = std::net::UdpSocket::bind("127.0.0.1:0")?;
        let server = test_server(&test_identity(&signer, 7), None, Limits::default());
        let limits = Limits::default().with_max_handshake_duration(Duration::from_millis(200))?;
        for (addr, peer) in [(silent.local_addr()?, 7), (server.local_addr()?, 8)] {
            for own_thread in [false, true] {
                let before = open_files();
                for _ in 0..5 {
                    let home = own_thread.then(Home::flow).transpose()?;
                    let runtime = home
                        .as_ref()
                        .map_or_else(Home::workers, Home::clone)
                        .runtime;
                    let id = test_identity(&signer, 1);
                    let attempt = runtime.spawn(async move {
                        let client =
                            client(home.clone(), Default::default(), limits, Some(&id)).unwrap();
                        let failed = dial(client, addr, peer).await.is_err();
                        drop(home); // Until here it keeps the thread alive.
                        failed
                    });
                    assert!(timeout(WAIT, attempt).await??);
                }
                closes_files_down_to(before).await;
            }
        }
        Ok(())
    }

    struct Epoch;
    impl tls::callbacks::WallClock for Epoch {
        fn get_time_since_epoch(&self) -> Duration {
            Duration::from_secs(60)
        }
    }

    #[tokio::test]
    async fn both_peers_require_one_node_name_and_the_same_signer() -> StartResult<()> {
        use rcgen::{CertificateParams, Issuer, KeyPair};
        let signer = test_signer();
        let seven = test_identity(&signer, 7);
        let mut server = test_server(&seven, None, Limits::default());
        let addr = server.local_addr()?;
        let eight = test_identity(&signer, 8);
        let tls = || {
            tls::Client::builder()
                .with_empty_trust_store()?
                .with_certificate(signer.pem())
        };
        let mut clock = tls()?.with_client_identity(&eight.chain.certificate, &eight.key)?;
        clock.config_mut().set_wall_clock(Epoch)?;
        let good = Client::builder()
            .with_io("127.0.0.1:0")?
            .with_event(NodeNames)?
            .with_tls(clock.build()?)?
            .start()?;
        let check = async |server: &mut Server| -> StartResult<()> {
            let _connection = dial(good.clone(), addr, 7).await?;
            assert_eq!(timeout(WAIT, accept(server)).await?.unwrap().1, 8);
            Ok(())
        };
        assert!(dial(good.clone(), addr, 8).await.is_err());
        check(&mut server).await?;

        let anonymous = Client::builder()
            .with_io("127.0.0.1:0")?
            .with_tls(tls()?.build()?)?
            .start()?;
        let mut foreign = test_identity(&test_signer(), 7);
        foreign.chain.signer = signer.pem();
        let parent = test_identity(&signer, 9);
        let issuer = Issuer::new(
            CertificateParams::default(),
            KeyPair::from_pem(&parent.key)?,
        );
        let make = |names: &[&str], issuer: &Issuer<'_, KeyPair>| -> StartResult<QuicIdentity> {
            let mut id = test_identity(&signer, 7);
            let mut params =
                CertificateParams::new(names.iter().map(|s| s.to_string()).collect::<Vec<_>>())?;
            params.not_before = rcgen::date_time_ymd(1970, 1, 1);
            id.chain.certificate = params
                .signed_by(&KeyPair::from_pem(&id.key)?, issuer)?
                .pem();
            Ok(id)
        };
        let mut child = make(&["node-7"], &issuer)?;
        child.chain.certificate.push_str(&parent.chain.certificate);
        for bad in [
            None,
            Some(foreign),
            Some(child),
            Some(make(&["node-07"], &signer)?),
            Some(make(&["node-"], &signer)?),
            Some(make(&["node-7", "node-8"], &signer)?),
        ] {
            let has_certificate = bad.is_some();
            let bad_client = if let Some(id) = bad {
                let wrong = test_server(&id, None, Limits::default());
                assert!(dial(good.clone(), wrong.local_addr()?, 7).await.is_err());
                check(&mut server).await?;
                test_client(&id, None)
            } else {
                anonymous.clone()
            };
            // The listener can reject the certificate after connect has returned.
            tokio::select! {
                _ = tokio::time::sleep(WAIT) => panic!("refused peer was not closed"),
                _ = accept(&mut server) => panic!("accepted an invalid client"),
                _ = async {
                    let result = bad_client.connect(client::Connect::new(addr).with_server_name("node-7")).await;
                    if has_certificate { assert!(result.is_ok()); }
                    if let Ok(conn) = result {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        if let Ok(mut stream) = open_link(conn, 7).await {
                            assert!(hello::read_answer(&mut stream, 7).await.is_err());
                        }
                    }
                } => {},
            }
            check(&mut server).await?;
        }
        Ok(())
    }

    #[test]
    fn quic_keeps_a_larger_host_receive_buffer() {
        let any_port = SocketAddr::from(([127, 0, 0, 1], 0));
        let default = std::net::UdpSocket::bind(any_port).unwrap();
        let default = SockRef::from(&default).recv_buffer_size().unwrap();
        let socket = bind_socket(any_port, default / 4).unwrap();
        assert_eq!(SockRef::from(&socket).recv_buffer_size().unwrap(), default);
    }

    #[test]
    fn quic_increases_a_small_default_receive_buffer() {
        let any_port = SocketAddr::from(([127, 0, 0, 1], 0));
        let default = std::net::UdpSocket::bind(any_port).unwrap();
        let default = SockRef::from(&default).recv_buffer_size().unwrap();
        let socket = bind_socket(any_port, RECEIVE_BUFFER_BYTES).unwrap();
        let granted = SockRef::from(&socket).recv_buffer_size().unwrap();
        if default >= RECEIVE_BUFFER_BYTES {
            assert_eq!(granted, default);
        } else {
            assert!(granted > default, "{granted} bytes, default {default}");
        }
    }

    async fn assert_reader_stops_after(input: impl Stream<Item = Result<Bytes>> + Send) {
        let processors = ProcessorHandle::new(Default::default());
        let reader = QuicReader::new(Box::pin(input), processors);
        timeout(Duration::from_secs(1), reader.run())
            .await
            .expect("reader loop should stop");
    }

    #[tokio::test]
    async fn quic_reader_stops_on_oversized_short_and_eof_frames() {
        let no_header = Bytes::from_static(&[0x80, 0, 0, 20]);
        assert_reader_stops_after(stream::iter([Ok(no_header)]).chain(stream::pending())).await;

        let oversized = Bytes::from_static(&[0xFF; 4]);
        assert_reader_stops_after(stream::iter([Ok(oversized)]).chain(stream::pending())).await;

        let short_frame = Bytes::from_static(&[0, 0, 0, 20, 0, 0, 0, 0, 0]);
        assert_reader_stops_after(stream::iter([Ok(short_frame)])).await;

        assert_reader_stops_after(stream::empty()).await;

        let lost = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        assert_reader_stops_after(stream::iter([Err(lost)]).chain(stream::pending())).await;
    }
}
