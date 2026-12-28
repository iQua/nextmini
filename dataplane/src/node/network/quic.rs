use bytes::Bytes;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{Stream, StreamExt};
use tokio::io::Result;

use s2n_quic::provider::{congestion_controller, io, limits::Limits};
use s2n_quic::stream::BidirectionalStream;
use s2n_quic::stream::{ReceiveStream, SendStream};
use s2n_quic::{Client, Server, client};
use socket2::SockRef;
use tracing::{debug, info, warn};

use crate::node::config::CongestionControl;
use crate::node::config::LocalConfig;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::header::Header;
use crate::node::home::{self, Home};
use crate::node::network::framing::{self, RunFinder};
use crate::node::network::interface::NetworkStream;
use crate::node::network::listener::{Handshakes, IncomingLinks, startup_failed};
use crate::node::network::scope::TransportScope;
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;

/// The receive buffer to ask for on each QUIC socket. The default of about 208 KiB on Linux
/// overflows whenever the socket task waits for a turn, and every overflow costs a retransmission.
const RECEIVE_BUFFER_BYTES: usize = 4 * 1024 * 1024;

fn bind_socket(addr: SocketAddr, minimum: usize) -> Result<std::net::UdpSocket> {
    let socket = std::net::UdpSocket::bind(addr)?;
    let options = SockRef::from(&socket);
    if options.recv_buffer_size()? >= minimum {
        return Ok(socket);
    }

    // A node that may configure the network can exceed the limit for ordinary processes.
    #[cfg(target_os = "linux")]
    let forced = {
        use nix::sys::socket::{setsockopt, sockopt};
        setsockopt(&socket, sockopt::RcvBufForce, &minimum).is_ok()
    };
    #[cfg(not(target_os = "linux"))]
    let forced = false;

    if !forced && let Err(error) = options.set_recv_buffer_size(minimum) {
        warn!(%addr, %error, "Could not set the QUIC receive buffer");
    }

    // Linux caps a request without an error, so only the size in use tells.
    let granted = options.recv_buffer_size()?;
    if granted < minimum {
        warn!(
            %addr,
            granted,
            requested = minimum,
            "The host limits the QUIC receive buffer. Bursts may be lost and sent again"
        );
    }
    Ok(socket)
}

pub(super) fn socket_io(addr: SocketAddr, home: Option<Home>) -> Result<impl io::Provider> {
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

pub(super) type StartResult<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub(super) fn server(
    addr: SocketAddr,
    socket: Option<Home>,
    congestion: &CongestionControl,
    limits: Limits,
    directory: &Path,
) -> StartResult<Server> {
    let cert = directory.join("server_cert.pem");
    let key = directory.join("server_key.pem");
    let builder = Server::builder()
        .with_tls((cert.as_path(), key.as_path()))?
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
    limits: Limits,
    directory: &Path,
) -> StartResult<Client> {
    Ok(Client::builder()
        .with_tls(directory.join("server_cert.pem").as_path())?
        .with_io(socket_io(SocketAddr::from(([0, 0, 0, 0], 0)), socket)?)?
        .with_limits(limits)?
        .start()?)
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
        let result = home::on_socket(self.0.processors.homes(), move |socket| async move {
            let listener = Self(links, socket);
            match listener.bind(&address) {
                Ok(server) => listener.serve(server).await,
                Err(error) => startup_failed("QUIC", &address, error),
            }
        })
        .await;
        if let Err(error) = result {
            startup_failed("QUIC", addr, error);
        }
    }

    fn bind(&self, addr: &str) -> StartResult<Server> {
        server(
            addr.parse()?,
            self.1.clone(),
            &self.0.config.quic_congestion_control,
            Limits::default(),
            Path::new("."),
        )
    }

    pub(super) async fn serve(&self, mut server: Server) {
        let mut pending = Handshakes::default();
        while let Some(mut connection) = server.accept().await {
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
                links.clone().handshake(stream, NetworkStream::Quic).await?;
                if let Some(socket) = socket {
                    socket.established(links.processors.homes().unwrap());
                }
                Ok(())
            };
            pending.spawn(peer, handshake).await;
        }
    }
}

pub struct QuicClient {
    pub config: LocalConfig,
}

impl QuicClient {
    pub async fn connect(
        &self,
        remote_node_id: usize,
        remote_addr: &str,
        scope: TransportScope,
    ) -> BidirectionalStream {
        self.connect_on(remote_node_id, remote_addr, scope, None)
            .await
    }

    pub(super) async fn connect_on(
        &self,
        remote_node_id: usize,
        remote_addr: &str,
        scope: TransportScope,
        socket: Option<Home>,
    ) -> BidirectionalStream {
        let client =
            client(socket, Limits::default(), Path::new(".")).expect("Failed to start QUIC client");

        let mut retry_count = 0;
        const MAX_RETRY: usize = 10;

        let mut connection = loop {
            let addr: SocketAddr = remote_addr.parse().unwrap();
            let connect = client::Connect::new(addr).with_server_name("Nextmini");

            match client.connect(connect).await {
                Ok(mut connection) => {
                    connection
                        .keep_alive(true)
                        .expect("Unable to keep the connection alive");
                    break connection;
                }
                Err(e) => {
                    info!(
                        "Failed to initiate quic connection to {addr}, error: {e} retrying in 1 second"
                    );
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }

            retry_count += 1;

            if retry_count >= MAX_RETRY {
                panic!(
                    "Maximum retry reached to establish a QUIC connection to {}. Aborting.",
                    addr
                );
            }
        };

        let mut stream = connection
            .open_bidirectional_stream()
            .await
            .expect("Failed to establish handshake stream");

        info!("Connecting to node {} with QUIC...", remote_node_id);

        stream
            .send(Bytes::copy_from_slice(
                &scope.encode_handshake(self.config.node_id),
            ))
            .await
            .expect("Failed to send scoped transport handshake to the node");

        info!(
            "Connected to node {} with QUIC {:?}.",
            remote_node_id, scope
        );

        stream
    }
}

/// An actor that reads packets from a QUIC stream.
pub struct QuicReader<S = ReceiveStream> {
    stream: S,
    processors: ProcessorHandle,
    scope: TransportScope,
}

impl<S, E> QuicReader<S>
where
    S: Stream<Item = std::result::Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    pub fn new(stream: S, processors: ProcessorHandle, scope: TransportScope) -> Self {
        Self {
            stream,
            processors,
            scope,
        }
    }

    pub async fn run(mut self) {
        let (mut finder, mut runs) = (RunFinder::new(self.scope), Vec::new());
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
mod tests {
    use futures_util::stream;
    use tokio::time::timeout;

    use super::*;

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
        let reader = QuicReader::new(Box::pin(input), processors, TransportScope::Default);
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
