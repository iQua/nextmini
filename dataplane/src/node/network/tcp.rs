use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ahash::AHashMap;
use socket2::SockRef;
use tokio::io::Result;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tracing::{debug, error, info, warn};

use crate::node::NodeId;
use crate::node::config::{LocalConfig, TcpConnectRetry, TcpEdgeTuningConfig};
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::flow::PROBE_FLOW_ID;
use crate::node::network::edge::EdgeTransportHandle;
use crate::node::network::framing;
use crate::node::network::interface::{NetworkInterfaceHandle, NetworkStream};
use crate::node::network::scope::TransportScope;
use crate::node::network::tbp::{TbpControlReader, TbpDataReader, TbpNodeContext};
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;
use crate::node::scheduler::sched::SchedulerHandle;

/// Maximum time an accepted connection may take to deliver its scoped transport handshake.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// `IP_TOS` for `Control` sockets: DSCP CS6 (`48 << 2`), matched by `dsfield 0xc0 0xfc` filters.
pub const CONTROL_SOCKET_TOS: u32 = 0xC0;

pub struct TcpServer {
    config: LocalConfig,
    processors: ProcessorHandle,
    reporter: ControllerReporterHandle,
    handshake_timeout: Duration,
}

impl TcpServer {
    pub fn new(
        config: LocalConfig,
        processors: ProcessorHandle,
        reporter: ControllerReporterHandle,
    ) -> Self {
        Self {
            config,
            processors,
            reporter,
            handshake_timeout: HANDSHAKE_TIMEOUT,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_handshake_timeout(mut self, handshake_timeout: Duration) -> Self {
        self.handshake_timeout = handshake_timeout;
        self
    }

    pub async fn start_listening(&mut self, addr: &str) {
        let listener = match TcpListener::bind(addr).await {
            Ok(listener) => listener,
            Err(e) => {
                error!("Failed to bind to address {}: {}", addr, e);
                return;
            }
        };

        self.serve(listener).await;
    }

    /// Runs the accept loop. The loop never awaits a handshake: every accepted connection reads
    /// its handshake in a dedicated task bounded by `handshake_timeout`, so a stalled peer cannot
    /// block other neighbors from connecting.
    pub(crate) async fn serve(&self, listener: TcpListener) {
        let local_addr = listener.local_addr().ok();

        loop {
            let (stream, peer_addr) = match listener.accept().await {
                Ok((stream, peer_addr)) => {
                    info!("Connection accepted from {:?}.", peer_addr);
                    (stream, peer_addr)
                }
                Err(e) => {
                    error!("Failed to accept TCP connection: {}", e);
                    continue;
                }
            };

            let inbound = InboundConnection {
                config: self.config.clone(),
                processors: self.processors.clone(),
                reporter: self.reporter.clone(),
                handshake_timeout: self.handshake_timeout,
                local_addr,
                peer_addr,
            };
            tokio::spawn(inbound.run(stream));
        }
    }
}

/// An accepted TCP connection whose scoped handshake has not been read yet.
struct InboundConnection {
    config: LocalConfig,
    processors: ProcessorHandle,
    reporter: ControllerReporterHandle,
    handshake_timeout: Duration,
    local_addr: Option<SocketAddr>,
    peer_addr: SocketAddr,
}

impl InboundConnection {
    async fn run(self, mut stream: TcpStream) {
        let peer_addr = self.peer_addr;
        let mut handshake_buf = [0u8; TransportScope::ENCODED_LEN];

        match timeout(
            self.handshake_timeout,
            stream.read_exact(&mut handshake_buf),
        )
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                error!(%peer_addr, error = %e, "Failed to read scoped transport handshake.");
                return;
            }
            Err(_) => {
                warn!(
                    %peer_addr,
                    timeout_ms = self.handshake_timeout.as_millis() as u64,
                    "Timed out waiting for the scoped transport handshake; closing connection."
                );
                return;
            }
        }

        let Some((remote_node_id, scope)) = TransportScope::decode_handshake(&handshake_buf) else {
            warn!(%peer_addr, "Failed to decode scoped transport handshake.");
            return;
        };

        info!(
            "Incoming {:?} transport connection from node {}...",
            scope, remote_node_id
        );

        if let Err(e) = configure_scoped_tcp_stream(&stream, scope, &self.config, remote_node_id) {
            error!(
                remote_node_id,
                ?scope,
                error = %e,
                "Rejecting inbound transport connection: socket configuration failed."
            );
            return;
        }

        // handles an inbound connection from a new client
        let network_interface = NetworkInterfaceHandle::new(
            self.config.clone(),
            NetworkStream::Tcp(stream),
            self.processors.clone(),
            self.reporter,
            remote_node_id,
            scope,
        )
        .await;

        // creates the scheduler handle
        let scheduler = SchedulerHandle::new(self.config, network_interface);

        // adds the scheduler to send packets to the new node
        if let Err(e) = self.processors.add_node(remote_node_id, scope, scheduler) {
            error!(
                "Failed to add node {} with address {:?}: {}",
                remote_node_id, self.local_addr, e
            );
            return;
        }

        info!("Connected to node {} with TCP {:?}.", remote_node_id, scope);
    }
}

/// Applies per-scope socket options to a connected (client) or accepted (server) TCP stream.
///
/// Every stream gets `TCP_NODELAY`. `Control` streams are marked DSCP CS6. `Default` streams get
/// the TCP edge tuning (congestion control, `TCP_NOTSENT_LOWAT`, `SO_SNDBUF`) when TBP is enabled.
pub fn configure_scoped_tcp_stream(
    stream: &TcpStream,
    scope: TransportScope,
    config: &LocalConfig,
    remote_node_id: NodeId,
) -> io::Result<()> {
    match scope {
        TransportScope::Control => configure_control_tcp_stream(stream, remote_node_id),
        TransportScope::Default if config.tbp_enabled() => {
            set_nodelay_or_warn(stream, remote_node_id);
            configure_data_tcp_stream(stream, &config.tcp_edge_tuning, remote_node_id)
        }
        TransportScope::Default | TransportScope::Tree(_) => {
            set_nodelay_or_warn(stream, remote_node_id);
            Ok(())
        }
    }
}

fn set_nodelay_or_warn(stream: &TcpStream, remote_node_id: NodeId) {
    // disables Nagle's algorithm to reduce extra latency in the outer TCP
    if let Err(e) = stream.set_nodelay(true) {
        warn!(remote_node_id, error = %e, "Failed to set TCP_NODELAY.");
    }
}

/// Sets `TCP_NODELAY` and `IP_TOS = 0xC0` (DSCP CS6) on a `Control` socket.
pub fn configure_control_tcp_stream(stream: &TcpStream, remote_node_id: NodeId) -> io::Result<()> {
    stream.set_nodelay(true)?;

    match stream.local_addr()? {
        SocketAddr::V4(_) => SockRef::from(stream).set_tos_v4(CONTROL_SOCKET_TOS)?,
        SocketAddr::V6(_) => {
            warn!(
                remote_node_id,
                "Control socket uses IPv6; IP_TOS (DSCP CS6) marking is skipped."
            );
            return Ok(());
        }
    }

    debug!(
        remote_node_id,
        tos = CONTROL_SOCKET_TOS,
        "Configured control TCP socket (TCP_NODELAY, DSCP CS6)."
    );
    Ok(())
}

/// Applies `TcpEdgeTuningConfig` to a shared `Default`-scope data socket (Linux).
///
/// Sets `TCP_CONGESTION` and verifies it by reading it back; a mismatch is a hard error when
/// `require_congestion_control` is set and a warning otherwise. Then applies `TCP_NOTSENT_LOWAT`
/// and the optional `SO_SNDBUF` ceiling.
#[cfg(target_os = "linux")]
pub fn configure_data_tcp_stream(
    stream: &TcpStream,
    tuning: &TcpEdgeTuningConfig,
    remote_node_id: NodeId,
) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    let fd = stream.as_raw_fd();
    let peer = format!("data TCP socket to node {remote_node_id}");

    if let Some(actual) = linux_sockopt::apply_congestion_control(fd, tuning, &peer)? {
        info!(
            remote_node_id,
            congestion_control = %actual,
            "Verified data TCP congestion control."
        );
    }

    if tuning.notsent_lowat_bytes > 0 {
        let lowat = libc::c_int::try_from(tuning.notsent_lowat_bytes).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "tcp_edge_tuning.notsent_lowat_bytes exceeds i32::MAX",
            )
        })?;
        linux_sockopt::set_int(fd, libc::IPPROTO_TCP, libc::TCP_NOTSENT_LOWAT, lowat)?;
    }

    if let Some(sndbuf_bytes) = tuning.sndbuf_bytes {
        let sndbuf = libc::c_int::try_from(sndbuf_bytes).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "tcp_edge_tuning.sndbuf_bytes exceeds i32::MAX",
            )
        })?;
        linux_sockopt::set_int(fd, libc::SOL_SOCKET, libc::SO_SNDBUF, sndbuf)?;
        // the kernel doubles the request and clamps it to net.core.wmem_max
        let effective = linux_sockopt::get_int(fd, libc::SOL_SOCKET, libc::SO_SNDBUF)?;
        info!(
            remote_node_id,
            requested_sndbuf_bytes = sndbuf_bytes,
            effective_sndbuf_bytes = effective,
            "Applied data TCP send buffer ceiling."
        );
    }

    debug!(
        remote_node_id,
        notsent_lowat_bytes = tuning.notsent_lowat_bytes,
        "Configured data TCP socket."
    );
    Ok(())
}

/// Startup fail-fast check: when TBP requires a congestion control, verifies once on a probe
/// socket that it can be set and read back (Linux only), so a missing `tcp_bbr` module stops
/// the node at startup instead of on the first data connection.
#[cfg(target_os = "linux")]
pub fn verify_required_congestion_control(tuning: &TcpEdgeTuningConfig) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    if !tuning.require_congestion_control || tuning.requested_congestion_control().is_none() {
        return Ok(());
    }

    let probe = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    if let Some(actual) =
        linux_sockopt::apply_congestion_control(probe.as_raw_fd(), tuning, "startup probe socket")?
    {
        info!(congestion_control = %actual, "Required TCP congestion control is available.");
    }
    Ok(())
}

/// The required congestion control can only be verified on Linux.
#[cfg(not(target_os = "linux"))]
pub fn verify_required_congestion_control(_tuning: &TcpEdgeTuningConfig) -> io::Result<()> {
    Ok(())
}

/// TCP edge tuning relies on Linux-only socket options; other platforms keep their defaults.
#[cfg(not(target_os = "linux"))]
pub fn configure_data_tcp_stream(
    _stream: &TcpStream,
    _tuning: &TcpEdgeTuningConfig,
    _remote_node_id: NodeId,
) -> io::Result<()> {
    static WARN_ONCE: std::sync::Once = std::sync::Once::new();
    WARN_ONCE.call_once(|| {
        warn!(
            "TCP edge tuning (TCP_CONGESTION, TCP_NOTSENT_LOWAT, SO_SNDBUF) is only applied on \
             Linux; data sockets keep the platform defaults."
        );
    });
    Ok(())
}

#[cfg(target_os = "linux")]
mod linux_sockopt {
    use std::io;
    use std::os::fd::RawFd;

    use tracing::warn;

    use crate::node::config::TcpEdgeTuningConfig;

    /// Kernel `TCP_CA_NAME_MAX`, including the trailing NUL.
    const TCP_CA_NAME_MAX: usize = 16;

    pub(super) fn set_tcp_congestion(fd: RawFd, name: &str) -> io::Result<()> {
        // SAFETY: `fd` is an open socket borrowed from a live `TcpStream`, and `name` stays valid
        // for the duration of the call; the kernel copies at most `optlen` bytes.
        let rc = unsafe {
            libc::setsockopt(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_CONGESTION,
                name.as_ptr().cast::<libc::c_void>(),
                name.len() as libc::socklen_t,
            )
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    pub(super) fn tcp_congestion(fd: RawFd) -> io::Result<String> {
        let mut buf = [0u8; TCP_CA_NAME_MAX];
        let mut len = buf.len() as libc::socklen_t;
        // SAFETY: `buf` is writable for `len` bytes and `len` points to a valid `socklen_t`.
        let rc = unsafe {
            libc::getsockopt(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_CONGESTION,
                buf.as_mut_ptr().cast::<libc::c_void>(),
                &mut len,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        let name = &buf[..(len as usize).min(buf.len())];
        let end = name.iter().position(|&b| b == 0).unwrap_or(name.len());
        Ok(String::from_utf8_lossy(&name[..end]).into_owned())
    }

    /// Sets the requested congestion control and verifies it by reading it back. Returns the
    /// verified name, or `None` when no congestion control is requested. A mismatch is an error
    /// when `require_congestion_control` is set and a warning otherwise.
    pub(super) fn apply_congestion_control(
        fd: RawFd,
        tuning: &TcpEdgeTuningConfig,
        context: &str,
    ) -> io::Result<Option<String>> {
        let Some(requested) = tuning.requested_congestion_control() else {
            return Ok(None);
        };

        let set_result = set_tcp_congestion(fd, requested);
        let verified = tcp_congestion(fd);
        if let Ok(actual) = &verified
            && actual == requested
        {
            return Ok(Some(actual.clone()));
        }

        let actual = match &verified {
            Ok(actual) => actual.clone(),
            Err(e) => format!("<unreadable: {e}>"),
        };
        let set_detail = match &set_result {
            Ok(()) => "setsockopt succeeded".to_string(),
            Err(e) => format!("setsockopt failed: {e}"),
        };
        if tuning.require_congestion_control {
            return Err(io::Error::other(format!(
                "{context} uses TCP congestion control {actual:?} instead of the required \
                 {requested:?} ({set_detail}); load it (e.g. `modprobe tcp_{requested}`), allow \
                 it in net.ipv4.tcp_allowed_congestion_control, or set \
                 tcp_edge_tuning.require_congestion_control = false"
            )));
        }
        warn!(
            context,
            requested,
            actual = %actual,
            detail = %set_detail,
            "TCP congestion control mismatch; continuing because require_congestion_control is \
             false."
        );
        Ok(None)
    }

    pub(super) fn get_int(fd: RawFd, level: libc::c_int, name: libc::c_int) -> io::Result<i32> {
        let mut value: libc::c_int = 0;
        let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: `value` is writable for `len` bytes and `len` points to a valid `socklen_t`.
        let rc = unsafe {
            libc::getsockopt(
                fd,
                level,
                name,
                (&mut value as *mut libc::c_int).cast::<libc::c_void>(),
                &mut len,
            )
        };
        if rc == 0 {
            Ok(value)
        } else {
            Err(io::Error::last_os_error())
        }
    }

    pub(super) fn set_int(
        fd: RawFd,
        level: libc::c_int,
        name: libc::c_int,
        value: libc::c_int,
    ) -> io::Result<()> {
        // SAFETY: `value` is a live `c_int` and `optlen` matches its size.
        let rc = unsafe {
            libc::setsockopt(
                fd,
                level,
                name,
                (&value as *const libc::c_int).cast::<libc::c_void>(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
}

pub struct TcpClient {
    pub config: LocalConfig,
    pub retry: TcpConnectRetry,
}

impl TcpClient {
    pub fn new(config: LocalConfig) -> Self {
        Self {
            retry: config.tcp_connect_retry,
            config,
        }
    }

    /// Connects to a neighbor and sends the scoped handshake.
    ///
    /// Gives up with an error after `retry.max_attempts` attempts. Socket configuration errors
    /// (e.g. a required congestion control that is unavailable) fail immediately.
    pub async fn connect(
        &self,
        remote_node_id: NodeId,
        remote_addr: &str,
        scope: TransportScope,
    ) -> io::Result<TcpStream> {
        let retry = self.retry;
        let max_attempts = retry.max_attempts.max(1);
        let mut delay = retry.initial_backoff.min(retry.max_backoff);
        let mut last_error = io::Error::other("no connection attempt was made");

        for attempt in 1..=max_attempts {
            match timeout(retry.connect_timeout, TcpStream::connect(remote_addr)).await {
                Ok(Ok(mut stream)) => {
                    configure_scoped_tcp_stream(&stream, scope, &self.config, remote_node_id)?;

                    match stream
                        .write_all(&scope.encode_handshake(self.config.node_id))
                        .await
                    {
                        Ok(()) => {
                            info!("Connected to node {} with TCP {:?}.", remote_node_id, scope);
                            return Ok(stream);
                        }
                        Err(e) => {
                            warn!(
                                remote_node_id,
                                remote_addr,
                                ?scope,
                                attempt,
                                error = %e,
                                "Failed to send the scoped transport handshake."
                            );
                            last_error = e;
                        }
                    }
                }
                Ok(Err(e)) => {
                    warn!(
                        "Failed to connect to node address {} with error: {} (attempt {}/{}).",
                        remote_addr, e, attempt, max_attempts
                    );
                    last_error = e;
                }
                Err(_) => {
                    warn!(
                        "Timed out connecting to node address {} after {:?} (attempt {}/{}).",
                        remote_addr, retry.connect_timeout, attempt, max_attempts
                    );
                    last_error = io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("connect timed out after {:?}", retry.connect_timeout),
                    );
                }
            }

            if attempt < max_attempts {
                debug!(remote_node_id, ?scope, ?delay, "Retrying TCP connection.");
                tokio::time::sleep(delay).await;
                delay = retry.next_backoff(delay);
            }
        }

        error!(
            remote_node_id,
            remote_addr,
            ?scope,
            max_attempts,
            error = %last_error,
            "Maximum retry reached for establishing a TCP connection."
        );
        Err(io::Error::new(
            last_error.kind(),
            format!(
                "failed to connect to node {remote_node_id} at {remote_addr} ({scope:?}) after \
                 {max_attempts} attempts: {last_error}"
            ),
        ))
    }
}

pub struct TcpReader {
    stream: OwnedReadHalf,
    processors: ProcessorHandle,
    local_node_id: usize,
    reporter: Option<ControllerReporterHandle>,
    active_probes: AHashMap<u64, ProbeState>,
    /// Edge transport writing to the same socket; closed when the reader stops.
    edge: Option<EdgeTransportHandle>,
    /// TBP dispatch of a shared data or control socket; `None` keeps the legacy path.
    tbp: Option<TbpReaderPath>,
}

/// TBP role of a reader: the shared `Default` data socket or the `Control` socket.
enum TbpReaderPath {
    Data(Box<TbpDataReader>),
    Control(Box<TbpControlReader>),
}

/// Tracks an in-flight bandwidth probe on the receive side.
struct ProbeState {
    first_arrival: Instant,
    bytes_received: usize,
}

/// Probe payload layout (17-byte header inside TCP payload):
///   [0]       flags  (0x00 = data, 0x01 = last packet)
///   [1..9]    probe_id       (u64 BE)
///   [9..17]   sender_node_id (u64 BE)
///   [17..]    padding
const PROBE_HEADER_LEN: usize = 17;

impl TcpReader {
    pub fn new(
        stream: OwnedReadHalf,
        processors: ProcessorHandle,
        local_node_id: usize,
        reporter: Option<ControllerReporterHandle>,
    ) -> Self {
        Self {
            stream,
            processors,
            local_node_id,
            reporter,
            active_probes: AHashMap::new(),
            edge: None,
            tbp: None,
        }
    }

    /// Closes `edge` once this reader stops (peer close or socket error).
    pub fn with_edge(mut self, edge: EdgeTransportHandle) -> Self {
        self.edge = Some(edge);
        self
    }

    /// Dispatches frames through the TBP data path (`Default` scope) or control path (`Control`
    /// scope). Other scopes keep the legacy path.
    pub fn with_tbp(
        mut self,
        ctx: Arc<TbpNodeContext>,
        scope: TransportScope,
        remote_node_id: NodeId,
    ) -> Self {
        let processors = self.processors.clone();
        self.tbp = match scope {
            TransportScope::Default => Some(TbpReaderPath::Data(Box::new(TbpDataReader::new(
                ctx,
                processors,
                remote_node_id,
            )))),
            TransportScope::Control => Some(TbpReaderPath::Control(Box::new(
                TbpControlReader::new(ctx, processors, remote_node_id),
            ))),
            TransportScope::Tree(_) => None,
        };
        self
    }

    pub async fn run(mut self) {
        loop {
            match framing::read_packet(&mut self.stream).await {
                Ok(packet) => {
                    if packet.flow_id == PROBE_FLOW_ID {
                        self.handle_probe(packet);
                        continue;
                    }
                    match &mut self.tbp {
                        Some(TbpReaderPath::Data(data)) => data.on_packet(packet).await,
                        Some(TbpReaderPath::Control(control)) => control.on_packet(packet).await,
                        None => self.processors.process_packet(packet).await,
                    }
                }
                Err(error) => {
                    if error.kind() == std::io::ErrorKind::UnexpectedEof {
                        debug!(error = %error, "TCP packet reader reached EOF");
                    } else {
                        warn!(error = %error, "TCP packet reader stopped");
                    }
                    break;
                }
            }
        }

        if let Some(edge) = &self.edge {
            edge.close();
        }
    }

    fn handle_probe(&mut self, packet: Packet) {
        let payload = match packet.tcp_payload() {
            Some(p) if p.len() >= PROBE_HEADER_LEN => p,
            _ => return,
        };

        let flags = payload[0];
        let probe_id = u64::from_be_bytes(payload[1..9].try_into().unwrap());
        let sender_node_id = u64::from_be_bytes(payload[9..17].try_into().unwrap()) as usize;

        let state = self
            .active_probes
            .entry(probe_id)
            .or_insert_with(|| ProbeState {
                first_arrival: Instant::now(),
                bytes_received: 0,
            });
        state.bytes_received += packet.packet_size;

        if flags == 0x01 {
            let elapsed = state.first_arrival.elapsed();
            let bandwidth_mbps = if elapsed.as_nanos() > 0 {
                (state.bytes_received as f64 * 8.0) / elapsed.as_secs_f64() / 1_000_000.0
            } else {
                0.0
            };

            info!(
                "Probe {} from node {}: {} bytes in {:.3} ms = {:.2} Mbps",
                probe_id,
                sender_node_id,
                state.bytes_received,
                elapsed.as_secs_f64() * 1000.0,
                bandwidth_mbps,
            );

            if let Some(reporter) = &self.reporter {
                reporter.send_probe_result(
                    probe_id,
                    sender_node_id,
                    self.local_node_id,
                    bandwidth_mbps,
                );
            }

            self.active_probes.remove(&probe_id);
        }
    }
}

pub struct TcpWriter {
    stream: OwnedWriteHalf,
}

impl TcpWriter {
    pub fn new(stream: OwnedWriteHalf) -> Self {
        Self { stream }
    }

    /// Writes multiple packets to the TCP network stream.
    pub async fn write_packets(&mut self, packets: Vec<Packet>) -> Result<()> {
        framing::write_packets(&mut self.stream, &packets).await
    }
}

#[cfg(test)]
mod tests {
    use tokio::net::{TcpListener, TcpStream};

    use super::*;
    use crate::node::config::{TCP_CONNECT_MAX_BACKOFF, TCP_CONNECT_MAX_RETRY};
    use crate::node::controller::interface::ControllerInterfaceHandle;
    use crate::node::network::scope::ScopedNode;

    fn test_config(node_id: NodeId) -> LocalConfig {
        LocalConfig {
            node_id,
            num_packet_processors: 1,
            channel_capacity: 8,
            ..Default::default()
        }
    }

    fn test_server(config: LocalConfig, processors: ProcessorHandle) -> TcpServer {
        let (controller, _northbridge) = ControllerInterfaceHandle::test_handle();
        let reporter = ControllerReporterHandle::new(controller, 3600);
        TcpServer::new(config, processors, reporter)
    }

    async fn wait_until_registered(
        processors: &ProcessorHandle,
        remote_node_id: NodeId,
        scope: TransportScope,
        within: Duration,
    ) -> bool {
        timeout(within, async {
            while !processors
                .transport_registry()
                .is_registered(remote_node_id, scope)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .is_ok()
    }

    async fn connected_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test listener");
        let addr = listener.local_addr().expect("listener address");
        let (connected, accepted) = tokio::join!(TcpStream::connect(addr), listener.accept());
        let (accepted, _) = accepted.expect("accept test connection");
        (connected.expect("connect test client"), accepted)
    }

    #[tokio::test]
    async fn stalled_handshake_does_not_block_accepting_the_next_connection() {
        const HANDSHAKE_TIMEOUT_FOR_TEST: Duration = Duration::from_millis(800);

        let processors = ProcessorHandle::new(test_config(1));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind server listener");
        let addr = listener.local_addr().expect("server address");
        let server = test_server(test_config(1), processors.clone())
            .with_handshake_timeout(HANDSHAKE_TIMEOUT_FOR_TEST);
        let server_task = tokio::spawn(async move { server.serve(listener).await });

        // a peer that connects first but never sends its handshake
        let mut stalled = TcpStream::connect(addr)
            .await
            .expect("connect stalled peer");
        // a well-behaved peer that connects afterwards
        let mut good = TcpStream::connect(addr).await.expect("connect good peer");
        good.write_all(&TransportScope::Default.encode_handshake(7))
            .await
            .expect("send good handshake");

        assert!(
            wait_until_registered(
                &processors,
                7,
                TransportScope::Default,
                Duration::from_millis(600)
            )
            .await,
            "a stalled handshake must not delay registering the next connection"
        );
        let mut probe = [0u8; 1];
        assert!(
            matches!(stalled.try_read(&mut probe), Err(ref e) if e.kind() == io::ErrorKind::WouldBlock),
            "the stalled connection should still be pending while the good one is registered"
        );

        // the stalled connection is closed once its handshake times out
        let read = timeout(Duration::from_secs(1), stalled.read(&mut probe))
            .await
            .expect("stalled connection should be closed after the handshake timeout");
        assert!(matches!(read, Ok(0) | Err(_)), "expected EOF, got {read:?}");
        assert_eq!(
            processors.transport_registry().registered_scopes(),
            vec![ScopedNode::new(7, TransportScope::Default)]
        );

        server_task.abort();
    }

    #[tokio::test]
    async fn control_sockets_are_marked_cs6_on_client_and_server() {
        let processors = ProcessorHandle::new(test_config(2));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind server listener");
        let addr = listener.local_addr().expect("server address");
        let server = test_server(test_config(2), processors.clone());
        let server_task = tokio::spawn(async move { server.serve(listener).await });

        let client = TcpClient::new(test_config(1));
        let stream = client
            .connect(2, &addr.to_string(), TransportScope::Control)
            .await
            .expect("connect control socket");
        let client_sock = SockRef::from(&stream);
        assert_eq!(
            client_sock.tos_v4().expect("client IP_TOS"),
            CONTROL_SOCKET_TOS
        );
        assert!(client_sock.tcp_nodelay().expect("client TCP_NODELAY"));
        assert!(
            wait_until_registered(
                &processors,
                1,
                TransportScope::Control,
                Duration::from_secs(1)
            )
            .await,
            "the server should register the inbound control transport"
        );
        server_task.abort();

        // the accept path applies the same configuration after decoding a Control handshake
        let (_client, accepted) = connected_pair().await;
        configure_scoped_tcp_stream(&accepted, TransportScope::Control, &test_config(2), 1)
            .expect("configure accepted control socket");
        let server_sock = SockRef::from(&accepted);
        assert_eq!(
            server_sock.tos_v4().expect("server IP_TOS"),
            CONTROL_SOCKET_TOS
        );
        assert!(server_sock.tcp_nodelay().expect("server TCP_NODELAY"));

        // data sockets are not marked
        let (_client, accepted) = connected_pair().await;
        configure_scoped_tcp_stream(&accepted, TransportScope::Default, &test_config(2), 1)
            .expect("configure accepted data socket");
        assert_ne!(
            SockRef::from(&accepted).tos_v4().expect("data IP_TOS"),
            CONTROL_SOCKET_TOS
        );
    }

    #[cfg(not(target_os = "linux"))]
    #[tokio::test]
    async fn configure_data_tcp_stream_is_a_noop_off_linux() {
        let (client, _server) = connected_pair().await;
        configure_data_tcp_stream(&client, &TcpEdgeTuningConfig::default(), 2)
            .expect("edge tuning is a no-op off Linux");

        let unavailable = TcpEdgeTuningConfig {
            congestion_control: Some("nextmini-missing".to_string()),
            require_congestion_control: true,
            ..Default::default()
        };
        configure_data_tcp_stream(&client, &unavailable, 2)
            .expect("edge tuning never fails off Linux");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn configure_data_tcp_stream_reads_back_congestion_control() {
        use std::os::fd::AsRawFd;

        let (client, _server) = connected_pair().await;
        let tuning = TcpEdgeTuningConfig {
            congestion_control: Some("reno".to_string()),
            require_congestion_control: true,
            notsent_lowat_bytes: 16_576,
            sndbuf_bytes: Some(64 * 1024),
            include_tcp_excess_inflight: false,
        };
        configure_data_tcp_stream(&client, &tuning, 2).expect("reno is always available");

        assert_eq!(
            linux_sockopt::tcp_congestion(client.as_raw_fd()).expect("read TCP_CONGESTION"),
            "reno"
        );
        let sock = SockRef::from(&client);
        assert_eq!(
            sock.tcp_notsent_lowat().expect("read TCP_NOTSENT_LOWAT"),
            16_576
        );
        assert!(sock.send_buffer_size().expect("read SO_SNDBUF") >= 64 * 1024);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn configure_data_tcp_stream_enforces_required_congestion_control() {
        let (client, _server) = connected_pair().await;
        let unavailable = TcpEdgeTuningConfig {
            congestion_control: Some("nextmini-missing".to_string()),
            require_congestion_control: true,
            ..Default::default()
        };
        let err = configure_data_tcp_stream(&client, &unavailable, 2)
            .expect_err("an unavailable required congestion control must fail");
        assert!(
            err.to_string().contains("modprobe"),
            "unexpected error: {err}"
        );

        let relaxed = TcpEdgeTuningConfig {
            require_congestion_control: false,
            ..unavailable
        };
        configure_data_tcp_stream(&client, &relaxed, 2)
            .expect("a mismatch only warns when not required");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn configure_data_tcp_stream_verifies_bbr_when_available() {
        use std::os::fd::AsRawFd;

        let (client, _server) = connected_pair().await;
        if linux_sockopt::set_tcp_congestion(client.as_raw_fd(), "bbr").is_err() {
            // tcp_bbr is not loaded or not allowed for this user; nothing to verify
            return;
        }
        configure_data_tcp_stream(&client, &TcpEdgeTuningConfig::default(), 2)
            .expect("bbr is available");
        assert_eq!(
            linux_sockopt::tcp_congestion(client.as_raw_fd()).expect("read TCP_CONGESTION"),
            "bbr"
        );
    }

    #[tokio::test]
    async fn tcp_client_gives_up_after_bounded_retries() {
        // reserves a port and closes it so that every attempt is refused
        let addr = {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind placeholder listener");
            listener.local_addr().expect("placeholder address")
        };
        let client = TcpClient {
            config: test_config(1),
            retry: TcpConnectRetry {
                max_attempts: 3,
                initial_backoff: Duration::from_millis(10),
                max_backoff: Duration::from_millis(20),
                connect_timeout: Duration::from_millis(200),
            },
        };

        let err = timeout(
            Duration::from_secs(2),
            client.connect(2, &addr.to_string(), TransportScope::Default),
        )
        .await
        .expect("connect must give up instead of retrying forever")
        .expect_err("connecting to a closed port must fail");
        assert!(
            err.to_string().contains("after 3 attempts"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn connect_backoff_starts_short_and_is_capped_at_five_seconds() {
        let retry = TcpConnectRetry::default();
        assert_eq!(retry.max_attempts, TCP_CONNECT_MAX_RETRY);

        let mut delay = retry.initial_backoff;
        let mut schedule = Vec::with_capacity(TCP_CONNECT_MAX_RETRY);
        for _ in 0..TCP_CONNECT_MAX_RETRY {
            schedule.push(delay);
            delay = retry.next_backoff(delay);
        }

        assert_eq!(schedule[0], Duration::from_millis(100));
        assert_eq!(schedule[1], Duration::from_millis(200));
        assert!(schedule.windows(2).all(|pair| pair[0] <= pair[1]));
        assert!(
            schedule
                .iter()
                .all(|delay| *delay <= TCP_CONNECT_MAX_BACKOFF)
        );
        assert_eq!(schedule.last().copied(), Some(TCP_CONNECT_MAX_BACKOFF));
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn startup_congestion_control_probe_is_a_noop_off_linux() {
        let unavailable = TcpEdgeTuningConfig {
            congestion_control: Some("nextmini-missing".to_string()),
            require_congestion_control: true,
            ..Default::default()
        };
        verify_required_congestion_control(&unavailable).expect("no-op off Linux");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn startup_congestion_control_probe_fails_fast_on_linux() {
        let reno = TcpEdgeTuningConfig {
            congestion_control: Some("reno".to_string()),
            ..Default::default()
        };
        verify_required_congestion_control(&reno).expect("reno is always available");

        let unavailable = TcpEdgeTuningConfig {
            congestion_control: Some("nextmini-missing".to_string()),
            require_congestion_control: true,
            ..Default::default()
        };
        let err = verify_required_congestion_control(&unavailable)
            .expect_err("an unavailable required congestion control must fail at startup");
        assert!(
            err.to_string().contains("modprobe"),
            "unexpected error: {err}"
        );

        let relaxed = TcpEdgeTuningConfig {
            require_congestion_control: false,
            ..unavailable
        };
        verify_required_congestion_control(&relaxed).expect("only required controls are probed");
    }

    async fn assert_reader_stops_after(input: &[u8]) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test listener");
        let addr = listener.local_addr().expect("listener address");
        let client = tokio::spawn(TcpStream::connect(addr));
        let (server, _) = listener.accept().await.expect("accept test connection");
        let mut client = client
            .await
            .expect("client task should finish")
            .expect("connect test client");
        client.write_all(input).await.expect("write test input");
        client.shutdown().await.expect("close test client");

        let (reader, _writer) = server.into_split();
        let reader = TcpReader::new(reader, ProcessorHandle::new(Default::default()), 1, None);

        timeout(Duration::from_secs(1), reader.run())
            .await
            .expect("reader loop should stop after framing error");
    }

    #[tokio::test]
    async fn tcp_reader_stops_on_oversized_short_and_eof_frames() {
        assert_reader_stops_after(&u32::MAX.to_be_bytes()).await;

        let mut short_frame = (20u32).to_be_bytes().to_vec();
        short_frame.extend_from_slice(&[0u8; 5]);
        assert_reader_stops_after(&short_frame).await;

        assert_reader_stops_after(&[]).await;
    }
}
