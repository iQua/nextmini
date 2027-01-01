use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use nextmini_messages::Protocol;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::OwnedPermit;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout_at};
use tracing::{error, info, warn};

use super::hello;
use super::interface::{LinkPeer, NetworkInterfaceHandle, NetworkStream};
use super::tcp_max::OPENING_VERSION;
use crate::node::config::LocalConfig;
use crate::node::connector::ConnectorMessage;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::links::Rule;
use crate::node::processor::ProcessorHandle;
use crate::node::scheduler::sched::SchedulerHandle;
use crate::node::transfer::{self, Opening};

pub(super) const MAX_PENDING_HANDSHAKES: usize = 64;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
/// `accept` fails at once while the process has no free file descriptor.
const ACCEPT_ERROR_PAUSE: Duration = Duration::from_millis(100);

pub(super) fn startup_failed(protocol: &str, addr: &str, error: impl std::fmt::Display) {
    error!("Failed to start {protocol} listener on {addr}: {error}");
    // The standalone node's task tracker treats a returning conductor as success.
    // The library is also embedded in Python and must never exit its host process.
    if option_env!("CARGO_BIN_NAME") == Some("nextmini") {
        std::process::exit(1);
    }
}

type Handoff = Option<(OwnedPermit<ConnectorMessage>, ConnectorMessage)>;

pub(super) async fn handoff(
    processors: &ProcessorHandle,
    msg: ConnectorMessage,
) -> io::Result<Handoff> {
    let permit = processors
        .connector_message_sender()
        .clone()
        .reserve_owned()
        .await
        .map_err(|_| io::ErrorKind::BrokenPipe)?;
    Ok(Some((permit, msg)))
}

/// Each listening socket has its own budget. Further peers wait for a free slot,
/// because they do not dial again. The deadline frees the slots of silent peers.
#[derive(Default)]
pub(super) struct Handshakes(JoinSet<Handoff>);

impl Handshakes {
    pub(super) async fn accept<T>(&mut self, next: impl Future<Output = T>) -> T {
        tokio::pin!(next);
        loop {
            tokio::select! {
                // Only after join_next has freed the slot may the relay start dialing.
                Some(done) = self.0.join_next() => match done {
                    Ok(Some((permit, message))) => { permit.send(message); }
                    Ok(None) => {}
                    Err(error) => error!(%error, "Handshake task failed"),
                },
                peer = &mut next, if self.0.len() < MAX_PENDING_HANDSHAKES => return peer,
            }
        }
    }

    pub(super) fn spawn(
        &mut self,
        peer: SocketAddr,
        handshake: impl Future<Output = io::Result<Handoff>> + Send + 'static,
    ) {
        let deadline = Instant::now() + HANDSHAKE_TIMEOUT;
        self.0.spawn(async move {
            match timeout_at(deadline, handshake).await {
                Ok(Ok(result)) => return result,
                Ok(Err(error)) => warn!(%peer, %error, "Incoming handshake failed"),
                Err(_) => warn!(%peer, "Incoming handshake timed out"),
            }
            None
        });
    }
}

pub(super) async fn serve_tcp<F>(listener: TcpListener, handshake: impl Fn(TcpStream) -> F)
where
    F: Future<Output = io::Result<Handoff>> + Send + 'static,
{
    let mut pending = Handshakes::default();
    loop {
        let (stream, peer) = match pending.accept(listener.accept()).await {
            Ok(connection) => connection,
            Err(error) => {
                error!(%error, "Failed to accept TCP connection");
                sleep(ACCEPT_ERROR_PAUSE).await;
                continue;
            }
        };
        if let Err(error) = stream.set_nodelay(true) {
            warn!(%peer, %error, "Failed to set TCP_NODELAY on accepted stream");
        }
        pending.spawn(peer, handshake(stream));
    }
}

pub(super) struct IncomingLinks {
    pub(super) config: LocalConfig,
    pub(super) processors: ProcessorHandle,
    reporter: ControllerReporterHandle,
}

impl IncomingLinks {
    pub(super) fn new(
        config: LocalConfig,
        processors: ProcessorHandle,
        reporter: ControllerReporterHandle,
    ) -> Arc<Self> {
        Arc::new(Self {
            config,
            processors,
            reporter,
        })
    }

    // After the first opening a connection only carries transfers.
    pub(super) async fn transfer(
        self: Arc<Self>,
        mut stream: s2n_quic::stream::BidirectionalStream,
    ) -> io::Result<Handoff> {
        let open = Opening::read(&mut stream, HANDSHAKE_TIMEOUT).await?;
        let msg = ConnectorMessage::InboundTransfer(
            open,
            NetworkStream::Quic(stream),
            tokio::runtime::Handle::current(),
        );
        handoff(&self.processors, msg).await
    }

    pub(super) async fn handshake<S: AsyncRead + AsyncWrite + Unpin>(
        self: Arc<Self>,
        mut stream: S,
        wrap: fn(S) -> NetworkStream,
        certified_node: Option<usize>,
    ) -> io::Result<Handoff> {
        let mut buf = [0; hello::LEN];
        stream.read_exact(&mut buf).await?;
        if buf[0] == OPENING_VERSION {
            let mut input = buf.as_slice().chain(&mut stream);
            let open = Opening::read(&mut input, HANDSHAKE_TIMEOUT).await?;
            let stream = wrap(stream);
            if let NetworkStream::Tcp(tcp) = &stream {
                transfer::arm(tcp)?;
            }
            let msg =
                ConnectorMessage::InboundTransfer(open, stream, tokio::runtime::Handle::current());
            return handoff(&self.processors, msg).await;
        }
        if self.config.protocol == Protocol::WireGuard {
            // A packet link over QUIC would replace the one that relays cannot read.
            return Err(io::Error::other("only transfers may use this port"));
        }
        // Even an incompatible dialer should learn our version before the link closes.
        stream
            .write_all(&hello::encode(self.config.node_id))
            .await?;
        let remote_node_id =
            hello::check(&buf, certified_node).ok_or(io::ErrorKind::InvalidData)?;

        let interface = NetworkInterfaceHandle::new(
            self.config.clone(),
            wrap(stream),
            self.processors.clone(),
            self.reporter.clone(),
            LinkPeer::Accepted(remote_node_id),
        )
        .await;
        let scheduler = SchedulerHandle::new(self.config.clone(), interface);
        self.processors
            .add_link(remote_node_id, scheduler, Rule::Replace)
            .await
            .map_err(|_| io::Error::other(format!("failed to add node {remote_node_id}")))?;
        info!(remote_node_id, "Accepted incoming link");
        Ok(None)
    }
}
