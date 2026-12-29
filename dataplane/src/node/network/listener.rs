use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout_at};
use tracing::{error, info, warn};

use super::interface::{LinkPeer, NetworkInterfaceHandle, NetworkStream};
use super::scope::TransportScope;
use super::tbp::TbpNodeContext;
use crate::node::config::LocalConfig;
use crate::node::controller::reporter::ControllerReporterHandle;
use crate::node::processor::ProcessorHandle;
use crate::node::scheduler::sched::SchedulerHandle;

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

/// Each listening socket has its own budget. Further peers wait for a free slot,
/// because they do not dial again. The deadline frees the slots of silent peers.
#[derive(Default)]
pub(super) struct Handshakes(JoinSet<()>);

impl Handshakes {
    pub(super) async fn spawn(
        &mut self,
        peer: SocketAddr,
        handshake: impl Future<Output = io::Result<()>> + Send + 'static,
    ) {
        loop {
            let finished = if self.0.len() < MAX_PENDING_HANDSHAKES {
                self.0.try_join_next()
            } else {
                self.0.join_next().await
            };
            match finished {
                Some(Ok(())) => {}
                Some(Err(error)) => error!(%error, "Handshake task failed"),
                None => break,
            }
        }

        let deadline = Instant::now() + HANDSHAKE_TIMEOUT;
        self.0.spawn(async move {
            match timeout_at(deadline, handshake).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => warn!(%peer, %error, "Incoming handshake failed"),
                Err(_) => warn!(%peer, "Incoming handshake timed out"),
            }
        });
    }
}

pub(super) async fn serve_tcp<F>(listener: TcpListener, handshake: impl Fn(TcpStream) -> F)
where
    F: Future<Output = io::Result<()>> + Send + 'static,
{
    let mut pending = Handshakes::default();
    loop {
        let (stream, peer) = match listener.accept().await {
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
        pending.spawn(peer, handshake(stream)).await;
    }
}

pub(super) struct IncomingLinks {
    pub(super) config: LocalConfig,
    pub(super) processors: ProcessorHandle,
    reporter: ControllerReporterHandle,
    tbp: Option<Arc<TbpNodeContext>>,
}

impl IncomingLinks {
    pub(super) fn new(
        config: LocalConfig,
        processors: ProcessorHandle,
        reporter: ControllerReporterHandle,
        tbp: Option<Arc<TbpNodeContext>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            config,
            processors,
            reporter,
            tbp,
        })
    }

    pub(super) async fn handshake<S: AsyncRead + AsyncWrite + Unpin>(
        self: Arc<Self>,
        mut stream: S,
        wrap: fn(S) -> NetworkStream,
        certified_node: Option<usize>,
    ) -> io::Result<()> {
        let mut buf = [0; TransportScope::ENCODED_LEN];
        stream.read_exact(&mut buf).await?;
        // Even an incompatible dialer should learn our version before the link closes.
        let scope = TransportScope::hello_scope(&buf).unwrap_or(TransportScope::Default);
        let tbp = match scope {
            TransportScope::TbpData | TransportScope::TbpControl => {
                // An answer would tell the dialer that this node takes part.
                let disabled = || io::Error::other("tree backpressure is disabled on this node");
                Some(self.tbp.as_ref().ok_or_else(disabled)?)
            }
            TransportScope::Default | TransportScope::Tree(_) => None,
        };
        stream
            .write_all(&scope.encode_handshake(self.config.node_id))
            .await?;
        let (remote_node_id, scope) =
            TransportScope::check_hello(&buf, certified_node.map(|id| (id, scope)))
                .ok_or(io::ErrorKind::InvalidData)?;
        if let Some(tbp) = tbp {
            let NetworkStream::Tcp(stream) = wrap(stream) else {
                return Err(io::Error::other("tree backpressure needs TCP links"));
            };
            tbp.attach(stream, remote_node_id, scope)?;
            info!(remote_node_id, ?scope, "Accepted incoming link");
            return Ok(());
        }

        let interface = NetworkInterfaceHandle::new(
            self.config.clone(),
            wrap(stream),
            self.processors.clone(),
            self.reporter.clone(),
            LinkPeer::Accepted(remote_node_id),
            scope,
        )
        .await;
        let scheduler = SchedulerHandle::new(self.config.clone(), interface);
        self.processors
            .add_node(remote_node_id, scope, scheduler)
            .map_err(|_| io::Error::other(format!("failed to add node {remote_node_id}")))?;
        info!(remote_node_id, ?scope, "Accepted incoming link");
        Ok(())
    }
}
