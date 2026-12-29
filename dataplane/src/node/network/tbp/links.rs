//! Opens, accepts and watches the two TCP connections of each pair of TBP neighbors.
//!
//! The controller names one dialer per pair: the node that registered later. Only that node's
//! watcher task dials, so the two ends never dial each other at the same time for long.

use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedReadHalf;
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, info, warn};

use nextmini_messages::lossless_session::MAX_LOSSLESS_FRAME_SIZE;

use super::{TbpControlReader, TbpDataReader, TbpNodeContext, sockets};
use crate::node::NodeId;
use crate::node::header::Header;
use crate::node::network::edge::{EdgeTransportHandle, spawn_edge_transport};
use crate::node::network::scope::TransportScope;
use crate::node::session::fast_path::TBP_LEN_BYTES;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const ANSWER_TIMEOUT: Duration = Duration::from_secs(5);
const REDIAL_DELAY: Duration = Duration::from_millis(100);
const REDIAL_DELAY_MAX: Duration = Duration::from_secs(2);

impl TbpNodeContext {
    /// Takes over a connection whose hello was accepted, replacing an older one to the same
    /// neighbor. Sessions notice a replaced data connection by its new edge ID.
    pub(in crate::node::network) fn attach(
        self: &Arc<Self>,
        stream: TcpStream,
        peer: NodeId,
        scope: TransportScope,
    ) -> io::Result<EdgeTransportHandle> {
        sockets::configure(&stream, scope, &self.config.tcp_edge_tuning, peer)?;
        let (stream, writer) = stream.into_split();
        let ctx = Arc::clone(self);
        Ok(spawn_edge_transport(
            writer,
            peer,
            scope,
            self.config.lossless_runtime_config.tbp.fifo_cap_symbols,
            Arc::clone(&self.edges),
            move |edge| {
                tokio::spawn(async move {
                    let error = ctx.read(stream, peer, scope).await;
                    if error.kind() == io::ErrorKind::UnexpectedEof {
                        debug!(peer, ?scope, "Tree backpressure link closed by its peer");
                    } else {
                        warn!(peer, ?scope, %error, "Tree backpressure reader stopped");
                    }
                    edge.abort();
                })
            },
        ))
    }

    async fn read(
        self: Arc<Self>,
        mut stream: OwnedReadHalf,
        peer: NodeId,
        scope: TransportScope,
    ) -> io::Error {
        if scope == TransportScope::TbpControl {
            let mut reader = TbpControlReader::new(self, peer);
            loop {
                match read_frame(&mut stream).await {
                    Ok(record) => reader.on_record(record),
                    Err(error) => return error,
                }
            }
        }
        let mut reader = TbpDataReader::new(self, peer);
        loop {
            match read_frame(&mut stream).await {
                Ok(frame) => reader.on_frame(frame).await,
                Err(error) => return error,
            }
        }
    }

    fn live_edge(&self, peer: NodeId, scope: TransportScope) -> Option<EdgeTransportHandle> {
        let edge = if scope == TransportScope::TbpControl {
            self.edges.control_edge(peer)
        } else {
            self.edges.data_edge(peer)
        };
        edge.filter(|edge| !edge.is_closed())
    }

    async fn connect(
        self: &Arc<Self>,
        peer: NodeId,
        addr: &str,
        scope: TransportScope,
    ) -> Result<EdgeTransportHandle, DialError> {
        if let Some(edge) = self.live_edge(peer, scope) {
            return Ok(edge);
        }
        let mut stream = timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
            .await
            .map_err(io::Error::from)??;
        stream
            .write_all(&scope.encode_handshake(self.config.node_id))
            .await?;
        timeout(ANSWER_TIMEOUT, scope.read_answer(&mut stream, peer))
            .await
            .map_err(io::Error::from)?
            .map_err(DialError::Refused)?;
        Ok(self.attach(stream, peer, scope)?)
    }

    /// Keeps both connections to `peer` up. Reports the end of the first attempt on `tried`.
    async fn watch(self: Arc<Self>, peer: NodeId, addr: String, tried: oneshot::Sender<()>) {
        let mut tried = Some(tried);
        let mut delay = REDIAL_DELAY;
        loop {
            let pair = async {
                // Control first: a data connection announces the neighbor to sessions.
                let control = self
                    .connect(peer, &addr, TransportScope::TbpControl)
                    .await?;
                let data = self.connect(peer, &addr, TransportScope::TbpData).await?;
                Ok((control, data))
            }
            .await;
            if let Some(tried) = tried.take() {
                let _ = tried.send(());
            }
            match pair {
                Ok((control, data)) => {
                    info!(peer, "Tree backpressure links to a neighbor are up");
                    delay = REDIAL_DELAY;
                    tokio::select! {
                        () = control.closed() => {}
                        () = data.closed() => {}
                    }
                    warn!(
                        peer,
                        "Lost a tree backpressure link to a neighbor, dialing it again"
                    );
                }
                Err(DialError::Refused(error)) => {
                    // A peer that changes its configuration restarts, and then dials this node.
                    warn!(
                        peer, %error,
                        "A neighbor refused tree backpressure links. Enable it on every node"
                    );
                    return;
                }
                Err(DialError::Failed(error)) => {
                    warn!(peer, %addr, %error, "Failed to dial a tree backpressure link");
                    delay = (delay * 2).min(REDIAL_DELAY_MAX);
                }
            }
            sleep(delay).await;
        }
    }
}

enum DialError {
    /// The peer was reached but closed the connection or gave a wrong hello.
    Refused(io::Error),
    Failed(io::Error),
}

impl From<io::Error> for DialError {
    fn from(error: io::Error) -> Self {
        Self::Failed(error)
    }
}

/// Reads `[u32 BE len][frame]` into its own allocation, length included, so that a relay can
/// forward it and a slice of it pins exactly one frame.
pub(super) async fn read_frame(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Bytes> {
    let mut prefix = [0; TBP_LEN_BYTES];
    stream.read_exact(&mut prefix).await?;
    let len = u32::from_be_bytes(prefix) as usize;
    if !(1..=Header::LEN + MAX_LOSSLESS_FRAME_SIZE).contains(&len) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let size = TBP_LEN_BYTES + len;
    let mut frame = Vec::with_capacity(size);
    frame.extend_from_slice(&prefix);
    while frame.len() < size {
        // reads into the spare capacity, never past this frame
        let missing = size - frame.len();
        if stream.read_buf(&mut (&mut frame).limit(missing)).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    Ok(frame.into())
}

/// The pairs this node dials. Dropping it stops the watcher tasks.
pub(crate) struct TbpDialer {
    ctx: Arc<TbpNodeContext>,
    watchers: HashMap<NodeId, AbortOnDropHandle<()>>,
}

impl TbpDialer {
    pub(crate) fn new(ctx: Arc<TbpNodeContext>) -> Self {
        Self {
            ctx,
            watchers: HashMap::new(),
        }
    }

    /// Makes this node the dialer of `peer`. Connections that are still up are kept. Returns
    /// after the first attempt, so that a healthy pair is up when the caller goes on.
    pub(crate) async fn dial(&mut self, peer: NodeId, addr: String) {
        // Stop the old watcher before the new one looks at the connections.
        self.watchers.remove(&peer);
        let (tried, first_attempt) = oneshot::channel();
        let watcher = tokio::spawn(Arc::clone(&self.ctx).watch(peer, addr, tried));
        self.watchers.insert(peer, AbortOnDropHandle::new(watcher));
        let _ = first_attempt.await;
    }

    /// `peer` registered later, so it dials this node from now on.
    pub(crate) fn leave_to(&mut self, peer: NodeId) {
        self.watchers.remove(&peer);
    }
}
