use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::stream::poll_fn;
use s2n_quic::provider::limits::Limits;
use s2n_quic::stream::{BidirectionalStream, ReceiveStream, SendStream};
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;
use tokio_util::io::StreamReader;

use super::Options;
use crate::node::network::{flow_stream, quic::StartResult, tcp_max};

pub(crate) const STREAMS: u64 = 512;
pub(crate) const WINDOW: u32 = 5 << 20;
// Received chunks of at most 64 KiB that wait for the reader of a QUIC stream.
const CHUNKS: usize = 8;
pub(crate) type Socket = (Box<dyn AsyncRead + Unpin + Send>, Writer);
type Dial = watch::Receiver<Option<flow_stream::FlowLink>>;

pub(crate) fn limits() -> StartResult<Limits> {
    // This listener also sends ordinary traffic. Transfers send only answers here.
    Ok(flow_stream::limits(WINDOW, 0, STREAMS)?.with_max_send_buffer_size(4 << 20)?)
}

// Leave a tenth for batched stream credit, plus the 66-byte opening
// and one unused byte. Allow for one roster and every record prefix.
pub(super) fn flight(block: u32) -> u64 {
    let block = u64::from(block);
    let roster = 12 + 4 * super::MAX_RECEIVERS as u64;
    let records = (u64::from(WINDOW) * 9 / 10 - 67 - roster) / (block + 12);
    (records * block).min(4 << 20)
}

#[derive(Clone)]
pub(crate) enum Link {
    Tcp(String),
    Quic(Dial),
}

pub(super) async fn connect(link: Link, opts: Options) -> io::Result<(Socket, Option<Handle>)> {
    match link {
        Link::Tcp(addr) => {
            let stream = timeout(opts.handshake, TcpStream::connect(addr)).await??;
            stream.set_nodelay(true)?;
            arm(&stream)?;
            Ok((tcp(stream), None))
        }
        Link::Quic(mut dial) => {
            timeout(flow_stream::OPEN_TIMEOUT, async {
                let mut link = dial
                    .wait_for(Option::is_some)
                    .await
                    .map_err(io::Error::other)?
                    .clone()
                    .unwrap();
                let runtime = link.runtime();
                Ok((
                    quic(link.stream().await?, Some(dial), &runtime),
                    Some(runtime),
                ))
            })
            .await?
        }
    }
}

pub(crate) fn arm(stream: &TcpStream) -> io::Result<()> {
    tcp_max::keep_alive(stream);
    SockRef::from(stream).set_linger(Some(Duration::ZERO))
}

pub(crate) fn tcp(stream: TcpStream) -> Socket {
    let (read, write) = stream.into_split();
    (Box::new(read), Writer::Tcp(Some(write)))
}

pub(crate) fn quic(stream: BidirectionalStream, dial: Option<Dial>, runtime: &Handle) -> Socket {
    let (read, write) = stream.split();
    (
        Box::new(pump(read, runtime)),
        Writer::Quic { write, _dial: dial },
    )
}

/// The connection's thread only passes on the chunks it has received. A reader
/// elsewhere would compete with it for the connection's lock, and a whole
/// receiver on this thread would slow the connection down.
fn pump(mut stream: ReceiveStream, runtime: &Handle) -> impl AsyncRead + Unpin + Send + use<> {
    let (chunks, mut queue) = mpsc::channel(CHUNKS);
    runtime.spawn(async move {
        loop {
            let chunk = tokio::select! {
                _ = chunks.closed() => return,
                chunk = stream.receive() => chunk.map_err(io::Error::from).transpose(),
            };
            let Some(chunk) = chunk else { return };
            let failed = chunk.is_err();
            if chunks.send(chunk).await.is_err() || failed {
                return;
            }
        }
    });
    StreamReader::new(poll_fn(move |cx| queue.poll_recv(cx)))
}

pub(crate) enum Writer {
    Tcp(Option<OwnedWriteHalf>),
    // Keep the dial alive across address updates until this stream ends.
    Quic {
        write: SendStream,
        _dial: Option<Dial>,
    },
}

impl Writer {
    fn output(&mut self) -> Pin<&mut (dyn AsyncWrite + Unpin)> {
        match self {
            Self::Tcp(write) => Pin::new(write.as_mut().unwrap()),
            Self::Quic { write, .. } => Pin::new(write),
        }
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        // OwnedWriteHalf would issue a shutdown before the abortive close.
        match self {
            Self::Tcp(write) => write.take().unwrap().forget(),
            Self::Quic { write, .. } => {
                let _ = write.reset(1u8.into());
                let _ = write.finish();
            }
        }
    }
}

impl AsyncWrite for Writer {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.output().poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.output().poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.output().poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Self::Tcp(Some(write)) = &*self {
            SockRef::from(write.as_ref()).set_linger(None)?;
        }
        self.output().poll_shutdown(cx)
    }
}
