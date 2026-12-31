use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::{FutureExt, StreamExt, stream};
use s2n_quic::provider::limits::Limits;
use s2n_quic::stream::{BidirectionalStream, ReceiveStream, SendStream};
use smallvec::SmallVec;
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;
use tokio_util::io::StreamReader;

use super::{Options, PLAIN_BLOCK};
use crate::node::network::{flow_stream, quic::StartResult, tcp_max};

pub(crate) const STREAMS: u64 = 512;
/// What a transfer may have in flight on a hop of up to 10 ms. More makes
/// short hops slower.
pub(super) const FLIGHT: u64 = 4 << 20;
const MAX_FLIGHT: u64 = 8 * FLIGHT;
pub(crate) const WINDOW: u32 = window(MAX_FLIGHT) as u32;
pub(crate) type Socket = (Box<dyn AsyncRead + Unpin + Send>, Writer);
type Dial = watch::Receiver<Option<flow_stream::FlowLink>>;

pub(crate) fn limits() -> StartResult<Limits> {
    // This listener also sends ordinary traffic. Transfers send only answers here.
    Ok(flow_stream::limits(WINDOW, 0, STREAMS)?.with_max_send_buffer_size(4 << 20)?)
}

/// The part of the stream window that belongs to this many bytes in flight.
pub(super) const fn window(budget: u64) -> u64 {
    budget / 4 * 5
}

/// Allows 3.4 Gbit/s at up to 80 ms.
pub(super) fn budget(round_trip: Duration) -> u64 {
    let micros = round_trip.as_micros() as u64;
    (FLIGHT * micros / 10_000).clamp(FLIGHT, MAX_FLIGHT)
}

// Leave a tenth for batched stream credit, plus the 66-byte opening
// and one unused byte. Allow for one roster and every record prefix.
pub(super) fn flight(block: u32, budget: u64) -> u64 {
    let block = u64::from(block);
    let roster = 12 + 4 * super::MAX_RECEIVERS as u64;
    let records = (window(budget) * 9 / 10 - 67 - roster) / (block + 12);
    (records * block).min(budget)
}

#[derive(Clone)]
pub(crate) enum Link {
    Tcp(String),
    Quic(Dial),
}

pub(super) async fn connect(link: Link, opts: Options) -> io::Result<Socket> {
    match link {
        Link::Tcp(addr) => {
            let stream = timeout(opts.handshake, TcpStream::connect(addr)).await??;
            stream.set_nodelay(true)?;
            arm(&stream)?;
            Ok(tcp(stream))
        }
        Link::Quic(mut dial) => {
            timeout(flow_stream::OPEN_TIMEOUT, async {
                let mut link = dial
                    .wait_for(Option::is_some)
                    .await
                    .map_err(io::Error::other)?
                    .clone()
                    .unwrap();
                let stream = link.stream().await?;
                let budget = budget(link.round_trip());
                Ok(quic(stream, Some((dial, budget)), link.runtime()))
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

pub(crate) fn quic(
    stream: BidirectionalStream,
    dial: Option<(Dial, u64)>,
    runtime: Handle,
) -> Socket {
    let (read, write) = stream.split();
    (
        Box::new(pump(read, &runtime)),
        Writer::Quic {
            write,
            runtime,
            dial,
        },
    )
}

/// The connection's thread only passes on the chunks it has received. A reader
/// elsewhere would compete with it for the connection's lock, and a whole
/// receiver on this thread would slow the connection down.
fn pump(mut stream: ReceiveStream, runtime: &Handle) -> impl AsyncRead + Unpin + Send + use<> {
    let (chunks, mut queue) = mpsc::channel(2);
    runtime.spawn(async move {
        let mut tail = None;
        while let Ok(slot) = chunks.reserve().await {
            let mut batch = SmallVec::<io::Result<Bytes>, 4>::new();
            let mut room = PLAIN_BLOCK;
            let mut next = match tail.take() {
                Some(bytes) => Some(Ok(bytes)),
                None => tokio::select! {
                    _ = chunks.closed() => return,
                    next = stream.next() => next,
                },
            };
            loop {
                let Some(Ok(mut bytes)) = next else {
                    // Deliver the stream error after any data already collected.
                    if let Some(Err(error)) = next {
                        batch.push(Err(error.into()));
                    }
                    slot.send(batch);
                    return;
                };
                if bytes.len() > room {
                    tail = Some(bytes.split_off(room));
                }
                room -= bytes.len();
                batch.push(Ok(bytes));
                // Bound tiny fragments as well as payload. Never wait to fill a batch.
                if room == 0 || batch.len() == 64 {
                    break;
                }
                let Some(ready) = stream.next().now_or_never() else {
                    break;
                };
                next = ready;
            }
            slot.send(batch);
        }
    });
    StreamReader::new(stream::poll_fn(move |cx| queue.poll_recv(cx)).flat_map(stream::iter))
}

pub(crate) enum Writer {
    Tcp(Option<OwnedWriteHalf>),
    // Keep the dial alive across address updates until this stream ends. The
    // number is what all trees of the transfer may have in flight on it.
    Quic {
        write: SendStream,
        runtime: Handle,
        dial: Option<(Dial, u64)>,
    },
}

pub(crate) trait Output: AsyncWrite + Unpin + Send + 'static {
    fn runtime(&self) -> Handle {
        Handle::current()
    }

    fn budget(&self) -> u64 {
        FLIGHT
    }

    fn quic_send(&mut self) -> Option<&mut SendStream> {
        None
    }
}

impl Output for Writer {
    // Everything that touches a QUIC stream runs on its connection's thread.
    fn runtime(&self) -> Handle {
        match self {
            Self::Quic { runtime, .. } => runtime.clone(),
            Self::Tcp(_) => Handle::current(),
        }
    }

    fn budget(&self) -> u64 {
        match self {
            Self::Quic {
                dial: Some((_, budget)),
                ..
            } => *budget,
            _ => FLIGHT,
        }
    }

    fn quic_send(&mut self) -> Option<&mut SendStream> {
        match self {
            Self::Quic { write, .. } => Some(write),
            Self::Tcp(_) => None,
        }
    }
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
