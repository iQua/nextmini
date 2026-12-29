use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use socket2::SockRef;
use tokio::io::AsyncWrite;
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::time::timeout;

use super::Options;
use crate::node::network::tcp_max;

pub(crate) type Socket = (OwnedReadHalf, Writer);

pub(super) async fn connect(addr: &str, opts: Options) -> io::Result<Socket> {
    let stream = timeout(opts.handshake, TcpStream::connect(addr)).await??;
    stream.set_nodelay(true)?;
    arm(&stream)?;
    Ok(tcp(stream))
}

pub(crate) fn arm(stream: &TcpStream) -> io::Result<()> {
    tcp_max::keep_alive(stream);
    SockRef::from(stream).set_linger(Some(Duration::ZERO))
}

pub(crate) fn tcp(stream: TcpStream) -> Socket {
    let (read, write) = stream.into_split();
    (read, Writer(Some(write)))
}

pub(crate) struct Writer(Option<OwnedWriteHalf>);

impl Drop for Writer {
    fn drop(&mut self) {
        // OwnedWriteHalf would issue a shutdown before the abortive close.
        if let Some(writer) = self.0.take() {
            writer.forget();
        }
    }
}

impl AsyncWrite for Writer {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(self.0.as_mut().unwrap()).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(self.0.as_mut().unwrap()).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.0.as_mut().unwrap()).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let write = self.0.as_mut().unwrap();
        SockRef::from(write.as_ref()).set_linger(None)?;
        Pin::new(write).poll_shutdown(cx)
    }
}
