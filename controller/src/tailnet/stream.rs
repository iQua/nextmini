//! Bounded, full-duplex Noise records for HTTP/2. A partial write must keep its original nonce.

use std::future::poll_fn;
use std::io::{self, ErrorKind};
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::record::{MAX_PLAIN, Records};

pub(super) struct NoiseStream<T> {
    io: T,
    records: Records,
    wire: Vec<u8>,
    plain: Vec<u8>,
    pending: Vec<u8>,
}

impl<T: AsyncRead + Unpin> NoiseStream<T> {
    pub fn new(io: T, records: Records) -> Self {
        Self {
            io,
            records,
            wire: vec![],
            plain: vec![],
            pending: vec![],
        }
    }

    /// An initiation can be replayed. Keep the first authenticated bytes for HTTP/2.
    pub async fn authenticate(&mut self) -> io::Result<()> {
        poll_fn(|cx| self.fill(cx)).await?;
        if self.plain.is_empty() {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        Ok(())
    }

    fn fill(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.plain.is_empty() {
            let mut buf = [0; 4096];
            let mut buf = ReadBuf::new(&mut buf);
            ready!(Pin::new(&mut self.io).poll_read(cx, &mut buf))?;
            if buf.filled().is_empty() {
                if !self.wire.is_empty() {
                    return Poll::Ready(Err(ErrorKind::UnexpectedEof.into()));
                }
                break;
            }
            self.wire.extend_from_slice(buf.filled());
            let used = self
                .records
                .decode(&mut self.wire, &mut self.plain)
                .map_err(io::Error::other)?;
            self.wire.drain(..used);
        }
        Poll::Ready(Ok(()))
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for NoiseStream<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() > 0 {
            ready!(self.fill(cx))?;
            let len = buf.remaining().min(self.plain.len());
            buf.put_slice(&self.plain[..len]);
            self.plain.drain(..len);
        }
        Poll::Ready(Ok(()))
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for NoiseStream<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if !self.pending.is_empty() {
            ready!(self.as_mut().poll_flush(cx))?;
        }
        let this = self.get_mut();
        let len = data.len().min(MAX_PLAIN);
        if len > 0 {
            this.records
                .encode(&data[..len], &mut this.pending)
                .map_err(io::Error::other)?;
        }
        Poll::Ready(Ok(len))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        while !this.pending.is_empty() {
            let n = ready!(Pin::new(&mut this.io).poll_write(cx, &this.pending))?;
            if n == 0 {
                return Poll::Ready(Err(ErrorKind::WriteZero.into()));
            }
            this.pending.drain(..n);
        }
        Pin::new(&mut this.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.as_mut().poll_flush(cx))?;
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

    #[tokio::test]
    async fn carries_large_messages_through_short_reads_and_writes() {
        let (left, right) = duplex(13);
        let mut sender = NoiseStream::new(left, Records::new(&[1; 32], &[2; 32]));
        let mut receiver = NoiseStream::new(right, Records::new(&[2; 32], &[1; 32]));
        let bytes: Vec<u8> = (0..17000).map(|n| n as u8).collect();
        let mut received = vec![];
        tokio::join!(
            async {
                sender.write_all(&bytes).await.unwrap();
                sender.shutdown().await.unwrap();
            },
            async {
                receiver.authenticate().await.unwrap();
                receiver.read_to_end(&mut received).await.unwrap();
            },
        );
        assert_eq!(received, bytes);
    }

    #[tokio::test]
    async fn a_cut_or_invalid_record_never_authenticates_the_connection() {
        for record in [
            &[][..],
            &[4, 0],
            &[4, 0, 16, 1],
            &[4, 0, 1],
            &[4, 0, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
        ] {
            let (mut left, right) = duplex(64);
            left.write_all(record).await.unwrap();
            left.shutdown().await.unwrap();
            let mut reader = NoiseStream::new(right, Records::new(&[2; 32], &[1; 32]));
            assert!(reader.authenticate().await.is_err());
        }
    }
}
