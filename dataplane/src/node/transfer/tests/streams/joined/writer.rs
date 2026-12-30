use super::*;
use std::pin::Pin;
use std::task::{Context, Poll};
use transfer::actor::Input;

#[tokio::test(start_paused = true)]
async fn a_stalled_write_allows_only_the_bounded_number_of_blocks_ahead() {
    for (size, depth) in [(8, 4), (160 << 10, 3), (1 << 20, 1)] {
        let mut open = coded();
        open.symbols = 1;
        open.block_size = size;
        // One being written, the queue, one held by the collector, and its inbox.
        let blocks = 1 + depth + 1 + ((128 << 10) / size).clamp(2, 64);
        open.total = u64::from(blocks) * u64::from(size);
        let actor = Actor::new(2);
        let (sink, mut file) = duplex(size as usize / 2);
        let done = actor.register(open.key, open.total, sink).await.unwrap();
        let (up, mut answers) = mpsc::channel(2);
        let inbox = actor.join(open, &up, 10 * SECOND).await.unwrap();
        assert_eq!(answers.recv().await, Some(Answer::Ready(2)));

        timeout(SECOND, async {
            for block in 0..blocks {
                inbox
                    .send(Input::Data(Record {
                        block,
                        symbol: 0,
                        bytes: Bytes::from(vec![block as u8; size as usize]),
                    }))
                    .await
                    .unwrap();
            }
        })
        .await
        .expect("reader stopped before the block queue filled");
        assert!(timeout(SECOND, inbox.reserve()).await.is_err());
        assert!(answers.is_empty());

        let mut buf = vec![0; size as usize];
        for block in 0..blocks {
            file.read_exact(&mut buf).await.unwrap();
            assert!(buf.iter().all(|&b| b == block as u8));
        }
        assert_eq!(done.await.unwrap().unwrap(), open.header.label);
        assert_eq!(answers.recv().await, Some(Answer::Done(2)));
    }
}

struct Writes {
    bytes: mpsc::UnboundedSender<Vec<u8>>,
    fail: Option<io::ErrorKind>,
}

impl AsyncWrite for Writes {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.fail == Some(io::ErrorKind::UnexpectedEof) && buf[0] == b'i' {
            return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
        }
        self.bytes.send(buf.to_vec()).unwrap();
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(self.fail.map_or(Ok(()), |e| Err(e.into())))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}

#[tokio::test(start_paused = true)]
async fn original_slices_stay_in_order_and_only_a_successful_flush_reports_done() {
    for fail in [
        None,
        Some(io::ErrorKind::BrokenPipe),
        Some(io::ErrorKind::UnexpectedEof),
    ] {
        let mut open = coded();
        open.trees = 1;
        let middle = fail == Some(io::ErrorKind::UnexpectedEof);
        if middle {
            open.total += 8;
        }
        let actor = Actor::new(2);
        let (bytes, mut received) = mpsc::unbounded_channel();
        let done = actor
            .register(open.key, open.total, Writes { bytes, fail })
            .await
            .unwrap();
        let (up, mut answers) = mpsc::channel(2);
        let inbox = actor.join(open, &up, SECOND).await.unwrap();
        assert_eq!(answers.recv().await, Some(Answer::Ready(2)));
        for r in [
            data(1, 1, b"mxxx"),
            data(0, 1, b"efgh"),
            data(1, 0, b"ijkl"),
            data(0, 0, b"abcd"),
        ] {
            inbox.send(Input::Data(r)).await.unwrap();
        }
        let result = timeout(2 * SECOND, done).await.unwrap().unwrap();
        if let Some(error) = fail {
            assert_eq!(result.unwrap_err().kind(), error);
            assert_eq!(answers.recv().await, Some(Answer::Lost(2)));
        } else {
            assert_eq!(result.unwrap(), open.header.label);
            assert_eq!(answers.recv().await, Some(Answer::Done(2)));
        }
        let mut expected = vec![b"abcd".to_vec(), b"efgh".to_vec()];
        if !middle {
            expected.extend([b"ijkl".to_vec(), b"m".to_vec()]);
        }
        for part in expected {
            assert_eq!(received.recv().await.unwrap(), part);
        }
        assert_eq!(received.recv().await, None);
    }
}

#[tokio::test(start_paused = true)]
async fn cancellation_and_silence_release_a_writer_during_a_partial_write() {
    for cancel in [true, false] {
        let open = coded();
        let actor = Actor::new(2);
        let (sink, mut file) = duplex(1);
        let done = actor.register(open.key, open.total, sink).await.unwrap();
        let (up, mut answers) = mpsc::channel(2);
        let inbox = actor.join(open, &up, SECOND).await.unwrap();
        assert_eq!(answers.recv().await, Some(Answer::Ready(2)));
        for r in [data(0, 0, b"abcd"), data(0, 1, b"efgh")] {
            inbox.send(Input::Data(r)).await.unwrap();
        }
        assert_eq!(file.read_u8().await.unwrap(), b'a');
        if cancel {
            drop(done);
            timeout(SECOND / 2, inbox.closed()).await.unwrap();
        } else {
            assert_eq!(
                done.await.unwrap().unwrap_err().kind(),
                io::ErrorKind::TimedOut
            );
        }
        assert_eq!(answers.recv().await, Some(Answer::Lost(2)));
        let mut rest = vec![];
        file.read_to_end(&mut rest).await.unwrap();
        assert!(rest.len() <= 1);
    }
}
