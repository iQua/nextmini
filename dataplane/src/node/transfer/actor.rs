use std::collections::HashMap;
use std::io::{self, ErrorKind};

use futures_util::FutureExt;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

use super::{Answer, Opening, Options, Record, Upstream, report};

const MAX_PENDING: usize = 1024;

pub(super) struct Registration {
    total: u64,
    sink: Box<dyn AsyncWrite + Unpin + Send>,
    end: oneshot::Sender<io::Result<u64>>,
}

enum Request {
    Register(u64, Registration),
    Open(u64, u64, oneshot::Sender<Registration>),
}

#[derive(Clone)]
pub(crate) struct Actor {
    node: u32,
    requests: mpsc::Sender<Request>,
}

impl Actor {
    pub fn new(node: u32) -> Self {
        let (requests, mut rx) = mpsc::channel(64);
        tokio::spawn(async move {
            let mut waiting = HashMap::<u64, Registration>::new();
            let mut pending = HashMap::<u64, (u64, oneshot::Sender<Registration>)>::new();
            while let Some(request) = rx.recv().await {
                match request {
                    Request::Register(key, mut reg) => {
                        if let Some((total, tx)) = pending.remove(&key)
                            && total == reg.total
                        {
                            match tx.send(reg) {
                                Ok(()) => continue,
                                Err(returned) => reg = returned,
                            }
                        }
                        waiting.retain(|_, reg| !reg.end.is_closed());
                        waiting.entry(key).or_insert(reg);
                    }
                    Request::Open(key, total, tx) => {
                        if tx.is_closed() {
                            continue;
                        }
                        if let Some(reg) = waiting.remove(&key)
                            && !reg.end.is_closed()
                        {
                            if reg.total != total {
                                waiting.insert(key, reg);
                            } else if let Err(reg) = tx.send(reg) {
                                waiting.insert(key, reg);
                            }
                            continue;
                        }
                        pending.retain(|_, (_, tx)| !tx.is_closed());
                        if pending.len() < MAX_PENDING {
                            pending.entry(key).or_insert((total, tx));
                        }
                    }
                }
            }
        });
        Self { node, requests }
    }

    /// The caller gets the transfer number at completion. Dropping its
    /// receiver cancels local work, including a pending file write.
    pub async fn register(
        &self,
        key: u64,
        total: u64,
        sink: impl AsyncWrite + Unpin + Send + 'static,
    ) -> io::Result<oneshot::Receiver<io::Result<u64>>> {
        let (end, outcome) = oneshot::channel();
        self.requests
            .send(Request::Register(
                key,
                Registration {
                    total,
                    sink: Box::new(sink),
                    end,
                },
            ))
            .await
            .map_err(|_| ErrorKind::BrokenPipe)?;
        Ok(outcome)
    }

    pub(super) async fn offer(
        &self,
        key: u64,
        total: u64,
    ) -> io::Result<oneshot::Receiver<Registration>> {
        let (tx, rx) = oneshot::channel();
        self.requests
            .send(Request::Open(key, total, tx))
            .await
            .map_err(|_| ErrorKind::BrokenPipe)?;
        Ok(rx)
    }

    pub async fn receive(
        self,
        open: Opening,
        (mut read, write): (
            impl AsyncRead + Unpin,
            impl AsyncWrite + Unpin + Send + 'static,
        ),
        options: Options,
    ) -> io::Result<()> {
        options.check(open)?;
        let mut up = Upstream::new(self.node, write, options);
        let registration = self.offer(open.key, open.total).await?;
        let Registration { mut sink, mut end, .. } = up.alive(async {
            tokio::select! {
                result = registration => result.map_err(|_| ErrorKind::ConnectionRefused.into()),
                _ = read.read_u8() => Err(ErrorKind::ConnectionAborted.into()),
            }
        }).await?;
        report(&up.answers, Answer::Ready(self.node))?;
        let consume = async {
            for block in 0..open.blocks() {
                let record = up.alive(Record::read(&mut read, open)).await?;
                if record.block != block {
                    return Err(ErrorKind::InvalidData.into());
                }
                up.bytes += record.bytes.len() as u64;
                let mut rest = record.bytes.as_ref();
                while !rest.is_empty() {
                    let n = sink.write(rest).await?;
                    if n == 0 {
                        return Err(ErrorKind::WriteZero.into());
                    }
                    rest = &rest[n..];
                    // A long series of short writes still shows life. A
                    // single write that never returns cannot poll the tick.
                    if !rest.is_empty() && up.ticks.tick().now_or_never().is_some() {
                        up.here()?;
                    }
                }
            }
            sink.flush().await
        };
        let result = tokio::select! {
            result = consume => result,
            _ = end.closed() => Err(ErrorKind::Interrupted.into()),
        };
        let answer = if result.is_ok() {
            Answer::Done(self.node)
        } else {
            Answer::Lost(self.node)
        };
        let _ = end.send(
            result
                .as_ref()
                .map(|_| open.header.label)
                .map_err(|e| e.kind().into()),
        );
        report(&up.answers, answer)?;
        result
    }
}
