use std::collections::VecDeque;
use std::io::{self, ErrorKind};

use futures_util::FutureExt;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

use super::{Answer, Opening, Options, Record, Upstream, report};

const MAX_PENDING: usize = 1024;

pub(super) struct Registration {
    // Python learns the length from the opening. A synthetic flow knows it in advance.
    total: u64,
    sink: Box<dyn AsyncWrite + Unpin + Send>,
    end: oneshot::Sender<io::Result<u64>>,
}

enum Request {
    Sweep,
    Register(u64, Registration),
    Open(u64, u64, oneshot::Sender<Registration>),
}

#[derive(Clone)]
pub struct Actor {
    node: u32,
    requests: mpsc::Sender<Request>,
}

impl Actor {
    pub fn new(node: u32) -> Self {
        let (requests, mut rx) = mpsc::channel(64);
        tokio::spawn(async move {
            let mut waiting = VecDeque::<(u64, Registration)>::new();
            let mut pending = VecDeque::<(u64, u64, oneshot::Sender<Registration>)>::new();
            'requests: while let Some(request) = rx.recv().await {
                waiting.retain(|(_, reg)| !reg.end.is_closed());
                pending.retain(|(_, _, tx)| !tx.is_closed());
                match request {
                    Request::Sweep => {}
                    Request::Register(key, mut reg) => {
                        if reg.end.is_closed() {
                            continue;
                        }
                        while let Some(i) = pending
                            .iter()
                            .position(|&(k, n, _)| k == key && (reg.total == 0 || n == reg.total))
                        {
                            let (_, _, tx) = pending.remove(i).unwrap();
                            match tx.send(reg) {
                                Ok(()) => continue 'requests,
                                Err(returned) => reg = returned,
                            }
                        }
                        waiting.push_back((key, reg));
                    }
                    Request::Open(key, total, tx) => {
                        if let Some(i) = waiting.iter().position(|(k, reg)| {
                            *k == key && (reg.total == 0 || reg.total == total)
                        }) {
                            let (_, reg) = waiting.remove(i).unwrap();
                            if let Err(reg) = tx.send(reg) {
                                waiting.insert(i, (key, reg));
                            }
                        } else if pending.len() < MAX_PENDING {
                            pending.push_back((key, total, tx));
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

    /// Release a cancelled sink even if this node receives no more openings.
    pub async fn sweep(&self) {
        let _ = self.requests.send(Request::Sweep).await;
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

    pub(crate) async fn receive(
        self,
        open: Opening,
        socket: (
            impl AsyncRead + Unpin,
            impl AsyncWrite + Unpin + Send + 'static,
        ),
        options: Options,
    ) -> io::Result<()> {
        let next = std::future::ready(Ok(Vec::<(super::Peer, super::link::Socket)>::new()));
        super::forward(self.node, open, socket, next, options, Some(self)).await
    }

    /// A receiver can join while children are already answering on this hop.
    pub(super) async fn admit(
        &self,
        open: Opening,
        first: impl Future<Output = io::Result<Option<Record>>>,
        answers: &mpsc::Sender<Answer>,
        relay: bool,
    ) -> io::Result<(Option<Registration>, Option<Record>)> {
        let mut offered = self.offer(open.key, open.total).await?;
        tokio::pin!(first);
        let mut reg;
        let mut ready = false;
        let result = tokio::select! {
            matched = &mut offered => {
                reg = matched.ok();
                if reg.is_none() && !relay {
                    return Err(ErrorKind::ConnectionRefused.into());
                }
                ready = reg.is_some();
                if ready && let Err(error) = report(answers, Answer::Ready(self.node)) {
                    Err(error)
                } else {
                    read_or_cancel(&mut reg, self.node, answers, relay, first).await
                }
            },
            result = &mut first => {
                offered.close();
                reg = offered.try_recv().ok();
                result
            }
        };
        if let Some(local) = reg {
            if ready
                && let Ok(Some(record)) = &result
                && (!open.group() || record.includes(self.node))
            {
                return Ok((Some(local), result?));
            }
            // Ready crossed the source deadline. The next opening may already be waiting.
            let _ = self.requests.send(Request::Register(open.key, local)).await;
        }
        Ok((None, result?))
    }
}

pub(super) async fn read_or_cancel(
    sink: &mut Option<Registration>,
    node: u32,
    answers: &mpsc::Sender<Answer>,
    relay: bool,
    read: impl Future<Output = io::Result<Option<Record>>>,
) -> io::Result<Option<Record>> {
    tokio::pin!(read);
    if let Some(reg) = sink {
        tokio::select! {
            data = &mut read => return data,
            _ = reg.end.closed() => {
                *sink = None;
                report(answers, Answer::Lost(node))?;
                if !relay {
                    return Err(ErrorKind::Interrupted.into());
                }
            }
        }
    }
    read.await
}

impl Registration {
    pub(super) async fn write(
        &mut self,
        up: &mut Upstream,
        record: &Record,
        last: bool,
        relay: bool,
        silence: std::time::Duration,
    ) -> io::Result<()> {
        let sink = &mut self.sink;
        let consume = async {
            let mut rest = record.bytes.as_ref();
            while !rest.is_empty() {
                let n = if relay {
                    // Keep children alive even when this node's own disk stalls.
                    up.alive(async { tokio::time::timeout(silence, sink.write(rest)).await? })
                        .await?
                } else {
                    sink.write(rest).await?
                };
                if n == 0 {
                    return Err(ErrorKind::WriteZero.into());
                }
                rest = &rest[n..];
                if !rest.is_empty() && up.ticks.tick().now_or_never().is_some() {
                    up.here()?;
                }
            }
            if last {
                if relay {
                    up.alive(async { tokio::time::timeout(silence, sink.flush()).await? })
                        .await?;
                } else {
                    sink.flush().await?;
                }
            }
            Ok(())
        };
        tokio::select! {
            biased;
            _ = self.end.closed() => Err(ErrorKind::Interrupted.into()),
            result = consume => result,
        }
    }

    pub(super) fn finish(self, open: Opening, result: Result<&(), &io::Error>) {
        let _ = self.end.send(
            result
                .map(|_| open.header.label)
                .map_err(|e| io::Error::new(e.kind(), e.to_string())),
        );
    }
}
