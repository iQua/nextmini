mod collect;
pub(super) use collect::Input;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::io::{self, ErrorKind};

use futures_util::FutureExt;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

use super::{Answer, Opening, Record, Upstream, report};

const MAX_PENDING: usize = 1024;

trait Sink: Send {
    fn prepare(&mut self, total: u64) -> io::Result<()>;
    fn writer(&mut self) -> &mut (dyn AsyncWrite + Unpin + Send);
}

impl<W: AsyncWrite + Unpin + Send> Sink for (W, fn(&mut W, u64) -> io::Result<()>) {
    fn prepare(&mut self, total: u64) -> io::Result<()> {
        (self.1)(&mut self.0, total)
    }

    fn writer(&mut self) -> &mut (dyn AsyncWrite + Unpin + Send) {
        &mut self.0
    }
}

pub(super) struct Registration {
    // Python learns the length from the opening. A synthetic flow knows it in advance.
    total: u64,
    sink: Box<dyn Sink>,
    end: oneshot::Sender<io::Result<u64>>,
}

enum Request {
    Sweep,
    Join(
        Actor,
        Opening,
        std::time::Duration,
        oneshot::Sender<mpsc::Sender<Input>>,
    ),
    Register(u64, Registration),
    Restore(u64, Registration),
    Open(u64, u64, oneshot::Sender<Registration>),
}

#[derive(Clone)]
pub struct Actor {
    pub(super) node: u32,
    requests: mpsc::Sender<Request>,
}

impl Actor {
    pub fn new(node: u32) -> Self {
        let (requests, mut rx) = mpsc::channel(64);
        tokio::spawn(async move {
            let mut waiting = VecDeque::<(u64, Registration)>::new();
            let mut pending = VecDeque::<(u64, u64, oneshot::Sender<Registration>)>::new();
            let mut active = HashMap::<_, (Opening, BTreeSet<u32>, mpsc::WeakSender<Input>)>::new();
            'requests: while let Some(request) = rx.recv().await {
                waiting.retain(|(_, reg)| !reg.end.is_closed());
                pending.retain(|(_, _, tx)| !tx.is_closed());
                let request = if let Request::Join(actor, open, silence, reply) = request {
                    active.retain(|_, (_, _, tx)| tx.strong_count() > 0);
                    let key = (open.key, open.header.label);
                    let path = open.header.path;
                    if let Some((first, paths, tx)) = active.get_mut(&key)
                        && let Some(tx) = tx.upgrade()
                    {
                        let mut normalized = open;
                        normalized.header.path = first.header.path;
                        normalized.header.hops = first.header.hops;
                        if *first == normalized
                            && paths.len() < open.trees as usize
                            && paths.insert(path)
                        {
                            let _ = reply.send(tx);
                        }
                        continue;
                    }
                    if active.len() >= MAX_PENDING {
                        continue;
                    }
                    // Let readers queue several symbols while the collector runs on another worker.
                    let depth = ((128 << 10) / open.record_size()).clamp(2, 64);
                    let (tx, rx) = mpsc::channel(depth as usize);
                    active.insert(key, (open, BTreeSet::from([path]), tx.downgrade()));
                    if reply.send(tx).is_err() {
                        continue;
                    }
                    let (offer, matched) = oneshot::channel();
                    tokio::spawn(collect::run(actor, open, silence, rx, matched));
                    Request::Open(open.key, open.total, offer)
                } else {
                    request
                };
                let restored = matches!(request, Request::Restore(..));
                match request {
                    Request::Sweep | Request::Join(..) => {}
                    Request::Register(key, mut reg) | Request::Restore(key, mut reg) => {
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
                        let position = if restored { 0 } else { waiting.len() };
                        waiting.insert(position, (key, reg));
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
        self.register_with(key, total, sink, |_, _| Ok(())).await
    }

    pub async fn register_with<W: AsyncWrite + Unpin + Send + 'static>(
        &self,
        key: u64,
        total: u64,
        sink: W,
        prepare: fn(&mut W, u64) -> io::Result<()>,
    ) -> io::Result<oneshot::Receiver<io::Result<u64>>> {
        let (end, outcome) = oneshot::channel();
        self.requests
            .send(Request::Register(
                key,
                Registration {
                    total,
                    sink: Box::new((sink, prepare)),
                    end,
                },
            ))
            .await
            .map_err(|_| ErrorKind::BrokenPipe)?;
        Ok(outcome)
    }

    /// Release a cancelled sink even if this node receives no more openings.
    pub fn sweep(&self) -> impl Future<Output = ()> + use<> {
        let requests = self.requests.downgrade();
        async move {
            if let Some(tx) = requests.upgrade() {
                let _ = tx.send(Request::Sweep).await;
            }
        }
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

    pub(super) async fn join(
        &self,
        open: Opening,
        up: &mpsc::Sender<Answer>,
        silence: std::time::Duration,
    ) -> io::Result<mpsc::Sender<Input>> {
        let (tx, rx) = oneshot::channel();
        self.requests
            .send(Request::Join(self.clone(), open, silence, tx))
            .await
            .map_err(|_| ErrorKind::BrokenPipe)?;
        let inbox = rx.await.map_err(|_| ErrorKind::ConnectionRefused)?;
        inbox
            .send(Input::Path(up.downgrade()))
            .await
            .map_err(|_| ErrorKind::BrokenPipe)?;
        Ok(inbox)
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
        let (local, result) = tokio::select! {
            matched = &mut offered => {
                let Some(local) = matched.ok().and_then(|reg| reg.prepare(open.total)) else {
                    if relay { return Ok((None, first.await?)); }
                    return Err(ErrorKind::ConnectionRefused.into());
                };
                let mut sink = Some(local);
                let result = async {
                    report(answers, Answer::Ready(self.node))?;
                    run_or_cancel(&mut sink, self.node, answers, relay, first).await
                }.await;
                if let Ok(Some(data)) = &result && (!open.group() || data.includes(self.node)) {
                    return Ok((sink, result?));
                }
                (sink, result)
            },
            result = &mut first => {
                offered.close();
                (offered.try_recv().ok(), result)
            }
        };
        // Ready crossed the source deadline. The next opening may already be waiting.
        if let Some(local) = local {
            let _ = self.requests.send(Request::Restore(open.key, local)).await;
        }
        Ok((None, result?))
    }
}

pub(super) async fn run_or_cancel<T>(
    sink: &mut Option<Registration>,
    node: u32,
    answers: &mpsc::Sender<Answer>,
    relay: bool,
    work: impl Future<Output = io::Result<T>>,
) -> io::Result<T> {
    tokio::pin!(work);
    if let Some(reg) = sink {
        tokio::select! {
            biased;
            _ = reg.end.closed() => {
                *sink = None;
                report(answers, Answer::Lost(node))?;
                if !relay {
                    return Err(ErrorKind::Interrupted.into());
                }
            }
            result = &mut work => return result,
        }
    }
    work.await
}

impl Registration {
    // Only a matched receiver reserves memory, once for all its trees, before Ready.
    fn prepare(mut self, total: u64) -> Option<Self> {
        if let Err(error) = self.sink.prepare(total) {
            let _ = self.end.send(Err(error));
            return None;
        }
        Some(self)
    }

    pub(super) async fn write(
        &mut self,
        up: &mut Upstream,
        record: &Record,
        last: bool,
        relay: bool,
        silence: std::time::Duration,
    ) -> io::Result<()> {
        let sink = self.sink.writer();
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
