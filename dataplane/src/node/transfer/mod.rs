//! A transfer owns its streams for the lifetime of one path.

pub(crate) mod actor;
pub(crate) mod fec;
mod link;
#[cfg(any(feature = "python-extension", test))]
pub(crate) mod source;
#[cfg(any(feature = "python-extension", test))]
pub(crate) mod striped;
mod tree;
mod wire;

use std::collections::BTreeSet;
use std::io::{self, ErrorKind};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::join_all;
use nextmini_messages::TokenBucketSpec;
use tokio::io::{AsyncRead, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at, timeout, timeout_at};

use crate::node::FlowId;
use crate::node::connector::ConnectorMessage;
use crate::node::processor::ProcessorHandle;
use link::flight;
pub(crate) use link::{Link, STREAMS, WINDOW, arm, limits, quic, tcp};
use tree::Tree;
pub(crate) use tree::{Limiter, Peer};
pub(crate) use wire::Opening;
use wire::{Answer, Record};

pub struct Route {
    pub header: crate::node::header::Header,
    pub id: FlowId,
    pub(crate) next: Vec<(Peer, Link)>,
}

pub(crate) async fn route(
    processors: &ProcessorHandle,
    flow: FlowId,
    pin: Option<usize>,
    tree: Option<u16>,
    key: u64,
    total: u64,
    size: usize,
) -> Result<(Opening, Vec<(Peer, Link)>), String> {
    if size > wire::MAX_BLOCK as usize {
        return Err(format!("block_size exceeds {} bytes", wire::MAX_BLOCK));
    }
    let (reply, route) = oneshot::channel();
    let request = ConnectorMessage::RouteTransfer(flow, pin, tree, reply);
    processors
        .connector_message_sender()
        .send(request)
        .await
        .map_err(|_| "connector stopped")?;
    let route = route.await.map_err(|_| "connector stopped")??;
    let open = Opening::plain(route.header, route.id, key, total, size as u32);
    open.check().map_err(|e| e.to_string())?;
    Ok((open, route.next))
}

pub(crate) const MAX_RECEIVERS: usize = 1024;

pub(crate) async fn dial(
    next: Vec<(Peer, Link)>,
    opts: Options,
) -> io::Result<Vec<(Peer, link::Socket)>> {
    let dials = next.into_iter().map(|(peer, link)| async move {
        match link::connect(link, opts).await {
            Ok(pair) => return Some((peer, pair)),
            Err(error) => tracing::warn!(peer = peer.id, %error, "Failed to open transfer hop"),
        }
        None
    });
    Ok(join_all(dials).await.into_iter().flatten().collect())
}

pub(crate) async fn send(
    open: Opening,
    next: Vec<(Peer, Link)>,
    opts: Options,
) -> io::Result<Outcome> {
    let links = dial(next, opts).await?;
    source(
        open,
        &[open.header.destination],
        links,
        opts,
        synthetic(open),
        std::future::pending::<()>(),
    )
    .await
}

const PLAIN_BLOCK: usize = 256 << 10;
const QUEUE_BYTES: usize = 2 * PLAIN_BLOCK;

// A slow link can take many seconds to earn a block. Limit each burst to
// a tenth of a second's credit, or the bucket if it is smaller.
fn grant_size(spec: &TokenBucketSpec) -> usize {
    (spec.rate / 10).min(spec.bucket_size).max(1)
}

pub(crate) fn plain_size(size: usize, pacing: Option<&TokenBucketSpec>) -> usize {
    if !(1..=wire::MAX_BLOCK as usize).contains(&size) {
        return size; // Leave invalid settings for route to reject.
    }
    let size = size.max(PLAIN_BLOCK);
    pacing.map_or(size, |spec| size.min(grant_size(spec)))
}

#[derive(Clone, Copy)]
pub(crate) struct Options {
    pub quic: bool,
    pub queue_records: Option<usize>,
    pub handshake: Duration,
    pub here: Duration,
    pub silence: Duration,
    pub ready: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            quic: false,
            queue_records: None,
            handshake: Duration::from_secs(5),
            here: Duration::from_secs(1),
            silence: Duration::from_secs(10),
            ready: Duration::from_secs(15),
        }
    }
}

impl Options {
    pub fn new(cfg: &crate::node::config::LocalConfig) -> Self {
        Self {
            quic: cfg.uses_quic(),
            queue_records: cfg.lossless_runtime_config.queue_records,
            ready: Duration::from_millis(cfg.lossless_runtime_config.ready_grace_ms),
            ..Default::default()
        }
    }

    /// Target 512 KiB per hop so the writer can batch small records. Keep at
    /// least two slots for large blocks and bound the backlog on stalled trees.
    fn depth(self, open: Opening) -> usize {
        self.queue_records
            .unwrap_or_else(|| (QUEUE_BYTES / open.record_size() as usize).clamp(2, 64))
    }

    fn check(self, open: Opening) -> io::Result<()> {
        open.check()?;
        if !(1..=256).contains(&self.depth(open))
            || self.here.is_zero()
            || self.here >= self.silence
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(())
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Outcome {
    pub done: BTreeSet<u32>,
    pub lost: BTreeSet<u32>,
}

pub(crate) fn synthetic(open: Opening) -> impl Iterator<Item = Bytes> {
    let mut pattern = None;
    let blocks = open.check().map_or(0, |()| open.blocks());
    (0..blocks).map(move |block| {
        let data = pattern.get_or_insert_with(|| Bytes::from(vec![0xaa; open.block_len(0)]));
        data.slice(..open.block_len(block))
    })
}

pub(crate) async fn source<R, W>(
    open: Opening,
    receivers: &[u32],
    next: Vec<(Peer, (R, W))>,
    options: Options,
    data: impl Iterator<Item = Bytes>,
    stop: impl Future,
) -> io::Result<Outcome>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: link::Output,
{
    options.check(open)?;
    if receivers.is_empty() || receivers.len() > MAX_RECEIVERS {
        return Err(ErrorKind::InvalidInput.into());
    }
    let mut tree = Tree::new(open, next, options, None);
    tokio::select! {
        result = distribute(&mut tree, open, receivers, options, data) => result?,
        _ = stop => {}
    }
    let lost = receivers
        .iter()
        .filter(|n| !tree.done.contains(n))
        .copied()
        .collect();
    Ok(Outcome {
        done: tree.done,
        lost,
    })
}

async fn distribute(
    tree: &mut Tree,
    open: Opening,
    receivers: &[u32],
    options: Options,
    mut data: impl Iterator<Item = Bytes>,
) -> io::Result<()> {
    let deadline = Instant::now() + options.ready;
    while !receivers.iter().all(|node| tree.ready.contains_key(node)) && tree.connected() {
        match timeout_at(deadline, tree.answer(|n| receivers.contains(&n))).await {
            Ok(result) => {
                result?;
            }
            Err(_) => break,
        }
    }
    tree.start(open);
    for block in 0..open.blocks() {
        if tree.ready.is_empty() {
            break;
        }
        let bytes = data
            .next()
            .filter(|b| b.len() == open.block_len(block))
            .ok_or(ErrorKind::InvalidInput)?;
        tree.send(Record {
            block,
            symbol: 0,
            bytes,
        })
        .await?;
    }
    tree.finish().await
}

/// The reader drives the clock even while it waits for a branch. During local
/// use of a record it stops polling the clock, so a stuck sink falls silent.
struct Upstream {
    node: u32,
    bytes: u64,
    limit: u64,
    ticks: Interval,
    answers: mpsc::Sender<Answer>,
    // True once a final answer has been sent.
    writer: JoinHandle<bool>,
}

/// Kept by each incoming TCP stream.
const READ_BUFFER: usize = 64 << 10;

fn report(tx: &mpsc::Sender<Answer>, answer: Answer) -> io::Result<()> {
    tx.try_send(answer)
        .map_err(|_| ErrorKind::BrokenPipe.into())
}

impl Upstream {
    fn new(node: u32, open: Opening, mut w: impl link::Output, opts: Options) -> Self {
        let (answers, mut rx) = mpsc::channel::<Answer>(2 * MAX_RECEIVERS + 16);
        let writer = w.runtime().spawn(async move {
            let mut done = false;
            while let Some(answer) = rx.recv().await {
                done |= matches!(answer, Answer::Done(_));
                let write = async {
                    answer.write(&mut w).await?;
                    w.flush().await
                };
                if !matches!(timeout(opts.silence, write).await, Ok(Ok(()))) {
                    return false;
                }
            }
            if done {
                let _ = timeout(opts.silence, w.shutdown()).await;
            }
            done
        });
        let mut ticks = interval_at(Instant::now() + opts.here, opts.here);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        Self {
            node,
            bytes: 0,
            // The smallest that a parent can use. Its reports suit a longer path too.
            limit: if opts.quic { open.flight(1) } else { u64::MAX },
            ticks,
            answers,
            writer,
        }
    }

    /// Repairs can still arrive. TCP discards an answer in flight when a socket
    /// closes on unread data. Let the writer send its last answers, and read on
    /// until the parent has them and ends the stream. Without a Done, stop at once.
    async fn end(mut self, read: impl AsyncRead + Unpin, silence: Duration) {
        drop(self.answers);
        tokio::pin!(read);
        let mut sink = tokio::io::sink();
        let rest = timeout(silence, tokio::io::copy(&mut read, &mut sink));
        tokio::pin!(rest);
        tokio::select! {
            _ = &mut rest => {}
            sent = &mut self.writer => if let Ok(true) = sent {
                let _ = rest.await;
            }
        }
    }

    fn here(&self) -> io::Result<()> {
        report(&self.answers, Answer::Here(self.node, self.bytes))
    }

    fn received(&mut self, size: usize) -> io::Result<()> {
        let (before, quarter) = (self.bytes, self.limit / 4);
        self.bytes += size as u64;
        if self.bytes / quarter != before / quarter {
            self.here()?;
        }
        Ok(())
    }

    async fn read(
        &mut self,
        tree: &mut Tree,
        read: &mut (impl AsyncRead + Unpin),
        open: Opening,
    ) -> io::Result<Option<Record>> {
        let limit = self.limit;
        if u64::from(open.record_size()) <= limit {
            let record = self
                .alive(tree.serve(Record::read(read, open)))
                .await?
                .transpose()?;
            if let Some(r) = &record
                && r.block != u32::MAX
            {
                self.received(r.bytes.len())?;
            }
            return Ok(record);
        }
        // Large stripes still occupy one queue entry. Acknowledge each
        // window inside the record so its writer can send the rest.
        let Some((block, symbol, len)) = self
            .alive(tree.serve(Record::head(read, open)))
            .await?
            .transpose()?
        else {
            return Ok(None);
        };
        let mut bytes = Vec::with_capacity(len);
        while bytes.len() < len {
            let n = (len - bytes.len()).min(limit as usize);
            if self
                .alive(tree.serve(Record::body(read, &mut bytes, n)))
                .await?
                .transpose()?
                .is_none()
            {
                return Ok(None);
            }
            if block != u32::MAX {
                self.received(n)?;
            }
        }
        Record::finish(block, symbol, bytes).map(Some)
    }

    async fn alive<T>(&mut self, work: impl Future<Output = io::Result<T>>) -> io::Result<T> {
        tokio::pin!(work);
        loop {
            tokio::select! {
                biased;
                _ = self.answers.closed() => return Err(ErrorKind::BrokenPipe.into()),
                _ = self.ticks.tick() => self.here()?,
                result = &mut work => return result,
            }
        }
    }
}

pub(crate) async fn forward<R, W>(
    node: u32,
    mut open: Opening,
    (read, write): (impl AsyncRead + Unpin, impl link::Output),
    next: impl Future<Output = io::Result<Vec<(Peer, (R, W))>>>,
    options: Options,
    local: Option<actor::Actor>,
) -> io::Result<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: link::Output,
{
    options.check(open)?;
    // One read takes several records from a TCP socket. QUIC has its own
    // buffer, and a size of 1 makes every read of a record pass this one by.
    let size = if options.quic { 1 } else { READ_BUFFER };
    let mut read = tokio::io::BufReader::with_capacity(size, read);
    let mut up = Upstream::new(node, open, write, options);
    let next = up.alive(next).await?;
    if !next.is_empty() && !open.header.advance() {
        return Err(ErrorKind::InvalidData.into());
    }
    let mut tree = Tree::new(open, next, options, Some(up.answers.clone()));
    tree.local = local.is_some();
    let answers = up.answers.clone();
    let relay = tree.connected();
    let first = up.read(&mut tree, &mut read, open);
    let mut joined = None;
    let (mut sink, first) = if let Some(actor) = local {
        if open.striped() {
            joined = Some(actor.join(open, &answers, options.silence).await?);
            (None, first.await?)
        } else {
            actor.admit(open, first, &answers, relay).await?
        }
    } else {
        (None, first.await?)
    };
    let Some(first) = first else {
        if open.striped() {
            drop((answers, tree));
            up.end(read, options.silence).await;
        }
        return Ok(());
    };
    if open.roster() {
        if first.block != u32::MAX || first.bytes.is_empty() {
            return Err(ErrorKind::InvalidData.into());
        }
        tree.ready.retain(|node, _| first.includes(*node));
    }
    tree.start(open);
    if open.striped() {
        if !first.includes(node) {
            joined = None;
        } else if let Some(inbox) = &joined {
            let admitted = actor::Input::Admitted(inbox.clone());
            let _ = up.alive(async { Ok(inbox.send(admitted).await) }).await?;
        }
        let mut record = first;
        loop {
            if let Some(inbox) = &joined
                && up
                    .alive(async { Ok(inbox.send(actor::Input::Data(record.clone())).await) })
                    .await?
                    .is_err()
            {
                joined = None;
            }
            tree.local = joined.is_some();
            if record.block != u32::MAX || record.bytes.is_empty() {
                up.alive(tree.send(record)).await?;
            }
            let relay = tree.connected();
            let next = up.read(&mut tree, &mut read, open);
            tokio::pin!(next);
            let next = if let Some(inbox) = &joined {
                tokio::select! {
                    biased;
                    result = &mut next => result?,
                    _ = inbox.closed() => {
                        if !relay { break; }
                        joined = None;
                        // Children still need the prefix or body already read.
                        next.await?
                    }
                }
            } else {
                next.await?
            };
            let Some(next) = next else { break };
            if next.block == u32::MAX && !next.bytes.is_empty() {
                return Err(ErrorKind::InvalidData.into());
            }
            record = next;
        }
        drop((answers, tree));
        up.end(read, options.silence).await;
        return Ok(());
    }
    let mut data = (!open.group()).then_some(first);
    tree.local = sink.is_some();
    for block in 0..open.blocks() {
        let record = if let Some(first) = data.take() {
            first
        } else {
            let relay = tree.connected();
            let next = up.read(&mut tree, &mut read, open);
            let next = actor::run_or_cancel(&mut sink, node, &answers, relay, next).await?;
            let Some(record) = next else { return Ok(()) };
            tree.local = sink.is_some();
            record
        };
        if record.block != block {
            return Err(ErrorKind::InvalidData.into());
        }
        if let Some(reg) = &mut sink {
            let last = block + 1 == open.blocks();
            let result = reg
                .write(&mut up, &record, last, tree.connected(), options.silence)
                .await;
            if last || result.is_err() {
                let answer = if result.is_ok() {
                    Answer::Done(node)
                } else {
                    Answer::Lost(node)
                };
                tree.local = false;
                sink.take().unwrap().finish(open, result.as_ref());
                report(&up.answers, answer)?;
                if !tree.connected() {
                    return result;
                }
            }
        }
        let send = up.alive(tree.send(record));
        actor::run_or_cancel(&mut sink, node, &answers, true, send).await?;
        tree.local = sink.is_some();
    }
    up.alive(tree.finish()).await
}

#[cfg(test)]
mod tests;
