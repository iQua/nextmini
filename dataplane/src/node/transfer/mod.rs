//! A transfer owns its streams for the lifetime of one path.
#![cfg_attr(not(test), allow(dead_code))]

pub(crate) mod actor;
mod link;
mod tree;
mod wire;

use std::collections::BTreeSet;
use std::io::{self, ErrorKind};
use std::time::Duration;

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at, timeout, timeout_at};

use crate::node::FlowId;
use crate::node::connector::ConnectorMessage;
use crate::node::processor::ProcessorHandle;
pub(crate) use link::{arm, tcp};
use tree::Tree;
pub(crate) use wire::Opening;
use wire::{Answer, Record};

pub struct Route {
    pub header: crate::node::header::Header,
    pub id: FlowId,
    pub next: Vec<(u32, String)>,
}

pub(crate) async fn route(
    processors: &ProcessorHandle,
    flow: FlowId,
    pin: Option<usize>,
    key: u64,
    total: u64,
) -> Result<(Opening, Vec<(u32, String)>), String> {
    let (reply, route) = oneshot::channel();
    let request = ConnectorMessage::RouteTransfer(flow, pin, reply);
    processors
        .connector_message_sender()
        .send(request)
        .await
        .map_err(|_| "connector stopped")?;
    let route = route.await.map_err(|_| "connector stopped")??;
    let size = processors
        .config()
        .lossless_runtime_config
        .default_block_size;
    let size = u32::try_from(size).map_err(|_| "block size too large")?;
    let open = Opening::plain(route.header, route.id, key, total, size);
    open.check().map_err(|e| e.to_string())?;
    Ok((open, route.next))
}

const MAX_RECEIVERS: usize = 1024;

pub(crate) async fn dial(
    next: Vec<(u32, String)>,
    opts: Options,
) -> io::Result<Vec<(u32, link::Socket)>> {
    let mut connected = Vec::new();
    for (peer, addr) in next {
        match link::connect(&addr, opts).await {
            Ok(pair) => connected.push((peer, pair)),
            Err(error) => tracing::warn!(peer, %addr, %error, "Failed to open transfer hop"),
        }
    }
    Ok(connected)
}

pub(crate) async fn send(
    open: Opening,
    next: Vec<(u32, String)>,
    opts: Options,
) -> io::Result<Outcome> {
    let links = dial(next, opts).await?;
    source(
        open,
        &[open.header.destination],
        links,
        opts,
        synthetic(open),
    )
    .await
}

#[derive(Clone, Copy)]
pub(crate) struct Options {
    pub queue_records: usize,
    pub handshake: Duration,
    pub here: Duration,
    pub silence: Duration,
    pub ready: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            queue_records: 4,
            handshake: Duration::from_secs(5),
            here: Duration::from_secs(1),
            silence: Duration::from_secs(10),
            ready: Duration::from_secs(15),
        }
    }
}

impl Options {
    fn check(self, open: Opening) -> io::Result<()> {
        open.check()?;
        if open.symbols != 1
            || open.trees != 1
            || self.queue_records == 0
            || self.queue_records > u32::MAX as usize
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
    next: Vec<(u32, (R, W))>,
    options: Options,
    mut data: impl Iterator<Item = Bytes>,
) -> io::Result<Outcome>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    options.check(open)?;
    if receivers.is_empty() || receivers.len() > MAX_RECEIVERS {
        return Err(ErrorKind::InvalidInput.into());
    }
    let mut tree = Tree::new(open, next, options, None);
    let deadline = Instant::now() + options.ready;
    while !receivers.iter().all(|node| tree.ready.contains_key(node)) && tree.connected() {
        match timeout_at(deadline, tree.answer()).await {
            Ok(result) => result?,
            Err(_) => break,
        }
    }
    tree.ready.retain(|node, _| receivers.contains(node));
    tree.start();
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
    tree.finish().await?;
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

/// The reader drives the clock even while it waits for a branch. During local
/// use of a record it stops polling the clock, so a stuck sink falls silent.
struct Upstream {
    node: u32,
    bytes: u64,
    ticks: Interval,
    answers: mpsc::Sender<Answer>,
}

fn report(tx: &mpsc::Sender<Answer>, answer: Answer) -> io::Result<()> {
    tx.try_send(answer)
        .map_err(|_| ErrorKind::BrokenPipe.into())
}

impl Upstream {
    fn new(node: u32, mut w: impl AsyncWrite + Unpin + Send + 'static, opts: Options) -> Self {
        let (answers, mut rx) = mpsc::channel::<Answer>(2 * MAX_RECEIVERS + 16);
        tokio::spawn(async move {
            let mut done = false;
            while let Some(answer) = rx.recv().await {
                done |= matches!(answer, Answer::Done(_));
                let write = async {
                    answer.write(&mut w).await?;
                    w.flush().await
                };
                if !matches!(timeout(opts.silence, write).await, Ok(Ok(()))) {
                    return;
                }
            }
            if done {
                let _ = timeout(opts.silence, w.shutdown()).await;
            }
        });
        let mut ticks = interval_at(Instant::now() + opts.here, opts.here);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        Self {
            node,
            bytes: 0,
            ticks,
            answers,
        }
    }

    fn here(&self) -> io::Result<()> {
        report(&self.answers, Answer::Here(self.node, self.bytes))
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

pub(crate) async fn relay<R, W>(
    node: u32,
    mut open: Opening,
    (mut read, write): (
        impl AsyncRead + Unpin,
        impl AsyncWrite + Unpin + Send + 'static,
    ),
    next: impl Future<Output = io::Result<Vec<(u32, (R, W))>>>,
    options: Options,
) -> io::Result<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    options.check(open)?;
    if !open.header.advance() {
        return Err(ErrorKind::InvalidData.into());
    }
    let mut up = Upstream::new(node, write, options);
    let next = up.alive(next).await?;
    let mut tree = Tree::new(open, next, options, Some(up.answers.clone()));
    for block in 0..open.blocks() {
        let Some(record) = up.alive(tree.serve(Record::read(&mut read, open))).await? else {
            return Ok(());
        };
        let record = record?;
        if record.block != block {
            return Err(ErrorKind::InvalidData.into());
        }
        if block == 0 {
            tree.start();
        }
        up.bytes += record.bytes.len() as u64;
        up.alive(tree.send(record)).await?;
    }
    up.alive(tree.finish()).await
}

#[cfg(test)]
mod tests;
