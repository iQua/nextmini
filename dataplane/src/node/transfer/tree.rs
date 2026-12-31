use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, ErrorKind};

use nextmini_messages::TokenBucketSpec;
use tokio::io::{AsyncRead, AsyncWriteExt};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Duration, Instant, timeout};
use tokio_util::task::AbortOnDropHandle;

use super::{
    Answer, MAX_RECEIVERS, Opening, Options, PLAIN_BLOCK, Record, grant_size, link, report,
};
use crate::node::controller::reporter::{ControllerReporterHandle, FlowMetric};
use crate::node::scheduler::token_bucket::TokenBucket;

type Event = (usize, Option<Answer>);
type Grants = mpsc::Sender<(usize, oneshot::Sender<usize>)>;

pub(crate) struct Limiter {
    pub grants: Grants,
    pub changes: watch::Sender<TokenBucketSpec>,
}

impl Limiter {
    pub fn new(spec: TokenBucketSpec) -> Self {
        let (changes, mut updates) = watch::channel(spec.clone());
        let (grants, mut requests) = mpsc::channel::<(usize, oneshot::Sender<usize>)>(64);
        tokio::spawn(async move {
            let mut burst = grant_size(&spec);
            let mut bucket = TokenBucket::new(spec);
            while let Some((bytes, mut reply)) = requests.recv().await {
                if matches!(updates.has_changed(), Ok(true)) {
                    let spec = updates.borrow_and_update().clone();
                    burst = grant_size(&spec);
                    bucket = TokenBucket::new(spec);
                }
                let bytes = bytes.min(burst);
                tokio::select! {
                    _ = reply.closed() => {}
                    result = bucket.wait_for_record(bytes) => if result.is_ok() { let _ = reply.send(bytes); }
                }
            }
        });
        Self { grants, changes }
    }
}

#[derive(Clone, Default)]
pub(crate) struct Peer {
    pub id: u32,
    // Only a relay's outgoing TCP hop has a separate writer runtime.
    pub runtime: Option<Handle>,
    pub rate: Option<Grants>,
    pub pacing: Option<TokenBucketSpec>,
    pub metrics: Option<(usize, ControllerReporterHandle)>,
}

struct Hop {
    records: mpsc::Sender<Record>,
    #[cfg(any(feature = "python-extension", test))]
    room: Option<tokio_util::sync::PollSender<Record>>,
    close: oneshot::Sender<()>,
    _reader: AbortOnDropHandle<()>,
    can_complete: bool,
}

impl Hop {
    fn start(
        slot: usize,
        target: Peer,
        (mut read, mut write): (impl AsyncRead + Unpin + Send + 'static, impl link::Output),
        open: Opening,
        opts: Options,
        events: mpsc::Sender<Event>,
    ) -> Self {
        let queued = opts.depth(open);
        let (records, mut queue) = mpsc::channel::<Record>(queued);
        let (close, end) = oneshot::channel();
        let (here, mut progress) = watch::channel(0u64);
        let peer = target.id;
        let failed = events.clone();
        let runtime = target.runtime.clone().unwrap_or_else(|| write.runtime());
        runtime.spawn(async move {
            let mut sent = 0;
            let mut reported = 0;
            let mut last = Instant::now();
            let mut flush = |total: u64| {
                if let Some((local, reporter)) = &target.metrics
                    && total > reported
                {
                    reporter.send(vec![FlowMetric {
                        flow_id: open.endpoints | u128::from(open.header.label),
                        local_node_id: *local,
                        remote_node_id: peer as usize,
                        bytes: (total - reported) as usize,
                    }]);
                    reported = total;
                }
            };
            let send = async {
                open.write(&mut write, opts.handshake).await?;
                if open.roster() {
                    let names = queue.recv().await.ok_or(ErrorKind::BrokenPipe)?;
                    Record::write_many(&[names], &mut write).await?;
                    write.flush().await?;
                }
                let (limit, step) = if opts.quic {
                    (open.flight(write.scale()), open.flight(1) as usize)
                } else {
                    (u64::MAX, usize::MAX)
                };
                let owned = !open.striped() && open.block_size as usize >= PLAIN_BLOCK;
                let mut read = 0;
                let mut pacing = target.pacing.map(TokenBucket::new);
                // Never combine grants or save up records for a later burst.
                let depth = if pacing.is_none() && target.rate.is_none() {
                    queued
                } else {
                    1
                };
                let mut batch = Vec::with_capacity(depth);
                loop {
                    // Send the records that fit now. If the next full block
                    // would not fit, check that record (possibly a short tail)
                    // against Here on its own.
                    let room = (read + limit - sent) / u64::from(open.record_size());
                    let take = room.clamp(1, depth as u64) as usize;
                    batch.clear();
                    if queue.recv_many(&mut batch, take).await == 0 {
                        break;
                    }
                    let size = batch.iter().map(|r| r.bytes.len()).sum::<usize>();
                    if let Some(bucket) = &mut pacing {
                        bucket.wait_for_record(size).await?;
                    }
                    let mut offset = 0;
                    loop {
                        let mut n = (size - offset).min(limit as usize);
                        if let Some(rate) = &target.rate {
                            // A part that crosses a step of the receiver could wait
                            // for bytes that it has not counted yet.
                            n = n.min(step - offset % step);
                            let (grant, ready) = oneshot::channel();
                            rate.send((n, grant))
                                .await
                                .map_err(|_| ErrorKind::BrokenPipe)?;
                            n = ready.await.map_err(io::Error::other)?;
                        }
                        let end = sent + n as u64;
                        if end > read + limit {
                            read = *progress
                                .wait_for(|n| *n >= end - limit)
                                .await
                                .map_err(io::Error::other)?;
                            if read > sent {
                                return Err(ErrorKind::InvalidData.into());
                            }
                        }
                        if n < size {
                            if offset == 0 {
                                write.write_all(&batch[0].prefix()).await?;
                            }
                            let part = offset..offset + n;
                            if owned && let Some(stream) = write.quic_send() {
                                stream.send(batch[0].bytes.slice(part)).await?;
                            } else {
                                write.write_all(&batch[0].bytes[part]).await?;
                            }
                            write.flush().await?;
                        } else if owned && let Some(stream) = write.quic_send() {
                            // s2n retains each block until acknowledged. Only copy the prefix.
                            for record in &mut batch {
                                let prefix = bytes::Bytes::copy_from_slice(&record.prefix());
                                let data = std::mem::take(&mut record.bytes);
                                stream.send_vectored(&mut [prefix, data]).await?;
                            }
                        } else {
                            Record::write_many(&batch, &mut write).await?;
                        }
                        sent = end;
                        offset += n;
                        if offset == size {
                            break;
                        }
                    }
                    if target.metrics.is_some() && last.elapsed() >= Duration::from_secs(1) {
                        flush(sent);
                        last = Instant::now();
                    }
                    if queue.is_empty() {
                        write.flush().await?;
                    }
                }
                io::Result::Ok(())
            };
            // Dropping a hop interrupts even a blocked write. Only a validated
            // Done lets the writer disarm the reset and send FIN.
            tokio::select! {
                done = end => if done.is_ok() {
                    let _ = timeout(opts.silence, write.shutdown()).await;
                },
                Err(_) = send => { let _ = failed.send((slot, None)).await; }
            }
            flush(sent);
        });
        // Only the TCP writer moves. The socket stays on its original driver.
        let reader_runtime = if opts.quic {
            runtime
        } else {
            Handle::current()
        };
        let reader = reader_runtime.spawn(async move {
            while let Ok(Ok(answer)) = timeout(opts.silence, Answer::read(&mut read, open)).await {
                if let Answer::Here(node, bytes) = answer {
                    if node != peer
                        || (open.symbols == 1 && bytes > open.total)
                        || bytes < *here.borrow()
                    {
                        break;
                    }
                    here.send_replace(bytes);
                } else if events.send((slot, Some(answer))).await.is_err() {
                    break;
                }
            }
            let _ = events.send((slot, None)).await;
        });
        Self {
            records,
            #[cfg(any(feature = "python-extension", test))]
            room: None,
            close,
            _reader: AbortOnDropHandle::new(reader),
            can_complete: open.striped(),
        }
    }
}

pub(super) struct Tree {
    hops: Vec<Option<Hop>>,
    events: mpsc::Receiver<Event>,
    parent: Option<mpsc::Sender<Answer>>,
    pub ready: BTreeMap<u32, usize>,
    // Missing answers passed on for each receiver since the last round marker.
    asked: BTreeMap<u32, u8>,
    pub done: BTreeSet<u32>,
    // Nodes that have given their final answer. None of them is admitted again.
    over: BTreeSet<u32>,
    pub local: bool,
    pub started: bool,
    several: bool,
    blocks: u32,
}

impl Tree {
    pub fn new<R, W>(
        open: Opening,
        next: Vec<(Peer, (R, W))>,
        opts: Options,
        parent: Option<mpsc::Sender<Answer>>,
    ) -> Self
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: link::Output,
    {
        let (tx, events) = mpsc::channel(64);
        let hops = next
            .into_iter()
            .enumerate()
            .map(|(i, (peer, pair))| Some(Hop::start(i, peer, pair, open, opts, tx.clone())))
            .collect();
        Self {
            hops,
            events,
            parent,
            ready: BTreeMap::new(),
            asked: BTreeMap::new(),
            done: BTreeSet::new(),
            over: BTreeSet::new(),
            local: false,
            started: false,
            several: open.trees > 1,
            blocks: open.blocks(),
        }
    }

    pub fn connected(&self) -> bool {
        self.hops.iter().any(Option::is_some)
    }

    /// A receiver lost on another stripe may no longer need this branch.
    /// Drop its writer even when it is still waiting for a rate grant.
    pub fn prune(&mut self) {
        for (i, hop) in self.hops.iter_mut().enumerate() {
            if !self.ready.values().any(|&slot| slot == i) {
                *hop = None;
            }
        }
    }

    /// The first record closes admission. A branch still waiting for a
    /// registration must never hold up the receivers that joined in time.
    pub fn start(&mut self, open: Opening) {
        self.started = true;
        self.prune();
        for (i, hop) in self.hops.iter_mut().enumerate() {
            if open.roster()
                && let Some(hop) = hop
            {
                // The queue is empty until this point. Confirm exactly which Ready
                // answers reached the source before any payload goes down the tree.
                let names = self
                    .ready
                    .iter()
                    .filter(|(_, slot)| **slot == i)
                    .flat_map(|(node, _)| node.to_be_bytes())
                    .collect::<Vec<_>>();
                // A closed writer reports its own loss through events.
                let _ = hop.records.try_send(Record {
                    block: u32::MAX,
                    symbol: 0,
                    bytes: names.into(),
                });
            }
        }
    }

    fn notify(&self, answer: Answer) -> io::Result<()> {
        if let Some(tx) = &self.parent {
            report(tx, answer)?;
        }
        Ok(())
    }

    pub async fn answer(&mut self, requested: impl Fn(u32) -> bool) -> io::Result<Option<Answer>> {
        let (i, answer) = self.events.recv().await.ok_or(ErrorKind::BrokenPipe)?;
        let Some(hop) = &self.hops[i] else {
            return Ok(None);
        };
        // Ignore a claim that cannot be admitted. Reserve space upstream for
        // each final answer, the local registration and heartbeats.
        if let Some(Answer::Ready(node)) = answer
            && (self.started
                || !requested(node)
                || self.ready.contains_key(&node)
                || self.over.contains(&node)
                || self.ready.len().max(self.over.len()) >= MAX_RECEIVERS
                || self
                    .parent
                    .as_ref()
                    .is_some_and(|tx| tx.capacity() <= self.ready.len() + 16))
        {
            return Ok(None);
        }
        // With several trees, a receiver can end a round or the whole transfer
        // before this tree gets its first record.
        let valid = self.started || self.several;
        match answer {
            Some(Answer::Done(node) | Answer::Lost(node) | Answer::Missing(node, ..))
                if valid && !self.ready.contains_key(&node) =>
            {
                return Ok(None);
            }
            Some(Answer::Ready(node)) => {
                self.ready.insert(node, i);
                self.notify(Answer::Ready(node))?;
            }
            Some(msg @ Answer::Missing(node, ..)) if valid && self.ready.get(&node) == Some(&i) => {
                let Some(tx) = &self.parent else {
                    return Ok(Some(msg));
                };
                // A receiver answers each round once, on every path. Drop what
                // exceeds that or needs the space kept for final answers.
                let asked = self.asked.entry(node).or_default();
                if *asked < 4 && tx.capacity() > self.ready.len() + 16 {
                    *asked += 1;
                    let _ = report(tx, msg);
                }
                return Ok(None);
            }
            Some(Answer::Done(node))
                if valid && hop.can_complete && self.ready.get(&node) == Some(&i) =>
            {
                self.ready.remove(&node);
                self.done.insert(node);
                self.over.insert(node);
                self.notify(Answer::Done(node))?;
            }
            Some(Answer::Lost(node)) if self.ready.get(&node) == Some(&i) => {
                self.ready.remove(&node);
                self.over.insert(node);
                self.notify(Answer::Lost(node))?;
            }
            _ => {
                self.hops[i] = None;
                let lost = self.ready.extract_if(.., |_, slot| *slot == i);
                for (node, _) in lost {
                    if let Some(tx) = &self.parent {
                        report(tx, Answer::Lost(node))?;
                    }
                }
            }
        }
        if self.started
            && !self.ready.values().any(|&slot| slot == i)
            && let Some(hop) = self.hops[i].take()
            && matches!(answer, Some(Answer::Done(_)))
        {
            let _ = hop.close.send(());
        }
        Ok(None)
    }

    /// Keep processing answers while a read or a place in a queue is pending.
    pub async fn serve<T>(&mut self, work: impl Future<Output = T>) -> io::Result<Option<T>> {
        tokio::pin!(work);
        while self.connected() || self.local {
            tokio::select! {
                result = self.answer(|_| true), if self.connected() => { result?; },
                result = &mut work => return Ok(Some(result)),
            }
        }
        Ok(None)
    }

    // Reserve the same queue the relay uses. Partial reservations belong to
    // this tree alone and are reused on the next poll.
    #[cfg(any(feature = "python-extension", test))]
    pub fn room(&mut self, cx: &mut std::task::Context<'_>) -> bool {
        self.hops.iter_mut().flatten().all(|hop| {
            let room = hop
                .room
                .get_or_insert_with(|| tokio_util::sync::PollSender::new(hop.records.clone()));
            matches!(room.poll_reserve(cx), std::task::Poll::Ready(Ok(())))
        })
    }

    #[cfg(any(feature = "python-extension", test))]
    pub fn submit(&mut self, record: Record) {
        for hop in self.hops.iter_mut().flatten() {
            hop.can_complete |= record.block.checked_add(1) == Some(self.blocks);
            let _ = hop.room.as_mut().unwrap().send_item(record.clone());
        }
    }

    pub async fn send(&mut self, record: Record) -> io::Result<()> {
        if record.block == u32::MAX {
            self.asked.clear();
        }
        for i in 0..self.hops.len() {
            let Some(hop) = &self.hops[i] else {
                continue;
            };
            let tx = hop.records.clone();
            if let Some(Ok(())) = self.serve(tx.send(record.clone())).await?
                && let Some(hop) = &mut self.hops[i]
            {
                hop.can_complete |= record.block.checked_add(1) == Some(self.blocks);
            }
        }
        Ok(())
    }

    pub async fn finish(&mut self) -> io::Result<()> {
        while !self.ready.is_empty() {
            self.answer(|_| true).await?;
        }
        Ok(())
    }
}
