//! The sender owns all trees. It reserves an outgoing slot on each branch
//! of one eligible tree before it builds the next record.
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::poll_fn;
use std::io::{self, ErrorKind};
use std::pin::{Pin, pin};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::join_all;
use nextmini_messages::TokenBucketSpec;
use tokio::time::{Instant, Sleep, sleep};

use super::{Answer, Link, Opening, Options, Outcome, Peer, Record, Tree, dial};
use crate::node::scheduler::token_bucket::TokenBucket;
use crate::node::session::{
    fec::{BlockParams, Encoder},
    plan::BlockPlan,
    sender::BlockSource,
};

struct Path {
    tree: Tree,
    open: Opening,
    marked: u32,
    records: u64,
    extras: u64,
    blocked: Option<Instant>,
    waited: Duration,
}

impl Path {
    fn room(&mut self, cx: &mut Context<'_>) -> bool {
        if self.tree.room(cx) {
            if let Some(t) = self.blocked.take() {
                self.waited += t.elapsed();
            }
            return true;
        }
        self.blocked.get_or_insert_with(Instant::now);
        false
    }
}

impl Drop for Path {
    fn drop(&mut self) {
        let waited = self.waited + self.blocked.map_or(Duration::ZERO, |t| t.elapsed());
        tracing::info!(
            node_id = self.open.header.source,
            transfer = self.open.header.label,
            tree = self.open.header.path & 255,
            records = self.records,
            extra_symbols = self.extras,
            seconds_without_room = waited.as_secs_f64(),
            "Lossless transfer tree"
        );
    }
}

#[derive(Default)]
struct Round {
    number: u32,
    answered: BTreeSet<u32>,
    need: BTreeMap<u32, BTreeMap<u32, u32>>,
    // Credit extras that reached a receiver before its answer arrived.
    sent: HashMap<(u32, u32), u32>,
}

impl Round {
    fn request(&mut self, node: u32, round: u32, pairs: Vec<(u32, u32)>) {
        if round != self.number || round == 0 || !self.answered.insert(node) {
            return;
        }
        for (block, count) in pairs {
            let credit = self.sent.get(&(node, block)).copied().unwrap_or(0);
            if count > credit {
                self.need
                    .entry(block)
                    .or_default()
                    .insert(node, count - credit);
            }
        }
    }

    fn repair(&mut self, block: u32, tree: &Tree) {
        let need = self.need.get_mut(&block).unwrap();
        for &node in tree.ready.keys() {
            if !self.answered.contains(&node) {
                *self.sent.entry((node, block)).or_default() += 1;
            }
            if let Some(n) = need.get_mut(&node) {
                *n -= 1;
                if *n == 0 {
                    need.remove(&node);
                }
            }
        }
    }
}

struct Sender {
    paths: Vec<Path>,
    live: BTreeSet<u32>,
    done: BTreeSet<u32>,
    deadline: Pin<Box<Sleep>>,
    next: usize,
    round: Round,
}

impl Sender {
    fn update(&mut self, cx: &mut Context<'_>, cloud: bool, issuing: bool) -> io::Result<()> {
        let expired = self.deadline.as_mut().poll(cx).is_ready();
        for p in &mut self.paths {
            while p.tree.connected() {
                let Poll::Ready(answer) = pin!(p.tree.answer(|n| self.live.contains(&n))).poll(cx)
                else {
                    break;
                };
                if let Some(Answer::Missing(n, round, pairs)) = answer? {
                    self.round.request(n, round, pairs);
                }
            }
            if !issuing {
                self.done.append(&mut p.tree.done);
            }
        }
        self.live.retain(|n| {
            let mut routes = self.paths.iter().map(|p| {
                p.tree.ready.contains_key(n) || (!p.tree.started && p.tree.connected() && !expired)
            });
            !self.done.contains(n)
                && if cloud {
                    routes.all(|ok| ok)
                } else {
                    routes.any(|ok| ok)
                }
        });
        for p in &mut self.paths {
            let before = p.tree.ready.len();
            p.tree.ready.retain(|node, _| self.live.contains(node));
            if p.tree.started {
                if p.tree.ready.len() < before {
                    p.tree.prune();
                }
            } else if expired || !p.tree.connected() || p.tree.ready.len() == self.live.len() {
                p.tree.start(p.open);
            }
        }
        Ok(())
    }

    fn choose(
        &mut self,
        cx: &mut Context<'_>,
        source: Option<u32>,
        stripes: &[u16],
    ) -> Poll<io::Result<Option<(usize, u32)>>> {
        let cloud = !stripes.is_empty();
        self.update(cx, cloud, source.is_some())?;
        if self.live.is_empty() {
            return Poll::Ready(Ok(None));
        }
        let best = self
            .paths
            .iter()
            .map(|p| {
                if p.tree.started {
                    p.tree.ready.len()
                } else {
                    self.live.len()
                }
            })
            .max()
            .unwrap();
        if source.is_none() && !cloud {
            while let Some(mut entry) = self.round.need.first_entry() {
                entry.get_mut().retain(|node, _| self.live.contains(node));
                if !entry.get().is_empty() {
                    break;
                }
                entry.remove();
            }
            if self.round.number == 0
                || (self.round.need.is_empty() && self.live.is_subset(&self.round.answered))
            {
                self.round = Round {
                    number: self
                        .round
                        .number
                        .checked_add(1)
                        .ok_or(ErrorKind::InvalidData)?,
                    ..Default::default()
                };
            }
            for p in &mut self.paths {
                if p.tree.started
                    && !p.tree.ready.is_empty()
                    && p.marked != self.round.number
                    && p.room(cx)
                {
                    p.marked = self.round.number;
                    p.tree.submit(Record {
                        block: u32::MAX,
                        symbol: p.marked,
                        bytes: Bytes::new(),
                    });
                }
            }
        }
        let count = self.paths.len();
        for offset in 0..count {
            let i = (self.next + offset) % count;
            let p = &mut self.paths[i];
            if !p.tree.started || p.tree.ready.is_empty() {
                continue;
            }
            let block = match source {
                Some(b)
                    if cloud
                        && (p.open.header.path & 255) as u16
                            == stripes[b as usize % stripes.len()] =>
                {
                    b
                }
                Some(b) if !cloud && p.tree.ready.len() == best => b,
                None if let Some((&b, need)) = self.round.need.first_key_value()
                    && p.marked == self.round.number
                    && need.keys().any(|n| p.tree.ready.contains_key(n)) =>
                {
                    b
                }
                _ => continue,
            };
            if p.room(cx) {
                self.next = (i + 1) % count;
                return Poll::Ready(Ok(Some((i, block))));
            }
        }
        Poll::Pending
    }

    async fn distribute(
        &mut self,
        source: BlockSource,
        stripes: &[u16],
        mut bucket: Option<TokenBucket>,
    ) -> io::Result<()> {
        let open = self.paths[0].open;
        let plan =
            BlockPlan::new(open.total, open.block_size as usize).map_err(io::Error::other)?;
        let k = open.k();
        let size = open.record_size() as usize;
        let payload = |id: u32| {
            let block = source.block_payload(plan.block_span(id.into()).unwrap());
            if open.symbols == 1 || block.len() == k as usize * size {
                return block;
            }
            let mut data = block.to_vec();
            data.resize(k as usize * size, 0);
            data.into()
        };
        let mut block = 0;
        let mut symbol = 0;
        let mut data = Bytes::new();
        let mut encoders = HashMap::new();
        loop {
            let original = (block < open.blocks()).then_some(block);
            let Some((idx, b)) = poll_fn(|cx| self.choose(cx, original, stripes)).await? else {
                return Ok(());
            };
            let p = &mut self.paths[idx];
            let record = if original.is_some() {
                if symbol == 0 {
                    data = payload(block);
                }
                let start = symbol as usize * size;
                let bytes = data.slice(start..(start + size).min(data.len()));
                let r = Record {
                    block,
                    symbol,
                    bytes,
                };
                symbol += 1;
                if symbol == k {
                    symbol = 0;
                    block += 1;
                }
                r
            } else {
                let (encoder, id) = encoders.entry(b).or_insert_with(|| {
                    let params = BlockParams::new(k as usize, size, 0);
                    (Encoder::from_block(params, &payload(b)).unwrap(), k)
                });
                let bytes = encoder
                    .coded_symbol(*id)
                    .ok_or(ErrorKind::InvalidData)?
                    .into();
                let r = Record {
                    block: b,
                    symbol: *id,
                    bytes,
                };
                *id += 1;
                self.round.repair(b, &p.tree);
                p.extras += 1;
                r
            };
            if let Some(bucket) = &mut bucket {
                bucket.wait_for_record(record.bytes.len()).await?;
            }
            p.records += 1;
            p.tree.submit(record);
        }
    }
}

pub(crate) async fn send(
    routes: Vec<(Opening, Vec<(Peer, Link)>)>,
    names: &[u32],
    opts: Options,
    data: BlockSource,
    stripes: &[u16],
    pacing: Option<TokenBucketSpec>,
    stop: impl Future,
) -> io::Result<Outcome> {
    let mut done = BTreeSet::new();
    let connect = join_all(routes.into_iter().map(|(open, next)| async move {
        opts.check(open)?;
        let links = dial(next, opts).await?;
        Ok(Path {
            tree: Tree::new(open, links, opts, None),
            open,
            marked: 0,
            records: 0,
            extras: 0,
            blocked: None,
            waited: Duration::ZERO,
        })
    }));
    tokio::pin!(stop);
    let live = names.iter().copied().collect::<BTreeSet<_>>();
    tokio::select! {
        paths=connect=>{
            let paths=paths.into_iter().collect::<io::Result<Vec<_>>>()?;
            if paths.is_empty(){return Err(ErrorKind::InvalidInput.into());}
            let mut source=Sender{paths,live:live.clone(),done:BTreeSet::new(),deadline:Box::pin(sleep(opts.ready)),next:0,round:Round::default()};
            tokio::select!{
                result=source.distribute(data,stripes,pacing.map(TokenBucket::new))=>result?,
                _=&mut stop=>{}
            }
            done=source.done;
        }
        _=&mut stop=>{}
    }
    Ok(Outcome {
        lost: &live - &done,
        done,
    })
}
