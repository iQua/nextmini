//! One collector orders blocks from all paths. Its writer owns the registration
//! until the final flush, cancellation, or return of an unused registration.
use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use smallvec::SmallVec;
use tokio::time::{sleep, timeout};

use super::*;
use crate::node::transfer::fec::{BlockParams, Decoder};
use crate::node::transfer::wire::MAX_MISSING;

pub(in crate::node::transfer) enum Input {
    Path(mpsc::WeakSender<Answer>),
    /// The source counts on this receiver. The sender keeps the inbox open for
    /// trees that have not arrived yet, even if the path that sent it ends.
    Admitted(mpsc::Sender<Input>),
    Data(Record),
}

type Parts = SmallVec<Bytes, 1>;

#[derive(Default)]
struct Block {
    parts: BTreeMap<u32, Bytes>,
    complete: Option<Parts>,
}

impl Block {
    fn add(&mut self, open: Opening, record: Record) {
        let k = open.k();
        if self.complete.is_some() {
            return;
        }
        if open.symbols == 1 {
            self.complete = Some(SmallVec::from([record.bytes]));
            return;
        }
        let std::collections::btree_map::Entry::Vacant(slot) = self.parts.entry(record.symbol)
        else {
            return;
        };
        slot.insert(record.bytes);
        if self.parts.len() < k as usize {
            return;
        }
        if self.parts.keys().copied().take(k as usize).eq(0..k) {
            let parts = std::mem::take(&mut self.parts);
            self.complete = Some(parts.into_values().take(k as usize).collect());
        } else {
            let decoder =
                Decoder::from_block(BlockParams::new(k as usize, open.record_size() as usize));
            let parts = self
                .parts
                .iter()
                .map(|(&id, p)| decoder.coded_symbol(id, p.to_vec()))
                .collect::<Vec<_>>();
            let Ok(data) = decoder.decode(&parts) else {
                return;
            };
            self.complete = Some(SmallVec::from([data.source_symbols.concat().into()]));
            self.parts.clear();
        }
    }
}

async fn store(
    mut reg: Registration,
    open: Opening,
    silence: Duration,
    mut blocks: mpsc::Receiver<Parts>,
) -> (Registration, Option<io::Result<()>>) {
    let write = async {
        let sink = reg.sink.writer();
        for block in 0..open.blocks() {
            // Losing the input is different from a sink reporting UnexpectedEof.
            let Some(parts) = blocks.recv().await else {
                return Ok(None);
            };
            let mut left = open.block_len(block);
            for part in parts {
                let mut rest = &part[..left.min(part.len())];
                while !rest.is_empty() {
                    let n = timeout(silence, sink.write(rest)).await??;
                    if n == 0 {
                        return Err(ErrorKind::WriteZero.into());
                    }
                    rest = &rest[n..];
                    left -= n;
                }
            }
            if left != 0 {
                return Err(ErrorKind::InvalidData.into());
            }
        }
        timeout(silence, sink.flush()).await??;
        Ok(Some(()))
    };
    let result = tokio::select! {
        biased;
        _ = reg.end.closed() => Err(io::Error::from(ErrorKind::Interrupted)),
        result = write => result,
    };
    (reg, result.transpose())
}

pub(super) async fn run(
    actor: Actor,
    open: Opening,
    silence: Duration,
    mut rx: mpsc::Receiver<Input>,
    mut offered: oneshot::Receiver<Registration>,
) {
    let node = actor.node;
    let limit = sleep(silence);
    tokio::pin!(limit);
    let mut paths = vec![];
    let reg = loop {
        tokio::select! {
            biased;
            result = &mut offered => match result {
                Ok(reg) => {
                    let Some(reg) = reg.prepare(open.total) else { return };
                    break reg;
                }
                Err(_) => return,
            },
            input = rx.recv() => match input {
                Some(Input::Path(tx)) => paths.push((tx, 0)),
                _ => {
                    offered.close();
                    if let Ok(reg) = offered.try_recv() {
                        let _ = actor.requests.send(Request::Restore(open.key, reg)).await;
                    }
                    return;
                }
            }
        }
    };
    let mut admitted = false;
    let mut next = 0;
    let mut blocks = BTreeMap::<u32, Block>::new();
    let mut round = 0;
    let mut missing = Vec::new();
    let depth = ((512 << 10) / open.block_size).clamp(1, 4);
    let (tx, queue) = mpsc::channel(depth as usize);
    let writer = tokio::spawn(store(reg, open, silence, queue));
    let work = async {
        for (path, _) in &paths {
            if let Some(tx) = path.upgrade() {
                let _ = report(&tx, Answer::Ready(node));
            }
        }
        // The source opens all trees together. Blocks already stored can't go to
        // another collector, so wait here for the trees that open late.
        let mut open_inbox = None;
        loop {
            if paths.len() >= open.trees as usize {
                open_inbox = None;
            }
            let input = tokio::select! {
                biased;
                input = rx.recv() => input,
                () = &mut limit, if open_inbox.is_some() => {
                    open_inbox = None;
                    continue;
                }
            };
            let Some(input) = input else { return };
            let r = match input {
                Input::Admitted(tx) => {
                    admitted = true;
                    open_inbox = Some(tx);
                    continue;
                }
                Input::Path(tx) => {
                    if let Some(up) = tx.upgrade() {
                        let _ = report(&up, Answer::Ready(node));
                    }
                    paths.push((tx, 0));
                    continue;
                }
                Input::Data(r) => r,
            };
            admitted = true;
            if r.block == u32::MAX {
                if !r.bytes.is_empty() || r.symbol < round {
                    continue;
                }
                if r.symbol > round {
                    round = r.symbol;
                    missing = (next..open.blocks())
                        .filter_map(|id| {
                            let b = blocks.get(&id);
                            if b.is_some_and(|b| b.complete.is_some()) {
                                return None;
                            }
                            let got = b.map_or(0, |b| b.parts.len() as u32);
                            Some((id, open.k().saturating_sub(got).max(1)))
                        })
                        .take(MAX_MISSING as usize)
                        .collect::<Vec<_>>();
                }
                for (path, last) in &mut paths {
                    if *last < round
                        && let Some(tx) = path.upgrade()
                    {
                        let _ = report(&tx, Answer::Missing(node, round, missing.clone()));
                        *last = round;
                    }
                }
                continue;
            }
            if r.block < next {
                continue;
            }
            blocks.entry(r.block).or_default().add(open, r);
            while let Some(parts) = blocks.get_mut(&next).and_then(|b| b.complete.take()) {
                blocks.remove(&next);
                if tx.send(parts).await.is_err() {
                    return;
                }
                next += 1;
            }
            if next == open.blocks() {
                return;
            }
        }
    };
    // A failed write must also stop a collector waiting for the next record.
    tokio::select! {
        _ = tx.closed() => {}
        () = work => {}
    }
    drop(tx);
    let stored = if let Ok((reg, result)) = writer.await {
        if !admitted && !reg.end.is_closed() {
            let _ = actor.requests.send(Request::Restore(open.key, reg)).await;
            return;
        }
        let Some(result) = result else { return };
        reg.finish(open, result.as_ref());
        result.is_ok()
    } else {
        false
    };
    for (path, _) in paths {
        if let Some(tx) = path.upgrade() {
            let _ = report(
                &tx,
                if stored {
                    Answer::Done(node)
                } else {
                    Answer::Lost(node)
                },
            );
        }
    }
}
