//! A registration is owned by one collector, including when the receiver
//! forwards records on some of its paths.
use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use tokio::time::timeout;

use super::*;
use crate::node::session::fec::{BlockParams, Decoder};
use crate::node::transfer::wire::MAX_MISSING;

pub(in crate::node::transfer) enum Input {
    Path(mpsc::WeakSender<Answer>),
    Data(Record),
}

#[derive(Default)]
struct Block {
    parts: BTreeMap<u32, Bytes>,
    complete: Option<Bytes>,
}

impl Block {
    fn add(&mut self, open: Opening, record: Record) {
        let k = open.k();
        if self.complete.is_some() {
            return;
        }
        if open.symbols == 1 {
            self.complete = Some(record.bytes);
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
        let mut data = if self.parts.keys().copied().take(k as usize).eq(0..k) {
            let mut data = Vec::with_capacity((open.record_size() * k) as usize);
            for part in self.parts.values().take(k as usize) {
                data.extend_from_slice(part);
            }
            data
        } else {
            let decoder =
                Decoder::from_block(BlockParams::new(k as usize, open.record_size() as usize, 0));
            let parts = self
                .parts
                .iter()
                .map(|(&id, p)| decoder.coded_symbol(id, p.to_vec()))
                .collect::<Vec<_>>();
            let Ok(data) = decoder.decode(&parts) else {
                return;
            };
            data.source_symbols.concat()
        };
        data.truncate(open.block_len(record.block));
        self.complete = Some(data.into());
        self.parts.clear();
    }
}

pub(super) async fn run(
    actor: Actor,
    open: Opening,
    silence: Duration,
    mut rx: mpsc::Receiver<Input>,
    mut offered: oneshot::Receiver<Registration>,
) {
    let node = actor.node;
    let mut paths = vec![];
    let mut reg = loop {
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
    let work = async {
        let sink = reg.sink.writer();
        for (path, _) in &paths {
            if let Some(tx) = path.upgrade() {
                let _ = report(&tx, Answer::Ready(node));
            }
        }
        while let Some(input) = rx.recv().await {
            let r = match input {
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
            while let Some(bytes) = blocks.get_mut(&next).and_then(|b| b.complete.take()) {
                blocks.remove(&next);
                let mut rest = bytes.as_ref();
                while !rest.is_empty() {
                    let n = timeout(silence, sink.write(rest)).await??;
                    if n == 0 {
                        return Err(ErrorKind::WriteZero.into());
                    }
                    rest = &rest[n..];
                }
                next += 1;
            }
            if next == open.blocks() {
                return timeout(silence, sink.flush()).await?;
            }
        }
        Err(ErrorKind::UnexpectedEof.into())
    };
    let result = tokio::select! {
        _ = reg.end.closed() => Err(io::Error::from(ErrorKind::Interrupted)),
        result = work => result,
    };
    if !admitted && !reg.end.is_closed() {
        let _ = actor.requests.send(Request::Restore(open.key, reg)).await;
        return;
    }
    if result
        .as_ref()
        .is_err_and(|e| e.kind() == ErrorKind::UnexpectedEof)
    {
        return;
    }
    reg.finish(open, result.as_ref());
    for (path, _) in paths {
        if let Some(tx) = path.upgrade() {
            let _ = report(
                &tx,
                if result.is_ok() {
                    Answer::Done(node)
                } else {
                    Answer::Lost(node)
                },
            );
        }
    }
}
