use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, ErrorKind};

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::timeout;
use tokio_util::task::AbortOnDropHandle;

use super::{Answer, MAX_RECEIVERS, Opening, Options, Record, report};

type Event = (usize, Option<Answer>);

struct Hop {
    records: mpsc::Sender<Record>,
    close: oneshot::Sender<()>,
    _reader: AbortOnDropHandle<()>,
    sent_last: bool,
}

impl Hop {
    fn start(
        slot: usize,
        peer: u32,
        (mut read, mut write): (
            impl AsyncRead + Unpin + Send + 'static,
            impl AsyncWrite + Unpin + Send + 'static,
        ),
        open: Opening,
        opts: Options,
        events: mpsc::Sender<Event>,
    ) -> Self {
        let (records, mut queue) = mpsc::channel::<Record>(opts.queue_records);
        let (close, end) = oneshot::channel();
        let (here, mut progress) = watch::channel(0u64);
        let failed = events.clone();
        tokio::spawn(async move {
            let send = async {
                open.write(&mut write, opts.handshake).await?;
                let limit = if opts.quic {
                    super::flight(open.block_size)
                } else {
                    open.total
                };
                let mut sent = 0;
                let mut read = 0;
                while let Some(record) = queue.recv().await {
                    let end = sent + record.bytes.len() as u64;
                    if end > read + limit {
                        read = *progress
                            .wait_for(|n| end <= n + limit)
                            .await
                            .map_err(io::Error::other)?;
                        if read > sent {
                            return Err(ErrorKind::InvalidData.into());
                        }
                    }
                    record.write(&mut write).await?;
                    sent = end;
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
        });
        let reader = tokio::spawn(async move {
            while let Ok(Ok(answer)) = timeout(opts.silence, Answer::read(&mut read, open)).await {
                if let Answer::Here(node, bytes) = answer {
                    if node != peer || bytes > open.total || bytes < *here.borrow() {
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
            close,
            _reader: AbortOnDropHandle::new(reader),
            sent_last: false,
        }
    }
}

pub(super) struct Tree {
    hops: Vec<Option<Hop>>,
    events: mpsc::Receiver<Event>,
    parent: Option<mpsc::Sender<Answer>>,
    pub ready: BTreeMap<u32, usize>,
    pub done: BTreeSet<u32>,
    started: bool,
    blocks: u32,
}

impl Tree {
    pub fn new<R, W>(
        open: Opening,
        next: Vec<(u32, (R, W))>,
        opts: Options,
        parent: Option<mpsc::Sender<Answer>>,
    ) -> Self
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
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
            done: BTreeSet::new(),
            started: false,
            blocks: open.blocks(),
        }
    }

    pub fn connected(&self) -> bool {
        self.hops.iter().any(Option::is_some)
    }

    /// The first record closes admission. A branch still waiting for a
    /// registration must never hold up the receivers that joined in time.
    pub fn start(&mut self) {
        self.started = true;
        for (i, hop) in self.hops.iter_mut().enumerate() {
            if !self.ready.values().any(|&slot| slot == i) {
                *hop = None;
            }
        }
    }

    fn notify(&self, answer: Answer) -> io::Result<()> {
        if let Some(tx) = &self.parent {
            report(tx, answer)?;
        }
        Ok(())
    }

    pub async fn answer(&mut self) -> io::Result<()> {
        let (i, answer) = self.events.recv().await.ok_or(ErrorKind::BrokenPipe)?;
        let Some(hop) = &self.hops[i] else {
            return Ok(());
        };
        match answer {
            // A branch can have a registration in flight at the deadline.
            // Ignore its late answers without disturbing the others on it.
            Some(Answer::Ready(_)) if self.started => return Ok(()),
            Some(Answer::Done(node) | Answer::Lost(node))
                if self.started && !self.ready.contains_key(&node) =>
            {
                return Ok(());
            }
            Some(Answer::Ready(node))
                if self.ready.len() < MAX_RECEIVERS && !self.ready.contains_key(&node) =>
            {
                self.ready.insert(node, i);
                self.notify(Answer::Ready(node))?;
            }
            Some(Answer::Done(node)) if hop.sent_last && self.ready.get(&node) == Some(&i) => {
                self.ready.remove(&node);
                self.done.insert(node);
                self.notify(Answer::Done(node))?;
            }
            Some(Answer::Lost(node)) if self.ready.get(&node) == Some(&i) => {
                self.ready.remove(&node);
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
        Ok(())
    }

    /// Keep processing answers while a read or a place in a queue is pending.
    pub async fn serve<T>(&mut self, work: impl Future<Output = T>) -> io::Result<Option<T>> {
        tokio::pin!(work);
        while self.connected() {
            tokio::select! {
                result = self.answer() => result?,
                result = &mut work => return Ok(Some(result)),
            }
        }
        Ok(None)
    }

    pub async fn send(&mut self, record: Record) -> io::Result<()> {
        for i in 0..self.hops.len() {
            let Some(hop) = &self.hops[i] else {
                continue;
            };
            let tx = hop.records.clone();
            if let Some(Ok(())) = self.serve(tx.send(record.clone())).await?
                && let Some(hop) = &mut self.hops[i]
            {
                hop.sent_last = record.block + 1 == self.blocks;
            }
        }
        Ok(())
    }

    pub async fn finish(&mut self) -> io::Result<()> {
        while !self.ready.is_empty() {
            self.answer().await?;
        }
        Ok(())
    }
}
