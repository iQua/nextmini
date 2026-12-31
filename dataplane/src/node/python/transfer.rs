//! Python and integration transfers share the same registration and completion path.
use std::io;
use std::net::Ipv4Addr;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use bytes::Bytes;
use nextmini_messages::{MAX_WIRE_ID, Protocol, TokenBucketSpec};
use tokio::io::AsyncWrite;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::timeout;

use crate::node::config::{LocalConfig, LosslessRuntimeSessionMode};
use crate::node::connector::ConnectorMessage;
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;
use crate::node::transfer::fec::MAX_RAPTORQ_SOURCE_SYMBOLS;
use crate::node::transfer::source::{BlockSource, synthetic_payload_byte};
use crate::node::transfer::{self, Options};

mod trees;

/// One object for the named receivers, over the trees in the node's settings.
#[derive(Clone, Debug)]
pub struct SenderRequest {
    /// The number that the receivers registered.
    pub session_id: u64,
    pub block_size: usize,
    /// The path is selected by these two addresses.
    pub src_ip: Ipv4Addr,
    pub dst_ip: Ipv4Addr,
    pub pacing: Option<TokenBucketSpec>,
    pub receiver_ids: Vec<usize>,
    pub total_bytes: u64,
    /// Without bytes, the receivers get a pattern that they can check.
    pub source_buffer: Bytes,
}

pub fn check_transport(cfg: &LocalConfig) -> Result<(), String> {
    match cfg.protocol {
        Protocol::Udp => Err("lossless transfers are unavailable on UDP".into()),
        Protocol::WireGuard => Err("lossless transfers are not available on WireGuard links yet. Use protocol = \"tcp\" or \"quic\"".into()),
        Protocol::Tcp | Protocol::Quic => Ok(()),
    }
}

#[derive(Clone, Default)]
pub struct Receipt {
    pub complete: bool,
    pub receivers: Vec<usize>,
    pub buffer: Option<Bytes>,
    pub elapsed: Duration,
    pub error: Option<String>,
}

#[derive(Clone)]
pub struct Transfer {
    pub id: u64,
    end: watch::Receiver<Option<Receipt>>,
    stop: mpsc::Sender<()>,
}

impl Transfer {
    fn start<F: Future<Output = Receipt> + Send + 'static>(
        id: u64,
        work: impl FnOnce(mpsc::Receiver<()>) -> F,
    ) -> Self {
        let (stop, rx) = mpsc::channel(1);
        let (tx, end) = watch::channel(None);
        let run = work(rx);
        tokio::spawn(async move {
            let _ = tx.send(Some(run.await));
        });
        Self { id, end, stop }
    }

    pub fn result(&self) -> Option<Receipt> {
        self.end.borrow().clone()
    }

    pub async fn wait(&self, timeout_ms: Option<u64>) -> Result<bool, String> {
        let mut end = self.end.clone();
        let done = end.wait_for(Option::is_some);
        tokio::pin!(done);
        if let Some(ms) = timeout_ms {
            if timeout(Duration::from_millis(ms), &mut done).await.is_err() {
                let _ = self.stop.try_send(());
                let _ = done.await;
                return Ok(false);
            }
        } else {
            let _ = done.await;
        }
        let receipt = self.result().ok_or("transfer stopped")?;
        receipt.error.map_or(Ok(receipt.complete), Err)
    }
}

pub async fn send(
    p: &ProcessorHandle,
    req: SenderRequest,
    previous: Option<oneshot::Receiver<Vec<Transfer>>>,
) -> Result<Transfer, String> {
    check_transport(p.config())?;
    let cfg = &p.config().lossless_runtime_config;
    let id = rand::random();
    let flow = Packet::lossless_flow_id(req.src_ip, req.dst_ip, id);
    let key = req.session_id;
    if req.receiver_ids.is_empty()
        || req.receiver_ids.len() > transfer::MAX_RECEIVERS
        || req.receiver_ids.iter().any(|&n| n > MAX_WIRE_ID)
    {
        return Err("invalid lossless receiver list".into());
    }
    let cloud = cfg.session_mode == LosslessRuntimeSessionMode::Cloudcast;
    let coded = cfg.session_mode == LosslessRuntimeSessionMode::Fec;
    let size = if coded || cloud {
        req.block_size
    } else {
        transfer::plain_size(req.block_size, req.pacing.as_ref())
    };
    let mut ids = if coded || cloud {
        trees::derive_sender_tree_ids(cfg)?
    } else {
        vec![0]
    };
    let mut stripes = Vec::new();
    if cloud {
        stripes = trees::derive_cloudcast_stripe_tree_ids(cfg, &ids);
        ids = trees::cloudcast_used_tree_ids(&stripes);
    }
    let mut routes = Vec::new();
    for &tree in &ids {
        let choice = (coded || cloud).then_some(tree);
        let (mut open, next) =
            transfer::route(p, flow, None, choice, key, req.total_bytes, size).await?;
        if coded {
            open.symbols = match cfg.fec_default_symbols_per_block {
                1 => u16::MAX,
                k @ 2..=MAX_RAPTORQ_SOURCE_SYMBOLS => k as u16,
                _ => return Err("invalid RaptorQ symbol count".into()),
            };
        }
        if open.group() {
            open.trees = ids.len() as u16;
        }
        open.check()
            .map_err(|_| "invalid transfer geometry or symbol size")?;
        routes.push((open, next));
        if !open.group() || (!coded && !cloud) {
            if !coded {
                stripes = vec![(open.header.path & 255) as u16];
            }
            break;
        }
    }
    let opts = Options::new(p.config());
    let names: Vec<_> = req.receiver_ids.iter().map(|&n| n as u32).collect();
    let src = BlockSource::new(req.source_buffer, req.total_bytes);
    Ok(Transfer::start(id, move |mut stop| async move {
        let mut receipt = Receipt::default();
        if let Some(previous) = previous {
            let wait = async {
                for earlier in previous.await.map_err(io::Error::other)? {
                    let _ = earlier.wait(None).await;
                }
                io::Result::Ok(())
            };
            tokio::select! {
                result = wait => if result.is_err(){return receipt;},
                _ = stop.recv() => return receipt,
            }
        }
        let result =
            transfer::striped::send(routes, &names, opts, src, &stripes, req.pacing, stop.recv())
                .await;
        match result {
            Ok(outcome) => {
                tracing::info!(transfer=id, done=?outcome.done, lost=?outcome.lost, "Lossless transfer ended");
                receipt.complete = outcome.lost.is_empty();
                receipt.receivers = outcome.done.into_iter().map(|n| n as usize).collect();
            }
            Err(e) => receipt.error = Some(e.to_string()),
        }
        receipt
    }))
}

pub async fn receive(
    p: &ProcessorHandle,
    key: u64,
    file: Option<std::fs::File>,
    synthetic: Option<u64>,
) -> Result<Transfer, String> {
    check_transport(p.config())?;
    let (tx, rx) = oneshot::channel();
    p.connector_message_sender()
        .send(ConnectorMessage::TransferActor(tx))
        .await
        .map_err(|_| "connector stopped")?;
    let actor = rx.await.map_err(|_| "connector stopped")?;
    let (tx, mut data) = mpsc::channel(1);
    let to_file = file.is_some();
    let sink = Capture {
        file: file.map(tokio::fs::File::from_std),
        expected: synthetic,
        tx,
        start: None,
        first: 0,
        data: Vec::new(),
        offset: 0,
    };
    let end = if to_file {
        actor.register(key, 0, sink).await
    } else {
        actor.register_with(key, 0, sink, Capture::reserve).await
    };
    let mut end = end.map_err(|e| e.to_string())?;
    let sweep = actor.sweep();
    let id = rand::random();
    Ok(Transfer::start(id, move |mut stop| async move {
        let mut receipt = Receipt::default();
        tokio::select! {
            result = &mut end => match result {
                Ok(Ok(_)) => receipt.complete = true,
                Ok(Err(e)) => receipt.error = Some(e.to_string()),
                Err(_) => {}
            },
            _ = stop.recv() => {
                drop(end);
                sweep.await;
            }
        }
        if let Some((bytes, elapsed, timed)) = data.recv().await {
            receipt.buffer = (!to_file).then_some(bytes);
            receipt.elapsed = elapsed;
            if receipt.complete {
                // The first write starts the clock, so its bytes don't count.
                let seconds = elapsed.as_secs_f64().max(f64::MIN_POSITIVE);
                let mbps = timed as f64 * 8e-6 / seconds;
                tracing::info!(transfer = id, receiver_mbps = %format_args!("{mbps:.6}"), "Lossless receiver payload interval");
            }
        }
        receipt
    }))
}

// The stream owns its buffer. Return the prefix on every exit, including cancellation.
struct Capture {
    /// Takes the bytes in place of the buffer.
    file: Option<tokio::fs::File>,
    data: Vec<u8>,
    expected: Option<u64>,
    offset: u64,
    start: Option<Instant>,
    /// The bytes of the first write.
    first: u64,
    /// The buffer, the time since the first write and the bytes after it.
    tx: mpsc::Sender<(Bytes, Duration, u64)>,
}

impl Capture {
    fn reserve(&mut self, total: u64) -> io::Result<()> {
        if self.expected.is_none() {
            let size = usize::try_from(total).map_err(io::Error::other)?;
            // A missed admission can return this empty sink for a different opening.
            if self.data.capacity() != size {
                self.data = Vec::new();
                self.data.try_reserve_exact(size).map_err(|error| {
                    io::Error::other(format!("could not reserve {total} bytes: {error}"))
                })?;
                #[cfg(target_os = "linux")]
                self.reserve_huge();
            }
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn reserve_huge(&mut self) {
        use nix::sys::mman::{MmapAdvise, madvise};
        const PAGE: usize = 2 << 20;
        let spare = self.data.spare_capacity_mut();
        let skip = spare.as_ptr().align_offset(PAGE);
        let len = spare.len().saturating_sub(skip) / PAGE * PAGE;
        if len > 0 {
            let start = std::ptr::NonNull::from(&mut spare[skip]).cast();
            // SAFETY: the advised pages lie wholly inside this allocation.
            // The hint changes neither contents nor permissions.
            if let Err(error) = unsafe { madvise(start, len, MmapAdvise::MADV_HUGEPAGE) } {
                tracing::debug!(%error, len, "Could not advise huge pages for the receive buffer");
            }
        }
    }
}

impl Drop for Capture {
    fn drop(&mut self) {
        let elapsed = self.start.map_or(Duration::ZERO, |t| t.elapsed());
        let data = std::mem::take(&mut self.data);
        let timed = self.offset - self.first;
        let _ = self.tx.try_send((data.into(), elapsed, timed));
    }
}

impl AsyncWrite for Capture {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.start.get_or_insert_with(Instant::now);
        let mut taken = buf.len();
        if let Some(file) = &mut self.file {
            taken = ready!(Pin::new(file).poll_write(cx, buf))?;
        } else if let Some(total) = self.expected {
            // The pattern repeats every 256 bytes. Comparing whole runs keeps the check cheap.
            let pattern: [u8; 256] =
                std::array::from_fn(|i| synthetic_payload_byte(self.offset + i as u64));
            if self.offset + buf.len() as u64 > total
                || buf.chunks(256).any(|run| run != &pattern[..run.len()])
            {
                return Poll::Ready(Err(io::Error::other("synthetic payload mismatch")));
            }
        } else {
            self.data.extend_from_slice(buf);
        }
        if self.offset == 0 {
            self.first = taken as u64;
        }
        self.offset += taken as u64;
        Poll::Ready(Ok(taken))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Some(file) = &mut self.file {
            return Pin::new(file).poll_flush(cx);
        }
        if self.expected.is_some_and(|n| n != self.offset) {
            return Poll::Ready(Err(io::Error::other("synthetic payload length mismatch")));
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Some(file) = &mut self.file {
            return Pin::new(file).poll_shutdown(cx);
        }
        self.poll_flush(cx)
    }
}

#[cfg(test)]
mod tests;
