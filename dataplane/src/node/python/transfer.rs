//! Plain Python and integration transfers share the same registration and completion path.
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use nextmini_messages::{MAX_WIRE_ID, Protocol};
use tokio::io::AsyncWrite;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::timeout;

use crate::node::config::LocalConfig;
use crate::node::connector::ConnectorMessage;
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;
use crate::node::session::api::{LosslessRuntimeHandle, LosslessSessionHandle, SessionOutcome};
use crate::node::session::plan::BlockPlan;
use crate::node::session::runtime::SenderRequest;
use crate::node::session::sender::{BlockSource, synthetic_payload_byte};
use crate::node::transfer::{self, Options};

pub fn plain(cfg: &LocalConfig) -> Result<bool, String> {
    if cfg.protocol == Protocol::Udp {
        return Err("lossless transfers are unavailable on UDP".into());
    }
    let cfg = &cfg.lossless_runtime_config;
    Ok(!cfg.fec_enabled && !cfg.session_mode.is_cloudcast())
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

    pub async fn wait(&mut self, timeout_ms: Option<u64>) -> Result<bool, String> {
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

/// Preserve packet completion reports while coded transfers still use the session runtime.
pub fn packet(
    mut session: LosslessSessionHandle,
    names: Vec<usize>,
    buffer: Option<std::sync::Arc<tokio::sync::Mutex<Vec<u8>>>>,
) -> Transfer {
    let id = rand::random();
    Transfer::start(id, move |mut stop| async move {
        let result = tokio::select! {
            result = session.wait_result() => result,
            _ = stop.recv() => { session.abort(); session.wait_result().await }
        };
        let receivers: Vec<_> = session
            .delivered
            .map(|done| done.borrow().iter().copied().collect())
            .unwrap_or_default();
        let complete = matches!(result, Ok(SessionOutcome::Completed))
            && names.iter().all(|n| receivers.contains(n));
        let buffer = match buffer {
            Some(data) => Some(Bytes::from(std::mem::take(&mut *data.lock().await))),
            None => None,
        };
        Receipt {
            complete,
            receivers,
            buffer,
            error: result.err(),
            ..Default::default()
        }
    })
}

pub async fn send(
    p: &ProcessorHandle,
    runtime: &LosslessRuntimeHandle,
    req: SenderRequest,
    previous: Option<oneshot::Receiver<Vec<Transfer>>>,
) -> Result<Transfer, String> {
    if !plain(p.config())? {
        let names = req.receiver_ids.clone();
        let handle = runtime.start_sender(req).await.map_err(|e| e.to_string())?;
        return Ok(packet(handle, names, None));
    }
    let id = rand::random();
    let flow = Packet::lossless_flow_id(req.route.src_ip, req.route.dst_ip, id);
    let key = req.session.session_id;
    if req.receiver_ids.is_empty()
        || req.receiver_ids.len() > transfer::MAX_RECEIVERS
        || req.receiver_ids.iter().any(|&n| n > MAX_WIRE_ID)
    {
        return Err("invalid lossless receiver list".into());
    }
    let size = req.session.block_size;
    let plan = BlockPlan::new(req.total_bytes, size).map_err(|e| e.to_string())?;
    let (open, mut next) = transfer::route(p, flow, None, key, req.total_bytes, size).await?;
    for (peer, _) in &mut next {
        peer.pacing = req.pacing.clone();
    }
    let opts = Options::new(p.config());
    let names: Vec<_> = req.receiver_ids.iter().map(|&n| n as u32).collect();
    let src = BlockSource::new(req.source_buffer, req.total_bytes);
    let blocks =
        (0..plan.total_blocks()).map(move |i| src.block_payload(plan.block_span(i).unwrap()));
    Ok(Transfer::start(id, move |mut stop| async move {
        let send = async {
            if let Some(previous) = previous {
                for mut earlier in previous.await.map_err(io::Error::other)? {
                    let _ = earlier.wait(None).await;
                }
            }
            let links = transfer::dial(next, opts).await?;
            transfer::source(open, &names, links, opts, blocks).await
        };
        let mut receipt = Receipt::default();
        tokio::select! {
            result = send => match result {
                Ok(outcome) => {
                    tracing::info!(transfer=id, done=?outcome.done, lost=?outcome.lost, "Lossless transfer ended");
                    receipt.complete = outcome.lost.is_empty();
                    receipt.receivers = outcome.done.into_iter().map(|n| n as usize).collect();
                }
                Err(e) => receipt.error = Some(e.to_string()),
            },
            _ = stop.recv() => {}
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
    let (tx, rx) = oneshot::channel();
    p.connector_message_sender()
        .send(ConnectorMessage::TransferActor(tx))
        .await
        .map_err(|_| "connector stopped")?;
    let actor = rx.await.map_err(|_| "connector stopped")?;
    let (sink, data) = Capture::new(synthetic);
    let memory = file.is_none();
    let end = match file {
        Some(file) => {
            actor
                .register(key, 0, tokio::fs::File::from_std(file))
                .await
        }
        None => actor.register(key, 0, sink).await,
    };
    let mut end = end.map_err(|e| e.to_string())?;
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
                actor.sweep().await;
            }
        }
        if memory && let Ok((bytes, elapsed)) = data.await {
            receipt.buffer = Some(bytes);
            receipt.elapsed = elapsed;
        }
        receipt
    }))
}

// The stream owns its buffer. Return the prefix on every exit, including cancellation.
struct Capture {
    data: Vec<u8>,
    expected: Option<u64>,
    offset: u64,
    start: Option<Instant>,
    return_to: Option<oneshot::Sender<(Bytes, Duration)>>,
}

impl Capture {
    fn new(expected: Option<u64>) -> (Self, oneshot::Receiver<(Bytes, Duration)>) {
        let (tx, rx) = oneshot::channel();
        let sink = Self {
            expected,
            return_to: Some(tx),
            start: None,
            offset: 0,
            data: Vec::new(),
        };
        (sink, rx)
    }
}

impl Drop for Capture {
    fn drop(&mut self) {
        let elapsed = self.start.map_or(Duration::ZERO, |t| t.elapsed());
        let data = std::mem::take(&mut self.data);
        if let Some(tx) = self.return_to.take() {
            let _ = tx.send((data.into(), elapsed));
        }
    }
}

impl AsyncWrite for Capture {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.start.get_or_insert_with(Instant::now);
        if let Some(total) = self.expected {
            let pattern = (self.offset..).map(synthetic_payload_byte).take(buf.len());
            if self.offset + buf.len() as u64 > total || pattern.ne(buf.iter().copied()) {
                return Poll::Ready(Err(io::Error::other("synthetic payload mismatch")));
            }
        } else {
            self.data.try_reserve(buf.len()).map_err(io::Error::other)?;
            self.data.extend_from_slice(buf);
        }
        self.offset += buf.len() as u64;
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.expected.is_some_and(|n| n != self.offset) {
            return Poll::Ready(Err(io::Error::other("synthetic payload length mismatch")));
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}

#[cfg(test)]
mod tests;
