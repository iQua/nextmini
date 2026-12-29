//! Plain Python and integration transfers share the same registration and completion path.
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use nextmini_messages::{MAX_WIRE_ID, Protocol};
use tokio::io::AsyncWrite;
use tokio::sync::{mpsc, oneshot, watch};

use crate::node::config::LocalConfig;
use crate::node::connector::ConnectorMessage;
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;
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
    pub fn start<F: Future<Output = Receipt> + Send + 'static>(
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
        if let Some(ms) = timeout_ms
            && tokio::time::timeout(
                Duration::from_millis(ms),
                self.end.wait_for(Option::is_some),
            )
            .await
            .is_err()
        {
            let _ = self.stop.try_send(());
            let _ = self.end.wait_for(Option::is_some).await;
            return Ok(false);
        }
        let end = self
            .end
            .wait_for(Option::is_some)
            .await
            .map_err(|_| "transfer stopped")?;
        let receipt = end.as_ref().unwrap();
        match &receipt.error {
            Some(err) => Err(err.clone()),
            None => Ok(receipt.complete),
        }
    }
}

pub async fn send(p: &ProcessorHandle, req: SenderRequest) -> Result<Transfer, String> {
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
            let links = transfer::dial(next, opts).await?;
            transfer::source(open, &names, links, opts, blocks).await
        };
        let outcome = tokio::select! {
            result = send => result,
            _ = stop.recv() => return Receipt::default(),
        };
        match outcome {
            Ok(outcome) => {
                tracing::info!(transfer=id, done=?outcome.done, lost=?outcome.lost, "Lossless transfer ended");
                Receipt {
                    complete: outcome.lost.is_empty(),
                    receivers: outcome.done.into_iter().map(|n| n as usize).collect(),
                    ..Default::default()
                }
            }
            Err(e) => Receipt {
                error: Some(e.to_string()),
                ..Default::default()
            },
        }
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
    let mut end = match file {
        Some(file) => {
            actor
                .register(key, 0, tokio::fs::File::from_std(file))
                .await
        }
        None => actor.register(key, 0, sink).await,
    }
    .map_err(|e| e.to_string())?;
    Ok(Transfer::start(
        rand::random(),
        move |mut stop| async move {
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
        },
    ))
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
        (
            Self {
                data: Vec::new(),
                expected,
                offset: 0,
                start: None,
                return_to: Some(tx),
            },
            rx,
        )
    }
}

impl Drop for Capture {
    fn drop(&mut self) {
        let elapsed = self.start.map_or(Duration::ZERO, |t| t.elapsed());
        let _ = self
            .return_to
            .take()
            .unwrap()
            .send((std::mem::take(&mut self.data).into(), elapsed));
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
            if self.offset + buf.len() as u64 > total
                || buf
                    .iter()
                    .zip(self.offset..)
                    .any(|(&b, i)| b != synthetic_payload_byte(i))
            {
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
