use std::collections::VecDeque;
use std::io;
use std::os::fd::{AsFd, AsRawFd, OwnedFd};

use tokio::io::{Interest, unix::AsyncFd};
use tokio::sync::{broadcast, mpsc};
use tokio::time::{Duration, Instant};
use tracing::error;
use tun_rs::{DeviceImpl, IDEAL_BATCH_SIZE, SyncDevice, VIRTIO_NET_HDR_LEN, VirtioNetHdr};

use super::interface::{LocalInterfaceMessage, ShutdownMessage};
use super::reader_tso::ReadBatch;
use super::writer::{next_batch, packets};
use super::writer_tso::GroBatch;
use crate::node::NodeId;
use crate::node::config::LocalConfig;
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::home::{Changes, Home};
use crate::node::packet::Packet;
use crate::node::processor::ProcessorHandle;

// A short burst moves work off the link. A longer quiet window avoids bouncing back.
// Keep just the batches containing the most recent 64 packets.
const BURST: usize = 64;
const BUSY: Duration = Duration::from_millis(1);
const QUIET: Duration = Duration::from_millis(100);

#[derive(Default)]
struct Window {
    batches: VecDeque<(Instant, usize)>,
    packets: usize,
}

impl Window {
    fn deadline(&mut self, now: Instant, count: usize, busy: bool) -> Option<Instant> {
        if count > 0 {
            self.batches.push_back((now, count));
            self.packets += count;
        }
        while let Some(&(_, oldest)) = self.batches.front()
            && self.packets - oldest >= BURST
        {
            self.packets -= oldest;
            self.batches.pop_front();
        }
        if self.packets < BURST {
            return None;
        }
        let oldest = self.batches[0].0;
        (busy || now - oldest <= BUSY).then_some(oldest + QUIET)
    }
}

pub(super) fn start(
    devices: Vec<SyncDevice>,
    config: &LocalConfig,
    shutdown: &broadcast::Sender<ShutdownMessage>,
    processor: ProcessorHandle,
    reporter: FlowStatsReporterHandle,
) -> io::Result<Vec<mpsc::Sender<LocalInterfaceMessage>>> {
    let homes = processor.homes().unwrap();
    let tun = Home::start("tun", homes.subscribe())?;
    let movement = || Movement {
        changes: homes.subscribe(),
        tun: tun.clone(),
        shutdown: shutdown.subscribe(),
        window: Window::default(),
        back_at: None,
    };
    let mut senders = Vec::with_capacity(devices.len());
    for device in devices {
        let (tx, incoming) = mpsc::channel(config.channel_capacity);
        device.set_nonblocking(true)?;
        // The borrowed fd duplicates the existing queue with CLOEXEC. Calling
        // SyncDevice::try_clone instead would attach a new queue to the interface.
        let input = device.as_fd().try_clone_to_owned()?;
        let reader = ReadBatch::new(&device, processor.clone(), reporter.clone());
        let writer = Writer {
            node: config.node_id,
            reporter: reporter.clone(),
            incoming,
            gro: GroBatch::new(),
            messages: Vec::with_capacity(IDEAL_BATCH_SIZE),
            batch: Vec::with_capacity(IDEAL_BATCH_SIZE),
        };
        movement().follow(reader, input);
        movement().follow(writer, device);
        senders.push(tx);
    }
    Ok(senders)
}

// Wait only on cancellation-safe operations. Once a batch is taken it belongs to
// this actor until the entire batch has been forwarded or written.
trait Actor: Send + 'static {
    type Device: AsRawFd + Send + Sync + 'static;
    const INTEREST: Interest;
    const DIRECTION: &'static str;
    fn take(
        &mut self,
        device: &AsyncFd<Self::Device>,
    ) -> impl Future<Output = io::Result<usize>> + Send;
    fn finish(
        &mut self,
        device: &AsyncFd<Self::Device>,
        count: usize,
    ) -> impl Future<Output = usize> + Send;
}

struct Movement {
    changes: Changes,
    tun: Home,
    shutdown: broadcast::Receiver<ShutdownMessage>,
    window: Window,
    back_at: Option<Instant>,
}

impl Movement {
    fn follow<A: Actor>(mut self, mut actor: A, device: A::Device) {
        let busy = self.back_at.is_some();
        let home = if busy {
            self.tun.clone()
        } else if let Some(home) = self.changes.borrow_and_update().clone() {
            home
        } else {
            return;
        };
        let connected = home.alive.is_some();
        home.spawn(async move {
            // Re-register the same queue. Reopening it would lose its offload setup.
            // SAFETY: the actor owns a stable descriptor until deregistration.
            let device = match unsafe { AsyncFd::register_with_interest(device, A::INTEREST) } {
                Ok(fd) => fd,
                Err(e) => {
                    error!(direction = A::DIRECTION, error = %e.into_parts().1, "Failed to register TUN queue");
                    return;
                }
            };
            let alarm = tokio::time::sleep_until(self.back_at.unwrap_or_else(Instant::now));
            tokio::pin!(alarm);
            loop {
                let batch = tokio::select! {
                    biased;
                    _ = self.shutdown.recv() => return,
                    result = self.changes.changed(), if !busy => {
                        if result.is_err() { return; }
                        break;
                    }
                    _ = &mut alarm, if busy => {
                        // Rearm only when the old deadline fires, never on each packet.
                        let until = self.back_at.unwrap();
                        if Instant::now() < until {
                            alarm.as_mut().reset(until);
                            continue;
                        }
                        self.back_at = None;
                        break;
                    }
                    batch = actor.take(&device) => batch,
                };
                let count = match batch {
                    Ok(0) => return,
                    Ok(count) => actor.finish(&device, count).await,
                    Err(error) => {
                        error!(direction = A::DIRECTION, %error, "Failed to read TUN batch");
                        continue;
                    }
                };
                if connected && let Some(deadline) = self.window.deadline(Instant::now(), count, busy) {
                    self.back_at = Some(deadline);
                    if !busy { break; }
                }
            }
            self.follow(actor, device.into_inner());
        });
    }
}

impl Actor for ReadBatch {
    type Device = OwnedFd;
    const INTEREST: Interest = Interest::READABLE.add(Interest::ERROR);
    const DIRECTION: &'static str = "read";

    async fn take(&mut self, device: &AsyncFd<OwnedFd>) -> io::Result<usize> {
        let n = device
            .async_io(Self::INTEREST, |fd| {
                nix::unistd::read(fd, &mut self.raw).map_err(io::Error::from)
            })
            .await?;
        let frame = &mut self.raw[..n];
        let (header, data) = frame
            .split_at_mut_checked(VIRTIO_NET_HDR_LEN)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Short TUN frame"))?;
        DeviceImpl::handle_virtio_read(
            VirtioNetHdr::decode(header)?,
            data,
            &mut self.buffers,
            &mut self.sizes,
            0,
        )
    }

    async fn finish(&mut self, _: &AsyncFd<OwnedFd>, count: usize) -> usize {
        self.forward(count).await;
        count
    }
}

struct Writer {
    node: NodeId,
    reporter: FlowStatsReporterHandle,
    incoming: mpsc::Receiver<LocalInterfaceMessage>,
    gro: GroBatch,
    messages: Vec<LocalInterfaceMessage>,
    batch: Vec<Packet>,
}

impl Actor for Writer {
    type Device = SyncDevice;
    const INTEREST: Interest = Interest::WRITABLE;
    const DIRECTION: &'static str = "write";

    async fn take(&mut self, _: &AsyncFd<SyncDevice>) -> io::Result<usize> {
        Ok(self
            .incoming
            .recv_many(&mut self.messages, IDEAL_BATCH_SIZE)
            .await)
    }

    async fn finish(&mut self, device: &AsyncFd<SyncDevice>, _: usize) -> usize {
        let mut count = 0;
        let mut ready = self.messages.drain(..).flat_map(packets);
        while next_batch(&mut ready, &mut self.batch) {
            count += self.batch.len();
            let mut rest = self.batch.as_slice();
            while !rest.is_empty() {
                let (run, tail) = rest.split_at(self.gro.run_len(rest));
                if let Err(e) = self.gro.send_on(device, run).await {
                    error!(node_id = self.node, flow_id = %run[0].flow_id, packets = run.len(), %e, "TUN batch write failed. Some packets may have been dropped");
                } else {
                    self.reporter.report_peer_resets(run);
                }
                rest = tail;
            }
        }
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_64th_packet_in_a_millisecond_moves_the_queue() {
        let mut window = Window::default();
        let start = Instant::now();
        let at = |us| start + Duration::from_micros(us);
        assert_eq!(window.deadline(start, 1, false), None);
        assert_eq!(window.deadline(at(1), 62, false), None);
        assert_eq!(window.deadline(at(1001), 1, false), None);
        assert_eq!(window.deadline(at(1001), 1, false), Some(at(100001)));
    }

    #[test]
    fn fewer_than_64_packets_in_100_ms_let_a_busy_queue_return() {
        let mut window = Window::default();
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        assert_eq!(window.deadline(start, 64, false), Some(at(100)));
        assert_eq!(window.deadline(at(98), 63, true), Some(at(100)));
        assert_eq!(window.deadline(at(99), 1, true), Some(at(198)));
    }
}
