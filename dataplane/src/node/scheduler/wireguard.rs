//! A blocked socket or an unconfirmed session can fill only its own next-hop queues.
use std::collections::VecDeque;
use std::future::poll_fn;
use std::task::Poll;

use smallvec::SmallVec;
use tokio::{sync::mpsc, task::JoinHandle};
use tracing::{error, warn};

use super::queue::Queue;
use super::sched::{SchedulerHandle, SchedulerMessage, SchedulerUpdate};
use super::token_bucket::TokenBucket;
use crate::node::network::{framing::Drops, wireguard::charge};
use crate::node::{NodeId, config::LocalConfig, packet::Packet};

const QUOTA: usize = 128;
const FULL: &str = "WireGuard queue of the next hop is full";
pub(crate) type Batch = SmallVec<Packet, 1>;

struct Hop {
    id: NodeId,
    ready: mpsc::Receiver<Batch>,
    task: JoinHandle<()>,
}

impl Hop {
    async fn stop(self) {
        drop(self.ready);
        if let Err(error) = self.task.await {
            error!(node_id = self.id, %error, "WireGuard scheduler failed");
        }
    }
}

#[derive(Default)]
pub(crate) struct Hops(VecDeque<Hop>);

impl Hops {
    pub(crate) async fn replace(&mut self, id: NodeId, config: &LocalConfig) -> SchedulerHandle {
        self.remove(id).await;
        let (send, input) = mpsc::channel(config.channel_capacity.max(1));
        let (control, updates) = mpsc::unbounded_channel();
        let (out, ready) = mpsc::channel(1);
        let queue = Queue::new(config);
        let task = tokio::spawn(async move {
            // Closing the output also cancels a long rate-limit wait.
            tokio::select! {
                _ = out.closed() => {}
                _ = schedule(id, queue, input, updates, &out) => {}
            }
        });
        self.0.push_back(Hop { id, ready, task });
        SchedulerHandle::from_channels(send, control)
    }

    /// Leave blocked batches in their own channel and rotate after each service.
    pub(crate) async fn recv(
        &mut self,
        eligible: impl Fn(NodeId) -> bool,
    ) -> Option<(NodeId, Batch)> {
        poll_fn(|cx| {
            let mut pending = false;
            for _ in 0..self.0.len() {
                self.0.rotate_left(1);
                let hop = self.0.back_mut().unwrap();
                if !eligible(hop.id) {
                    pending = true;
                    continue;
                }
                match hop.ready.poll_recv(cx) {
                    Poll::Ready(Some(batch)) => return Poll::Ready(Some((hop.id, batch))),
                    Poll::Ready(None) => {}
                    Poll::Pending => pending = true,
                }
            }
            if pending {
                Poll::Pending
            } else {
                Poll::Ready(None)
            }
        })
        .await
    }

    pub(crate) async fn remove(&mut self, id: NodeId) {
        if let Some(i) = self.0.iter().position(|hop| hop.id == id) {
            self.0.remove(i).unwrap().stop().await;
        }
    }

    pub(crate) async fn shutdown(&mut self) {
        while let Some(hop) = self.0.pop_front() {
            hop.stop().await;
        }
    }
}

async fn schedule(
    node_id: NodeId,
    mut queue: Queue,
    mut input: mpsc::Receiver<SchedulerMessage>,
    mut updates: mpsc::UnboundedReceiver<SchedulerUpdate>,
    out: &mpsc::Sender<Batch>,
) {
    let mut drops = Drops::default();
    let mut bucket = None;
    let mut incoming = Vec::with_capacity(QUOTA);
    let mut open = true;
    while (open || queue.len > 0) && !out.is_closed() {
        tokio::select! {
            biased;
            Some(update) = updates.recv() => match update {
                SchedulerUpdate::SetFlowWeight(flow, weight) => queue.weight(flow, weight),
                SchedulerUpdate::RateLimit(spec) if spec.rate == 0 || spec.bucket_size == 0 => {
                    warn!(node_id, ?spec, "Ignored invalid WireGuard rate limit");
                }
                SchedulerUpdate::RateLimit(spec) => {
                    bucket = Some(TokenBucket::new(spec));
                    let dropped = queue.pace();
                    if dropped > 0 {
                        drops.add(dropped, FULL, None, None);
                    }
                }
                // The controller refuses probes unless the links use TCP.
                SchedulerUpdate::LinkProbePackets(_) => {}
            },
            Ok(permit) = out.reserve(), if queue.len > 0 => {
                // Hand off paced packets as soon as their tokens are available.
                let count = if bucket.is_some() { 1 } else { queue.len.min(QUOTA) };
                let mut batch = Batch::with_capacity(count);
                for _ in 0..count {
                    batch.push(queue.pop().unwrap());
                }
                if let Some(bucket) = &mut bucket
                    && let Err(error) = bucket.wait_for_record(charge(&batch[0])).await
                {
                    warn!(node_id, %error, "Invalid WireGuard rate limit");
                    return;
                }
                permit.send(batch);
            }
            n = input.recv_many(&mut incoming, QUOTA), if open => {
                open = n > 0;
                let packets = incoming.drain(..).flat_map(SchedulerMessage::packets);
                queue.push_all(packets, &mut drops, FULL);
            }
            else => return,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::FlowId;
    use nextmini_messages::{Protocol, TokenBucketSpec};
    use tokio::time::{Duration, Instant, timeout};

    fn packet(flow: FlowId) -> Packet {
        let mut packet = Packet::from_vec(vec![0; 64]);
        packet.flow_id = flow;
        packet
    }

    #[tokio::test(start_paused = true)]
    async fn a_blocked_hop_never_delays_its_neighbour_or_shutdown() {
        let mut hops = Hops::default();
        let config = LocalConfig {
            channel_capacity: 2,
            queue_capacity: Some(2),
            ..Default::default()
        };
        let mut busy = hops.replace(1, &config).await;
        let mut quiet = hops.replace(2, &config).await;
        for _ in 0..200 {
            busy.send(packet(1)).await;
            tokio::task::yield_now().await;
        }
        quiet.send(packet(2)).await;
        let (id, batch) = hops.recv(|id| id != 1).await.unwrap();
        assert_eq!((id, batch[0].flow_id), (2, 2));
        // One batch was on its way out. Two packets and the reserve of eight were queued.
        let mut kept = 0;
        while let Ok(Some((_, batch))) =
            timeout(Duration::from_millis(1), hops.recv(|id| id == 1)).await
        {
            kept += batch.len();
        }
        assert!((8..20).contains(&kept), "{kept}");
        timeout(Duration::from_millis(1), hops.shutdown())
            .await
            .unwrap();
        assert!(busy.packets.is_closed() && quiet.packets.is_closed());
        assert!(hops.recv(|_| true).await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_rate_shortens_the_default_queue_but_not_a_chosen_one() {
        for (queue_capacity, expected) in [(None, 1000), (Some(2000), 2000)] {
            for waiting in [0, 3000] {
                let config = LocalConfig {
                    protocol: Protocol::WireGuard,
                    queue_capacity,
                    ..Default::default()
                };
                let mut hops = Hops::default();
                let mut link = hops.replace(1, &config).await;
                for sent in 0..6000 {
                    if sent == waiting {
                        link.limit_rate(TokenBucketSpec {
                            rate: 1 << 30,
                            bucket_size: 1 << 20,
                        });
                    }
                    link.send(packet(1)).await;
                    tokio::task::yield_now().await;
                }
                let mut kept = 0;
                while let Ok(Some((_, batch))) =
                    timeout(Duration::from_millis(1), hops.recv(|_| true)).await
                {
                    kept += batch.len();
                }
                // Up to one batch was already on its way out.
                let range = expected..=expected + QUOTA + 1;
                assert!(range.contains(&kept), "{kept} of {expected}, {waiting}");
            }
        }
    }

    #[tokio::test]
    async fn dropping_both_senders_and_a_blocked_output_ends_the_worker() {
        let queue = Queue::new(&LocalConfig {
            queue_capacity: Some(1),
            ..Default::default()
        });
        let (send, input) = mpsc::channel(1);
        let (control, updates) = mpsc::unbounded_channel();
        let (out, ready) = mpsc::channel(1);
        out.try_send(Batch::from_iter([packet(1)])).unwrap();
        send.try_send(SchedulerMessage::InboundPacket(packet(2)))
            .unwrap();
        drop((send, control, ready));
        schedule(1, queue, input, updates, &out).await;
    }

    #[tokio::test(start_paused = true)]
    async fn pacing_stays_local_survives_invalid_updates_and_stops_promptly() {
        let mut hops = Hops::default();
        let mut slow = hops.replace(1, &LocalConfig::default()).await;
        let mut fast = hops.replace(2, &LocalConfig::default()).await;
        slow.set_flow_weight(1, 2);
        for (rate, bucket_size) in [(32, 32), (32, 0), (0, 32)] {
            slow.limit_rate(TokenBucketSpec { rate, bucket_size });
        }
        let start = Instant::now();
        slow.send(packet(1)).await;
        fast.send(packet(2)).await;
        assert_eq!(hops.recv(|_| true).await.unwrap().0, 2);
        assert_eq!(Instant::now(), start);
        let paced = timeout(Duration::from_secs(2), hops.recv(|_| true)).await;
        assert_eq!(paced.unwrap().unwrap().0, 1);
        assert!(start.elapsed() >= Duration::from_secs(1));
        slow.send(packet(1)).await;
        tokio::task::yield_now().await;
        timeout(Duration::from_millis(1), hops.shutdown())
            .await
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn ready_hops_rotate_and_replacement_discards_waiting_data() {
        let mut hops = Hops::default();
        let config = LocalConfig {
            channel_capacity: 1,
            ..Default::default()
        };
        let mut a = hops.replace(1, &config).await;
        let mut b = hops.replace(2, &config).await;
        a.send(packet(1)).await;
        b.send(packet(2)).await;
        tokio::task::yield_now().await;
        let first = hops.recv(|_| true).await.unwrap().0;
        a.send(packet(3)).await;
        b.send(packet(4)).await;
        tokio::task::yield_now().await;
        assert_ne!(first, hops.recv(|_| true).await.unwrap().0);
        let mut new = hops.replace(1, &config).await;
        assert!(a.packets.is_closed());
        new.send(packet(5)).await;
        let (_, batch) = hops.recv(|id| id == 1).await.unwrap();
        assert_eq!(batch[0].flow_id, 5);
        hops.shutdown().await;
    }
}
