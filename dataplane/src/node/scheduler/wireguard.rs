//! A blocked socket or an unconfirmed session can fill only its own next-hop queues.
use std::collections::VecDeque;
use std::future::poll_fn;
use std::task::Poll;

use ahash::AHashMap;
use nextmini_messages::SchedulingDiscipline;
use smallvec::SmallVec;
use tokio::{sync::mpsc, task::JoinHandle};
use tracing::{error, warn};

use super::drop::{CapacityUnit, DropStrategy, PacketDrop, Red};
use super::sched::{SchedulerHandle, SchedulerReaderMessage, SchedulerWriterMessage};
use super::token_bucket::TokenBucket;
use crate::node::network::{framing::Drops, wireguard::charge};
use crate::node::{FlowId, NodeId, config::LocalConfig, packet::Packet, run::Run};

const QUOTA: usize = 128;
const FULL: &str = "WireGuard queue of the next hop is full";
/// The default capacity of a link with a rate. The rate limits it, so more packets only wait longer.
const PACED_CAPACITY: usize = 1000;
pub(crate) type Batch = SmallVec<Packet, 1>;

#[derive(Default)]
struct Queue {
    capacity: usize,
    paced_capacity: usize,
    len: usize,
    red: Option<Red>,
    fifo: VecDeque<Packet>,
    counts: AHashMap<FlowId, usize>,
    weighted: bool,
    flows: AHashMap<FlowId, VecDeque<Packet>>,
    weights: AHashMap<FlowId, usize>,
    round: VecDeque<FlowId>,
    credit: usize,
}

impl Queue {
    fn new(config: &LocalConfig) -> Self {
        // Even an otherwise unlimited scheduler must bound an unreachable peer.
        let capacity = match config.queue_capacity() {
            0 => config.channel_capacity.max(1),
            n => n,
        };
        Self {
            capacity,
            paced_capacity: config.queue_capacity.map_or(PACED_CAPACITY, |_| capacity),
            red: matches!(config.scheduler_drop_strategy, DropStrategy::Red)
                .then(|| Self::red(capacity)),
            weighted: matches!(config.scheduler_type, SchedulingDiscipline::Wrr),
            ..Default::default()
        }
    }

    fn red(capacity: usize) -> Red {
        Red::new(capacity, CapacityUnit::Packets, 0.7, 0.9, 0.8)
    }

    /// Returns how many waiting packets no longer fit.
    fn pace(&mut self) -> usize {
        if self.capacity == self.paced_capacity {
            return 0;
        }
        let waiting: Vec<_> = std::iter::from_fn(|| self.pop()).collect();
        self.capacity = self.paced_capacity;
        self.red = self.red.take().map(|_| Self::red(self.capacity));
        let kept = waiting.into_iter().map(|packet| self.push(packet));
        kept.filter(|kept| !kept).count()
    }

    fn weight(&mut self, id: FlowId, weight: usize) {
        if weight > 1 {
            self.weights.insert(id, weight);
        } else {
            self.weights.remove(&id);
        }
    }

    fn push(&mut self, packet: Packet) -> bool {
        let id = packet.flow_id;
        let reserve = !self.weighted && self.red.is_none();
        if self.len >= self.capacity {
            let extra = self.len - self.capacity;
            let admit = if self.weighted {
                // Share admission space equally. Weights govern service order.
                let share = (self.capacity / self.flows.len().max(1)).max(8);
                extra < self.capacity && self.flows.get(&id).is_none_or(|q| q.len() < share)
            } else {
                // Match the FIFO reader's eight packets per small flow and 256 extra slots.
                reserve && extra < 256 && self.counts.get(&id).is_none_or(|&n| n < 8)
            };
            if !admit {
                return false;
            }
        } else if let Some(red) = &mut self.red
            && red.should_drop(charge(&packet), 0, self.len)
        {
            return false;
        }
        if self.weighted {
            let flow = self.flows.entry(id).or_default();
            if flow.is_empty() {
                self.round.push_back(id);
            }
            flow.push_back(packet);
        } else {
            if reserve {
                *self.counts.entry(id).or_default() += 1;
            }
            self.fifo.push_back(packet);
        }
        self.len += 1;
        true
    }

    fn pop(&mut self) -> Option<Packet> {
        self.len = self.len.checked_sub(1)?;
        if !self.weighted {
            let packet = self.fifo.pop_front()?;
            if let Some(n) = self.counts.get_mut(&packet.flow_id) {
                *n -= 1;
                if *n == 0 {
                    self.counts.remove(&packet.flow_id);
                }
            }
            return Some(packet);
        }
        let id = *self.round.front()?;
        if self.credit == 0 {
            self.credit = self.weights.get(&id).copied().unwrap_or(1);
        }
        let flow = self.flows.get_mut(&id)?;
        let packet = flow.pop_front();
        self.credit -= 1;
        if flow.is_empty() {
            self.round.pop_front();
            self.flows.remove(&id);
            self.credit = 0;
        } else if self.credit == 0 {
            self.round.rotate_left(1);
        }
        packet
    }
}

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
    mut input: mpsc::Receiver<SchedulerReaderMessage>,
    mut updates: mpsc::UnboundedReceiver<SchedulerWriterMessage>,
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
                SchedulerWriterMessage::SetFlowWeight(flow, weight) => queue.weight(flow, weight),
                SchedulerWriterMessage::RateLimit(spec) if spec.rate == 0 || spec.bucket_size == 0 => {
                    warn!(node_id, ?spec, "Ignored invalid WireGuard rate limit");
                }
                SchedulerWriterMessage::RateLimit(spec) => {
                    bucket = Some(TokenBucket::new(spec));
                    let dropped = queue.pace();
                    if dropped > 0 {
                        drops.add(dropped, FULL, None, None);
                    }
                }
                // The controller refuses probes unless the links use TCP.
                SchedulerWriterMessage::LinkProbePackets(_) => {}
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
                let mut push = |packet: Packet| {
                    let flow_id = packet.flow_id;
                    if !queue.push(packet) {
                        drops.add(1, FULL, None, Some(flow_id));
                    }
                };
                for message in incoming.drain(..) {
                    match message {
                        SchedulerReaderMessage::InboundPacket(packet) => push(packet),
                        SchedulerReaderMessage::InboundRun(run) => {
                            run.into_iter().flat_map(Run::into_packets).for_each(&mut push);
                        }
                    }
                }
            }
            else => return,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nextmini_messages::{Protocol, TokenBucketSpec};
    use tokio::time::{Duration, Instant, timeout};

    fn packet(flow: FlowId) -> Packet {
        let mut packet = Packet::from_vec(vec![0; 64]);
        packet.flow_id = flow;
        packet
    }

    #[test]
    fn fifo_reserves_eight_slots_per_quiet_flow_with_a_shared_ceiling() {
        let config = LocalConfig {
            queue_capacity: Some(8),
            ..Default::default()
        };
        let mut queue = Queue::new(&config);
        for flow in 0..33 {
            for _ in 0..8 {
                assert!(queue.push(packet(flow)));
            }
            assert!(!queue.push(packet(flow)));
        }
        assert!(!queue.push(packet(33)));
        assert_eq!(queue.pop().unwrap().flow_id, 0);
        assert!(queue.push(packet(0)));
        for flow in 0..33 {
            for _ in usize::from(flow == 0)..8 {
                assert_eq!(queue.pop().unwrap().flow_id, flow);
            }
        }
        assert_eq!(queue.pop().unwrap().flow_id, 0);
        assert!(queue.pop().is_none());
        assert!(queue.counts.is_empty());
    }

    #[test]
    fn default_queue_takes_the_bursts_of_several_senders() {
        let config = LocalConfig {
            protocol: Protocol::WireGuard,
            ..Default::default()
        };
        let mut queue = Queue::new(&config);
        let taken = (0..5000).take_while(|_| queue.push(packet(1))).count();
        assert_eq!(taken, 4000);
    }

    #[test]
    fn weighted_rounds_survive_batch_boundaries_and_reclaim_empty_flows() {
        let config = LocalConfig {
            scheduler_type: SchedulingDiscipline::Wrr,
            queue_capacity: Some(9),
            ..Default::default()
        };
        let mut queue = Queue::new(&config);
        queue.weight(1, 2);
        queue.weight(2, 0);
        for flow in [1, 1, 1, 1, 1, 1, 2, 2, 2] {
            assert!(queue.push(packet(flow)));
        }
        for _ in 0..8 {
            assert!(queue.push(packet(3)));
        }
        assert!(!queue.push(packet(3)));
        assert!(queue.push(packet(4)));
        assert!(!queue.push(packet(5)));
        for expected in [1, 1, 2, 3, 4, 1, 1, 2, 3, 1, 1, 2, 3, 3, 3, 3, 3, 3] {
            assert_eq!(queue.pop().unwrap().flow_id, expected);
        }
        assert!(queue.flows.is_empty());
        assert!(queue.round.is_empty());
    }

    #[test]
    fn a_full_weighted_queue_preserves_four_to_one_service_under_overload() {
        let mut queue = Queue {
            capacity: 24,
            weighted: true,
            ..Default::default()
        };
        queue.weight(2, 4);
        for (flow, share) in [(1, 24), (2, 12)] {
            for _ in 0..share {
                assert!(queue.push(packet(flow)));
            }
            assert!(!queue.push(packet(flow)));
        }
        for expected in [1, 2, 2, 2, 2].repeat(100) {
            assert_eq!(queue.pop().unwrap().flow_id, expected);
            queue.push(packet(1));
            queue.push(packet(2));
        }
    }

    #[test]
    fn red_keeps_its_own_limit_without_a_fifo_reserve() {
        let config = LocalConfig {
            queue_capacity: Some(10),
            scheduler_drop_strategy: DropStrategy::Red,
            ..Default::default()
        };
        let mut queue = Queue::new(&config);
        assert!(queue.red.is_some());
        // The average follows the queue length, so the tenth packet is dropped early.
        let mut red = Red::new(10, CapacityUnit::Packets, 0.9, 0.9, 1.0);
        red.weight_factor = 0;
        queue.red = Some(red);
        for _ in 0..9 {
            assert!(queue.push(packet(1)));
        }
        assert!(!queue.push(packet(2)));
        assert!(queue.pop().is_some());
        assert!(queue.push(packet(2)));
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
        assert!(busy.reader_sender.is_closed() && quiet.reader_sender.is_closed());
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

        let mut queue = Queue::new(&LocalConfig {
            protocol: Protocol::WireGuard,
            scheduler_drop_strategy: DropStrategy::Red,
            ..Default::default()
        });
        assert_eq!(queue.pace(), 0);
        // Without the averaging, every arrival is dropped from 90 % of the capacity on.
        queue.red.as_mut().unwrap().weight_factor = 0;
        for _ in 0..4000 {
            queue.push(packet(1));
        }
        assert!((700..=900).contains(&queue.len), "{}", queue.len);
    }

    #[tokio::test]
    async fn dropping_both_senders_and_a_blocked_output_ends_the_worker() {
        let queue = Queue {
            capacity: 1,
            ..Default::default()
        };
        let (send, input) = mpsc::channel(1);
        let (control, updates) = mpsc::unbounded_channel();
        let (out, ready) = mpsc::channel(1);
        out.try_send(Batch::from_iter([packet(1)])).unwrap();
        send.try_send(SchedulerReaderMessage::InboundPacket(packet(2)))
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
        assert!(a.reader_sender.is_closed());
        new.send(packet(5)).await;
        let (_, batch) = hops.recv(|id| id == 1).await.unwrap();
        assert_eq!(batch[0].flow_id, 5);
        hops.shutdown().await;
    }
}
