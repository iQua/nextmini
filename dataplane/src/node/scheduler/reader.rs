use std::collections::VecDeque;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::time::{Duration, Instant as StdInstant};

use ahash::AHashMap;
use tokio::sync::{Notify, Semaphore, mpsc};
use tracing::warn;

use nextmini_messages::SchedulingDiscipline;

use crate::node::FlowId;
use crate::node::config::LocalConfig;
use crate::node::packet::Packet;
use crate::node::run::Run;
use crate::node::scheduler::drop::{DropStrategy, PacketDrop};
use crate::node::scheduler::queue::SchedulerQueue;
use crate::node::scheduler::sched::SchedulerReaderMessage;

const MAX_MESSAGES: usize = 128;

// Leave room for short bursts beside a busy flow, with a fixed bound across all flows.
const SMALL_FLOW_PACKETS: usize = 8;
const EXTRA_FIFO_SLOTS: usize = 256;

/// Only the reader enqueues packets. The writer removes them in FIFO order,
/// so the reader can track each flow's share without sharing a counter.
pub(super) struct FifoReserve {
    recent: VecDeque<FlowId>,
    counts: AHashMap<FlowId, usize>,
}

impl FifoReserve {
    pub(super) fn for_config(config: &LocalConfig) -> (usize, Option<Self>) {
        let capacity = config.queue_capacity;
        if capacity == 0
            || config.channel_backpressure
            || !matches!(config.scheduler_type, SchedulingDiscipline::Fifo)
            || !matches!(config.scheduler_drop_strategy, DropStrategy::TailDrop)
        {
            return (capacity, None);
        }

        let limit = capacity + EXTRA_FIFO_SLOTS;
        let reserve = Self {
            recent: VecDeque::with_capacity(limit),
            // Leave space for deleted entries as flows turn over.
            counts: AHashMap::with_capacity(2 * limit),
        };
        (limit, Some(reserve))
    }

    fn should_drop(&mut self, flow: FlowId, queued: usize, capacity: usize) -> bool {
        // The last `queued` admissions were still in the FIFO at the length
        // sample. A concurrent dequeue is accounted for on the next packet.
        while self.recent.len() > queued {
            let old = self.recent.pop_front().unwrap();
            if let Entry::Occupied(mut count) = self.counts.entry(old) {
                *count.get_mut() -= 1;
                if *count.get() == 0 {
                    count.remove();
                }
            }
        }
        let count = self.counts.entry(flow);
        if queued >= capacity
            && (queued >= capacity + EXTRA_FIFO_SLOTS
                || matches!(&count, Entry::Occupied(n) if *n.get() >= SMALL_FLOW_PACKETS))
        {
            return true;
        }
        // No other producer can take this slot before enqueue.
        *count.or_default() += 1;
        self.recent.push_back(flow);
        false
    }
}

/// Producer side of scheduler
pub struct SchedulerReader {
    queue: Arc<dyn SchedulerQueue + Send + Sync>,
    packets_dropped: usize,
    pub(super) reserve: Option<FifoReserve>,
    drop_strategy: Box<dyn PacketDrop + Send + Sync>,
    queues_not_empty: Arc<Notify>,
    capacity: usize,
    capacity_semaphore: Option<Arc<Semaphore>>,
    receiver: mpsc::Receiver<SchedulerReaderMessage>,
    scheduler_type: SchedulingDiscipline,
    // rate-limited logging
    last_drop_log: StdInstant,
    drop_log_interval: Duration,
    drops_since_last_log: usize,
}

impl SchedulerReader {
    pub fn new(
        queue: Arc<dyn SchedulerQueue + Send + Sync>,
        drop_strategy: Box<dyn PacketDrop + Send + Sync>,
        queues_not_empty: Arc<Notify>,
        capacity: usize,
        capacity_semaphore: Option<Arc<Semaphore>>,
        receiver: mpsc::Receiver<SchedulerReaderMessage>,
        scheduler_type: SchedulingDiscipline,
    ) -> Self {
        Self {
            queue,
            packets_dropped: 0,
            reserve: None,
            drop_strategy,
            queues_not_empty,
            capacity,
            capacity_semaphore,
            receiver,
            scheduler_type,
            last_drop_log: StdInstant::now(),
            drop_log_interval: Duration::from_millis(500),
            drops_since_last_log: 0,
        }
    }

    pub async fn run(&mut self) {
        // When enqueue can wait, keep the remaining packets in the bounded channel.
        let limit = if self.capacity_semaphore.is_some() {
            1
        } else {
            MAX_MESSAGES
        };
        let mut messages = Vec::with_capacity(limit);
        while self.receiver.recv_many(&mut messages, limit).await > 0 {
            for message in messages.drain(..) {
                match message {
                    SchedulerReaderMessage::InboundPacket(packet) => self.enqueue(packet).await,
                    SchedulerReaderMessage::InboundRun(run) => {
                        for packet in run.into_iter().flat_map(Run::into_packets) {
                            self.enqueue(packet).await;
                        }
                    }
                }
            }
        }
    }

    async fn enqueue(&mut self, packet: Packet) {
        let flow_id = packet.flow_id;

        // If we are running with backpressure enabled, ensure the scheduler queue itself applies
        // backpressure instead of dropping when full.
        if let Some(semaphore) = &self.capacity_semaphore {
            match semaphore.acquire().await {
                Ok(permit) => permit.forget(),
                Err(_) => {
                    self.packets_dropped += 1;
                    return;
                }
            }
        }

        let queue_len = self.queue.queue_len(flow_id);

        if self.capacity_semaphore.is_none() {
            let should_drop_packet = match &mut self.reserve {
                Some(reserve) => reserve.should_drop(flow_id, queue_len, self.capacity),
                None => self
                    .drop_strategy
                    .should_drop(packet.packet_size, queue_len, queue_len),
            };

            // the case that this packet will be dropped
            if should_drop_packet {
                self.packets_dropped += 1;
                self.drops_since_last_log += 1;

                // aggregate + rate-limit logging
                let now = StdInstant::now();
                if now.duration_since(self.last_drop_log) >= self.drop_log_interval {
                    warn!(
                        "{:?}: dropped {} packets in the last {:?} (queue len: {}/{}, total dropped: {})",
                        self.scheduler_type,
                        self.drops_since_last_log,
                        self.drop_log_interval,
                        queue_len,
                        self.capacity,
                        self.packets_dropped
                    );
                    self.drops_since_last_log = 0;
                    self.last_drop_log = now;
                }
                return;
            }
        }

        let can_batch = packet.envelope.lossless || packet.is_tcp_data();

        if self.queue.enqueue(packet).is_err() {
            self.packets_dropped += 1;
            self.drops_since_last_log += 1;

            if let Some(semaphore) = &self.capacity_semaphore {
                semaphore.add_permits(1);
            }

            let now = StdInstant::now();
            if now.duration_since(self.last_drop_log) >= self.drop_log_interval {
                warn!(
                    "{:?}: queue full — dropped {} packets in the last {:?} (capacity: {})",
                    self.scheduler_type,
                    self.drops_since_last_log,
                    self.drop_log_interval,
                    self.capacity
                );
                self.drops_since_last_log = 0;
                self.last_drop_log = now;
            }
        } else if !can_batch || queue_len != 1 {
            // Only a second TCP data packet or lossless frame may wait for a batch.
            self.queues_not_empty.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::time::{Duration, timeout};

    #[derive(Default)]
    struct MockQueue {
        enqueued_flows: Mutex<Vec<FlowId>>,
        queue_len_value: AtomicUsize,
        enqueue_should_fail: AtomicBool,
    }

    impl MockQueue {
        fn new() -> Self {
            Self::default()
        }

        fn set_queue_len(&self, len: usize) {
            self.queue_len_value.store(len, Ordering::SeqCst);
        }

        fn fail_next_enqueue(&self) {
            self.enqueue_should_fail.store(true, Ordering::SeqCst);
        }

        fn enqueued_flows(&self) -> Vec<FlowId> {
            self.enqueued_flows.lock().unwrap().clone()
        }
    }

    impl SchedulerQueue for MockQueue {
        fn enqueue(&self, packet: Packet) -> Result<(), Packet> {
            if self.enqueue_should_fail.swap(false, Ordering::SeqCst) {
                return Err(packet);
            }

            self.queue_len_value.fetch_add(1, Ordering::SeqCst);
            self.enqueued_flows.lock().unwrap().push(packet.flow_id);
            Ok(())
        }

        fn collect_packets(&self, _batch: &mut Vec<Packet>, _max_packets: usize) {
            self.queue_len_value.store(0, Ordering::SeqCst);
        }

        fn is_empty(&self) -> bool {
            self.queue_len_value.load(Ordering::SeqCst) == 0
        }

        fn queue_len(&self, _flow_id: FlowId) -> usize {
            self.queue_len_value.load(Ordering::SeqCst)
        }

        fn set_flow_weight(&self, _flow_id: FlowId, _weight: usize) {}
    }

    #[derive(Clone)]
    struct RecordingDrop {
        response: bool,
        calls: Arc<Mutex<Vec<(usize, usize, usize)>>>,
    }

    type CallRecord = Arc<Mutex<Vec<(usize, usize, usize)>>>;

    impl RecordingDrop {
        fn new(response: bool) -> (Self, CallRecord) {
            let calls = Arc::new(Mutex::new(Vec::new()));
            (
                Self {
                    response,
                    calls: Arc::clone(&calls),
                },
                calls,
            )
        }
    }

    impl PacketDrop for RecordingDrop {
        fn should_drop(
            &mut self,
            packet_size: usize,
            byte_size: usize,
            queue_length: usize,
        ) -> bool {
            self.calls
                .lock()
                .unwrap()
                .push((packet_size, byte_size, queue_length));
            self.response
        }
    }

    fn make_tcp_packet(flow_id: FlowId, flags: u8) -> Packet {
        // Build a TCP packet with payload so it is treated as TCP data.
        // IPv4 header (20) + TCP header (20) + payload (20) = 60 bytes total.
        let packet_size = 60;
        let mut buf = vec![0; packet_size];

        // IPv4 header with TCP protocol marker.
        buf[0] = 0x45;
        buf[2] = 0;
        buf[3] = packet_size as u8;
        buf[9] = 6; // TCP

        // TCP header.
        let tcp_offset = 20;
        buf[tcp_offset + 12] = 0x50;
        buf[tcp_offset + 13] = flags;

        let mut packet = Packet::from_vec(buf);
        packet.flow_id = flow_id;
        packet
    }

    fn make_non_tcp_packet(flow_id: FlowId) -> Packet {
        let packet_size = 40;
        let mut buf = vec![0; packet_size];

        buf[0] = 0x45;
        buf[9] = 17; // UDP
        let tcp_offset = 20;
        buf[tcp_offset + 12] = 0x50;
        buf[tcp_offset + 13] = 0;

        let mut packet = Packet::from_vec(buf);
        packet.flow_id = flow_id;
        packet
    }

    fn build_reader(
        queue: Arc<MockQueue>,
        dropper: Box<dyn PacketDrop + Send + Sync>,
        notify: Arc<Notify>,
    ) -> SchedulerReader {
        let (_tx, rx) = mpsc::channel(8);
        let queue_trait: Arc<dyn SchedulerQueue + Send + Sync> = queue.clone();
        SchedulerReader::new(
            queue_trait,
            dropper,
            notify,
            16,
            None,
            rx,
            SchedulingDiscipline::Fifo,
        )
    }

    fn tail_drop_reader(capacity: usize) -> SchedulerReader {
        use crate::node::scheduler::drop::{CapacityUnit, TailDrop};
        use crate::node::scheduler::fifo::FifoQueue;

        let (slots, reserve) = FifoReserve::for_config(&LocalConfig {
            queue_capacity: capacity,
            ..LocalConfig::default()
        });
        let mut reader = SchedulerReader::new(
            Arc::new(FifoQueue::new(slots)),
            Box::new(TailDrop::new(capacity, CapacityUnit::Packets)),
            Arc::new(Notify::new()),
            capacity,
            None,
            mpsc::channel(1).1,
            SchedulingDiscipline::Fifo,
        );
        reader.reserve = reserve;
        reader
    }

    #[tokio::test]
    async fn full_fifo_admits_only_flows_with_fewer_than_eight_packets_still_queued() {
        let mut reader = tail_drop_reader(2);
        for _ in 0..9 {
            reader.enqueue(make_tcp_packet(1, 0)).await;
            reader.enqueue(make_non_tcp_packet(2)).await;
        }
        assert_eq!(reader.queue.queue_len(1), 16);
        assert_eq!(reader.packets_dropped, 2);

        // Only flow 1 has room for another packet after the first dequeue.
        reader.queue.collect_packets(&mut Vec::new(), 1);
        reader.enqueue(make_non_tcp_packet(2)).await;
        assert_eq!(reader.queue.queue_len(2), 15);
        reader.enqueue(make_tcp_packet(1, 0)).await;
        assert_eq!(reader.queue.queue_len(1), 16);
    }

    #[tokio::test]
    async fn fifo_limits_small_flows_to_256_extra_places_in_total() {
        let mut reader = tail_drop_reader(9);
        for _ in 0..9 {
            reader.enqueue(make_tcp_packet(1, 0)).await;
        }
        assert_eq!(reader.packets_dropped, 0);

        // Of 33 new flows, only 32 can fit eight packets each.
        for flow in 2..=34 {
            for _ in 0..8 {
                reader.enqueue(make_non_tcp_packet(flow)).await;
            }
        }
        assert_eq!(reader.queue.queue_len(1), 9 + 256);
        assert_eq!(reader.packets_dropped, 8);
    }

    #[tokio::test]
    async fn fifo_forgets_flows_after_their_last_packet_leaves() {
        let mut reader = tail_drop_reader(1);
        reader.enqueue(make_non_tcp_packet(1)).await;
        reader.queue.collect_packets(&mut Vec::new(), 1);
        reader.enqueue(make_non_tcp_packet(2)).await;
        assert_eq!(reader.reserve.unwrap().counts.len(), 1);
    }

    #[test]
    fn backpressure_red_and_weighted_queues_keep_the_configured_capacity() {
        use DropStrategy::{Red, TailDrop};
        use SchedulingDiscipline::{Fifo, Wrr};

        for (channel_backpressure, scheduler_type, scheduler_drop_strategy) in [
            (true, Fifo, TailDrop),
            (false, Fifo, Red),
            (false, Wrr, TailDrop),
        ] {
            let config = LocalConfig {
                channel_backpressure,
                scheduler_type,
                scheduler_drop_strategy,
                ..LocalConfig::default()
            };
            let (slots, reserve) = FifoReserve::for_config(&config);
            assert_eq!(slots, config.queue_capacity);
            assert!(reserve.is_none());
        }
    }

    #[tokio::test]
    async fn backpressure_leaves_later_packets_in_the_channel_while_the_queue_is_full() {
        use crate::node::scheduler::fifo::FifoQueue;
        let (tx, rx) = mpsc::channel(3);
        let queue = Arc::new(FifoQueue::new(1));
        let capacity = Arc::new(Semaphore::new(1));
        let (dropper, _) = RecordingDrop::new(true);
        let mut reader = SchedulerReader::new(
            queue.clone(),
            Box::new(dropper),
            Arc::new(Notify::new()),
            1,
            Some(capacity.clone()),
            rx,
            SchedulingDiscipline::Fifo,
        );
        for id in 1..=3 {
            tx.try_send(SchedulerReaderMessage::InboundPacket(make_tcp_packet(
                id, 0,
            )))
            .unwrap();
        }
        let mut drain = std::pin::pin!(reader.run());
        let mut received = Vec::new();
        for id in 1..=3 {
            assert!(futures_util::poll!(&mut drain).is_pending());
            if id == 1 {
                // One packet in the queue, one waiting for space, and the third still in the channel.
                assert_eq!(tx.capacity(), 2);
            }
            queue.collect_packets(&mut received, 1);
            assert_eq!(received.pop().unwrap().flow_id, id);
            capacity.add_permits(1);
        }
        drop(tx);
        assert!(futures_util::poll!(&mut drain).is_ready());
    }

    #[tokio::test]
    async fn red_and_weighted_round_robin_count_packets_within_runs() {
        use crate::node::scheduler::drop::{CapacityUnit, Red};
        use crate::node::scheduler::sched::SchedulerHandle;
        use crate::node::scheduler::wrr::WrrQueue;

        let (tx, rx) = mpsc::channel(16);
        let mut sender = SchedulerHandle::new_for_test(tx, false);
        let queue = Arc::new(WrrQueue::new(8));
        // With the average equal to the queue length, every packet after the fourth must drop.
        let mut red = Red::new(8, CapacityUnit::Packets, 0.5, 0.5, 1.0);
        red.weight_factor = 0;
        let mut reader = SchedulerReader::new(
            queue.clone(),
            Box::new(red),
            Arc::new(Notify::new()),
            8,
            None,
            rx,
            SchedulingDiscipline::Wrr,
        );
        for (flow, weight) in [(1, 2), (2, 1)] {
            queue.set_flow_weight(flow, weight);
            let packets = (0..7)
                .map(|id| {
                    let mut packet = Packet::from_vec(vec![id]);
                    packet.flow_id = flow;
                    packet
                })
                .collect();
            sender.send_run(Run::split(packets).next().unwrap());
        }
        drop(sender);
        reader.run().await;
        assert_eq!(reader.packets_dropped, 6);
        let mut batch = Vec::new();
        queue.collect_packets(&mut batch, 6);
        assert_eq!(batch.len(), 6);
        for round in batch.chunks(3) {
            assert_eq!(round.iter().filter(|p| p.flow_id == 1).count(), 2);
            assert_eq!(round.iter().filter(|p| p.flow_id == 2).count(), 1);
        }
        queue.collect_packets(&mut batch, 8);
        for flow in [1, 2] {
            let ids: Vec<_> = batch
                .iter()
                .filter(|p| p.flow_id == flow)
                .map(|p| p.bytes()[0])
                .collect();
            assert_eq!(ids, [0, 1, 2, 3]);
        }
        assert!(queue.is_empty());
    }

    #[tokio::test]
    async fn reader_returns_when_the_input_channel_closes() {
        let (dropper, _) = RecordingDrop::new(false);
        let mut reader = build_reader(
            Arc::new(MockQueue::new()),
            Box::new(dropper),
            Arc::new(Notify::new()),
        );
        timeout(Duration::from_secs(1), reader.run())
            .await
            .expect("closed input must stop the reader");
    }

    #[tokio::test]
    async fn enqueue_drops_packet_when_drop_strategy_requests() {
        let queue = Arc::new(MockQueue::new());
        queue.set_queue_len(3);

        let notify = Arc::new(Notify::new());
        let (dropper, calls) = RecordingDrop::new(true);
        let mut reader = build_reader(queue.clone(), Box::new(dropper), notify.clone());

        reader.enqueue(make_tcp_packet(1, 0x00)).await;

        assert_eq!(reader.packets_dropped, 1);
        assert!(queue.enqueued_flows().is_empty());

        assert!(
            timeout(Duration::from_millis(10), notify.notified())
                .await
                .is_err(),
            "Drop case should not trigger queue notification"
        );

        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0], (60, 3, 3));
    }

    #[tokio::test]
    async fn enqueue_drops_when_queue_rejects_packet() {
        let queue = Arc::new(MockQueue::new());
        queue.set_queue_len(2);
        queue.fail_next_enqueue();

        let notify = Arc::new(Notify::new());
        let (dropper, _) = RecordingDrop::new(false);
        let mut reader = build_reader(queue.clone(), Box::new(dropper), notify.clone());

        reader.enqueue(make_tcp_packet(2, 0x00)).await;

        assert_eq!(reader.packets_dropped, 1);
        assert!(queue.enqueued_flows().is_empty());
        assert!(
            timeout(Duration::from_millis(10), notify.notified())
                .await
                .is_err(),
            "Queue rejection should not notify the consumer"
        );
    }

    #[tokio::test]
    async fn enqueue_non_tcp_packet_notifies_immediately() {
        let queue = Arc::new(MockQueue::new());
        queue.set_queue_len(0);

        let notify = Arc::new(Notify::new());
        let (dropper, _) = RecordingDrop::new(false);
        let mut reader = build_reader(queue.clone(), Box::new(dropper), notify.clone());

        reader.enqueue(make_non_tcp_packet(3)).await;

        assert_eq!(queue.enqueued_flows(), vec![3]);
        notify.notified().await;
    }

    #[tokio::test]
    async fn lossless_frames_below_threshold_do_not_wake_the_writer() {
        use crate::node::header::{Header, TEST_HEADER};
        use crate::node::network::scope::TransportScope;
        let queue = Arc::new(MockQueue::new());
        queue.set_queue_len(1);
        let notify = Arc::new(Notify::new());
        let (dropper, _) = RecordingDrop::new(false);
        let mut reader = build_reader(queue.clone(), Box::new(dropper), notify.clone());
        let packet = Packet::from_link(
            Header {
                kind: 0x88b5,
                ..TEST_HEADER
            },
            TransportScope::Default,
            vec![0; 32].into(),
        );
        let id = packet.flow_id;
        reader.enqueue(packet).await;
        assert_eq!(queue.enqueued_flows(), [id]);
        assert!(timeout(Duration::ZERO, notify.notified()).await.is_err());
    }

    #[tokio::test]
    async fn enqueue_tcp_data_below_threshold_does_not_notify() {
        let queue = Arc::new(MockQueue::new());
        // With the new logic, notification occurs when the queue was empty
        // or when updated_len > 2. Set initial len to 1 so updated_len = 2
        // remains below the threshold and does not notify.
        queue.set_queue_len(1);

        let notify = Arc::new(Notify::new());
        let (dropper, _) = RecordingDrop::new(false);
        let mut reader = build_reader(queue.clone(), Box::new(dropper), notify.clone());

        reader.enqueue(make_tcp_packet(4, 0x00)).await;

        assert_eq!(queue.enqueued_flows(), vec![4]);
        assert!(
            timeout(Duration::from_millis(10), notify.notified())
                .await
                .is_err(),
            "TCP data below threshold should not wake the consumer"
        );
    }

    #[tokio::test]
    async fn enqueue_tcp_data_above_threshold_notifies_consumer() {
        let queue = Arc::new(MockQueue::new());
        queue.set_queue_len(3);

        let notify = Arc::new(Notify::new());
        let (dropper, _) = RecordingDrop::new(false);
        let mut reader = build_reader(queue.clone(), Box::new(dropper), notify.clone());

        reader.enqueue(make_tcp_packet(5, 0x00)).await;

        assert_eq!(queue.enqueued_flows(), vec![5]);
        notify.notified().await;
    }
}
