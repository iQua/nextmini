//! One task for each TCP or QUIC link owns its queue and sends from it.
use std::future::pending;
use std::pin::pin;

use futures_util::FutureExt;
use tokio::sync::mpsc;
use tracing::error;

use super::queue::Queue;
use super::sched::{SchedulerMessage, SchedulerUpdate};
use super::token_bucket::TokenBucket;
use crate::node::config::LocalConfig;
use crate::node::network::framing::Drops;
use crate::node::network::interface::NetworkInterfaceHandle;
use crate::node::packet::Packet;

// Each round ends with a yield. Send more packets per yield on a busy link.
const MAX_ROUND_PACKETS: usize = 256;

// Keep paced rounds short because rate changes take effect between rounds.
const MAX_LIMITED_ROUND_PACKETS: usize = 32;

pub(super) struct LinkScheduler {
    intake: Intake,
    updates: mpsc::UnboundedReceiver<SchedulerUpdate>,
    link: NetworkInterfaceHandle,
    bucket: Option<TokenBucket>,
    probes: Vec<Packet>,
}

/// The half that keeps working while a send waits for the network or for a rate.
struct Intake {
    queue: Queue,
    input: mpsc::Receiver<SchedulerMessage>,
    messages: Vec<SchedulerMessage>,
    backpressure: bool,
    drops: Drops,
}

impl Intake {
    /// Queues what waits in the channel, and returns false once every sender is gone.
    /// `sending` packets have left the queue but still occupy their places.
    async fn take(&mut self, sending: usize) -> bool {
        let limit = if self.backpressure {
            // Every message is one packet here. Those without a place stay in the channel.
            self.queue.capacity.saturating_sub(self.queue.len + sending)
        } else {
            self.input.max_capacity()
        };
        if limit == 0 {
            return pending().await;
        }
        let open = self.input.recv_many(&mut self.messages, limit).await > 0;
        let messages = self.messages.drain(..).flat_map(SchedulerMessage::packets);
        if self.backpressure {
            messages.for_each(|packet| self.queue.add(packet));
        } else {
            self.queue
                .push_all(messages, &mut self.drops, "scheduler queue is full");
        }
        open
    }

    /// Finishes a send. Meanwhile packets must not pile up in the channel, where the drop rule and
    /// the weights don't see them. Returns false once every sender is gone.
    async fn take_during(&mut self, send: impl Future<Output = ()>, sending: usize) -> bool {
        let mut send = pin!(send);
        loop {
            tokio::select! {
                biased;
                () = &mut send => return true,
                open = self.take(sending) => if !open { return false },
            }
        }
    }
}

impl LinkScheduler {
    pub(super) fn new(
        config: &LocalConfig,
        link: NetworkInterfaceHandle,
        input: mpsc::Receiver<SchedulerMessage>,
        updates: mpsc::UnboundedReceiver<SchedulerUpdate>,
    ) -> Self {
        Self {
            intake: Intake {
                queue: Queue::for_stream(config),
                input,
                messages: Vec::new(),
                backpressure: config.channel_backpressure,
                drops: Drops::default(),
            },
            updates,
            link,
            bucket: None,
            probes: Vec::new(),
        }
    }

    /// Drops the queue and returns the link that it fed.
    pub(super) fn into_link(self) -> NetworkInterfaceHandle {
        self.link
    }

    /// Sends until every handle is gone.
    pub(super) async fn run(&mut self) {
        loop {
            while let Ok(update) = self.updates.try_recv() {
                self.apply(update);
            }
            if !self.probes.is_empty() {
                let probes = std::mem::take(&mut self.probes);
                if !self
                    .intake
                    .take_during(send(&mut self.link, None, probes), 0)
                    .await
                {
                    return;
                }
            }

            let open = if self.intake.queue.len > 0 {
                self.intake.take(0).now_or_never().unwrap_or(true)
            } else {
                tokio::select! {
                    biased;
                    update = self.updates.recv() => {
                        let Some(update) = update else { return };
                        self.apply(update);
                        continue;
                    }
                    open = self.intake.take(0) => open,
                }
            };
            if !open {
                return;
            }

            let limit = if self.bucket.is_some() {
                MAX_LIMITED_ROUND_PACKETS
            } else {
                MAX_ROUND_PACKETS
            };
            let queue = &mut self.intake.queue;
            let sending = queue.len.min(limit);
            let mut round = Vec::with_capacity(sending);
            round.extend(std::iter::from_fn(|| queue.pop()).take(sending));
            let send = send(&mut self.link, self.bucket.as_mut(), round);
            if !self.intake.take_during(send, sending).await {
                return;
            }

            // Let the tasks that fill the channel run before the next round.
            tokio::task::yield_now().await;
        }
    }

    fn apply(&mut self, update: SchedulerUpdate) {
        match update {
            SchedulerUpdate::RateLimit(spec) => self.bucket = Some(TokenBucket::new(spec)),
            SchedulerUpdate::SetFlowWeight(flow_id, weight) => {
                self.intake.queue.weight(flow_id, weight);
            }
            SchedulerUpdate::LinkProbePackets(packets) => self.probes.extend(packets),
        }
    }
}

async fn send(
    link: &mut NetworkInterfaceHandle,
    bucket: Option<&mut TokenBucket>,
    packets: Vec<Packet>,
) {
    if let Some(bucket) = bucket {
        bucket.send(link, packets).await;
    } else if let Err(error) = link.send(packets).await {
        error!(%error, "Sending on a link failed");
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures_util::poll;
    use nextmini_messages::{SchedulingDiscipline, TokenBucketSpec};
    use tokio::io::AsyncReadExt;
    use tokio::sync::oneshot;
    use tokio::time::timeout;

    use super::*;
    use crate::node::FlowId;
    use crate::node::processor::ProcessorHandle;
    use crate::node::scheduler::drop::DropStrategy;
    use crate::node::scheduler::sched::tests::connected_interface;

    fn packet(flow: FlowId, id: u8) -> Packet {
        let mut packet = Packet::from_vec(vec![id; 20]);
        packet.flow_id = flow;
        packet.envelope = crate::node::packet::Envelope::Link(crate::node::header::TEST_HEADER);
        packet
    }

    fn intake(config: &LocalConfig) -> (Intake, mpsc::Sender<SchedulerMessage>) {
        let (sender, input) = mpsc::channel(config.channel_capacity);
        let intake = Intake {
            queue: Queue::for_stream(config),
            input,
            messages: Vec::new(),
            backpressure: config.channel_backpressure,
            drops: Drops::default(),
        };
        (intake, sender)
    }

    /// Offers packets to a link whose send never finishes. Returns the flows of the packets that
    /// the link would send next, and how many it dropped.
    async fn offer_to_a_stalled_link(
        config: LocalConfig,
        weights: &[(FlowId, usize)],
        flows: impl IntoIterator<Item = FlowId>,
    ) -> (Vec<FlowId>, u64) {
        // A channel this small loses packets as soon as they pile up in it.
        let (mut intake, sender) = intake(&LocalConfig {
            channel_capacity: 1,
            queue_capacity: Some(8),
            ..config
        });
        for &(flow, weight) in weights {
            intake.queue.weight(flow, weight);
        }
        {
            let mut stalled = pin!(intake.take_during(pending(), 0));
            for flow in flows {
                let _ = sender.try_send(SchedulerMessage::InboundPacket(packet(flow, 0)));
                assert!(poll!(&mut stalled).is_pending());
                tokio::task::yield_now().await; // Tokio limits the work of one poll of this test.
            }
        }
        let queue = &mut intake.queue;
        let kept = std::iter::from_fn(|| queue.pop()).map(|packet| packet.flow_id);
        (kept.collect(), intake.drops.count)
    }

    #[tokio::test]
    async fn a_stalled_link_keeps_the_reserve_for_small_flows() {
        let flows = [vec![1; 20], vec![2; 9]].concat();
        let (kept, dropped) = offer_to_a_stalled_link(LocalConfig::default(), &[], flows).await;
        assert_eq!(kept, [[1; 8], [2; 8]].concat());
        assert_eq!(dropped, 13);
    }

    #[tokio::test]
    async fn a_stalled_link_still_drops_early_with_red() {
        let config = LocalConfig {
            scheduler_drop_strategy: DropStrategy::Red,
            ..LocalConfig::default()
        };
        // The average passes 90 % of the capacity after some 1,200 arrivals at a full queue.
        let flows = [vec![1; 4000], vec![2]].concat();
        let (kept, dropped) = offer_to_a_stalled_link(config, &[], flows).await;
        assert_eq!(kept, [1; 8]);
        assert_eq!(dropped, 3993);
    }

    #[tokio::test]
    async fn a_stalled_link_keeps_the_weights_and_the_places_of_every_flow() {
        let config = LocalConfig {
            scheduler_type: SchedulingDiscipline::Wrr,
            ..LocalConfig::default()
        };
        let flows = [vec![1; 20], vec![2; 20]].concat();
        let (kept, dropped) = offer_to_a_stalled_link(config, &[(1, 3)], flows).await;
        assert_eq!(kept, [1, 1, 1, 2, 1, 1, 1, 2, 1, 1, 2, 2, 2, 2, 2, 2]);
        assert_eq!(dropped, 24);
    }

    #[tokio::test]
    async fn with_backpressure_a_place_becomes_free_only_after_the_send() {
        let (mut intake, sender) = intake(&LocalConfig {
            channel_backpressure: true,
            channel_capacity: 4,
            queue_capacity: Some(3),
            ..LocalConfig::default()
        });
        for id in 0..4 {
            let message = SchedulerMessage::InboundPacket(packet(1, id));
            sender.try_send(message).unwrap();
        }
        let (sent, done) = oneshot::channel::<()>();
        {
            let mut send = pin!(intake.take_during(done.map(|_| ()), 2));
            assert!(poll!(&mut send).is_pending());
            assert_eq!(sender.capacity(), 1);
            sent.send(()).unwrap();
            assert!(send.await);
        }
        assert!(intake.take(0).await);
        assert_eq!((intake.queue.len, sender.capacity()), (3, 3));
        assert!(intake.take(0).now_or_never().is_none());
        assert_eq!(intake.drops.count, 0);
    }

    #[tokio::test]
    async fn red_and_weighted_round_robin_count_packets_within_runs() {
        use crate::node::run::Run;
        use crate::node::scheduler::drop::{CapacityUnit, Red};
        use crate::node::scheduler::sched::SchedulerHandle;

        let (mut intake, sender) = intake(&LocalConfig {
            scheduler_type: SchedulingDiscipline::Wrr,
            queue_capacity: Some(8),
            ..LocalConfig::default()
        });
        // With the average equal to the queue length, every packet after the fourth must drop.
        let mut red = Red::new(8, CapacityUnit::Packets, 0.5, 0.5, 1.0);
        red.weight_factor = 0;
        intake.queue.red = Some(red);
        intake.queue.weight(1, 2);
        let mut sender = SchedulerHandle::new_for_test(sender, false);
        for flow in [1, 2] {
            let packets = (0..7).map(|id| packet(flow, id)).collect();
            sender.send_run(Run::split(packets).next().unwrap());
        }
        assert!(intake.take(0).await);
        assert_eq!(intake.drops.count, 6);
        let queue = &mut intake.queue;
        let kept: Vec<_> = std::iter::from_fn(|| queue.pop())
            .map(|packet| (packet.flow_id, packet.bytes()[0]))
            .collect();
        let expected = [
            (1, 0),
            (1, 1),
            (2, 0),
            (1, 2),
            (1, 3),
            (2, 1),
            (2, 2),
            (2, 3),
        ];
        assert_eq!(kept, expected);
    }

    async fn scheduler(
        config: LocalConfig,
    ) -> (
        LinkScheduler,
        mpsc::Sender<SchedulerMessage>,
        mpsc::UnboundedSender<SchedulerUpdate>,
        tokio::net::TcpStream,
    ) {
        let processors = ProcessorHandle::new(LocalConfig::default());
        let (link, peer) = connected_interface(&processors).await;
        let (sender, input) = mpsc::channel(config.channel_capacity);
        let (control, updates) = mpsc::unbounded_channel();
        let scheduler = LinkScheduler::new(&config, link, input, updates);
        (scheduler, sender, control, peer)
    }

    #[tokio::test]
    async fn the_task_returns_when_either_channel_closes() {
        let (mut scheduler, sender, control, _peer) = scheduler(LocalConfig::default()).await;
        drop(control);
        timeout(Duration::from_secs(1), scheduler.run())
            .await
            .expect("a closed control channel must stop the task");
        let (control, updates) = mpsc::unbounded_channel();
        scheduler.updates = updates;
        drop(sender);
        timeout(Duration::from_secs(1), scheduler.run())
            .await
            .expect("a closed packet channel must stop the task");
        drop(control);
    }

    #[tokio::test]
    async fn a_round_takes_256_packets_and_with_a_rate_32() {
        let limit = TokenBucketSpec {
            rate: 100_000,
            bucket_size: 100_000,
        };
        for (packets, limit) in [(256, None), (32, Some(limit))] {
            let (mut scheduler, sender, control, _peer) = scheduler(LocalConfig::default()).await;
            for _ in 0..=packets {
                let message = SchedulerMessage::InboundPacket(packet(1, 0));
                sender.try_send(message).unwrap();
            }
            if let Some(spec) = limit {
                assert!(control.send(SchedulerUpdate::RateLimit(spec)).is_ok());
            }
            // The task sends one round before it yields.
            assert!(poll!(pin!(scheduler.run())).is_pending());
            assert_eq!(scheduler.intake.queue.len, 1);
        }
    }

    #[tokio::test]
    async fn with_backpressure_a_slow_peer_gets_every_packet_in_order() {
        let (mut scheduler, sender, _control, mut peer) = scheduler(LocalConfig {
            channel_backpressure: true,
            channel_capacity: 1,
            queue_capacity: Some(3),
            ..LocalConfig::default()
        })
        .await;
        let task = tokio::spawn(async move { scheduler.run().await });
        let send = async {
            for id in 0..=255 {
                // Together the packets are larger than the socket buffers.
                let mut large = Packet::from_vec(vec![id; 60_000]);
                large.envelope =
                    crate::node::packet::Envelope::Link(crate::node::header::TEST_HEADER);
                let message = SchedulerMessage::InboundPacket(large);
                sender.send(message).await.unwrap();
            }
        };
        let receive = async {
            let mut records = crate::node::network::framing::RecordReader::default();
            for id in 0..=255 {
                let received = crate::node::network::framing::read_record(&mut peer, &mut records)
                    .await
                    .unwrap();
                assert_eq!(received.bytes(), [id; 60_000]);
            }
        };
        timeout(Duration::from_secs(10), async {
            tokio::join!(send, receive)
        })
        .await
        .expect("the link lost packets");
        drop(sender);
        task.await.unwrap();
        // The writing half closes with the link, not before.
        assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
    }
}
