use std::sync::Arc;

use tokio::sync::{Notify, Semaphore, mpsc, oneshot};
use tokio_util::task::AbortOnDropHandle;
use tracing::error;

use nextmini_messages::{SchedulingDiscipline, TokenBucketSpec};

use crate::node::FlowId;
use crate::node::config::LocalConfig;
use crate::node::network::framing::Drops;
use crate::node::network::interface::NetworkInterfaceHandle;
use crate::node::packet::Packet;
use crate::node::run::Run;
use crate::node::scheduler::drop::{CapacityUnit, DropStrategy, PacketDrop, Red, TailDrop};
use crate::node::scheduler::fifo::FifoQueue;
use crate::node::scheduler::queue::SchedulerQueue;
use crate::node::scheduler::reader::{FifoReserve, SchedulerReader};
use crate::node::scheduler::writer::SchedulerWriter;
use crate::node::scheduler::wrr::WrrQueue;

/// The types of messages sent to the scheduler.
#[derive(Debug)]
pub enum SchedulerReaderMessage {
    InboundPacket(Packet),
    /// Only the first reserved slot carries the run.
    InboundRun(Option<Run>),
}

/// The rate limit is to be sent by the processor, and in the unit of bytes per second.
pub enum SchedulerWriterMessage {
    RateLimit(TokenBucketSpec),
    SetFlowWeight(FlowId, usize),
    /// Link-probe packets sent directly to the network interface.
    LinkProbePackets(Vec<Packet>),
}

/// The handle for the scheduler actor, which is between the processors and the network interface.
#[derive(Clone, Debug)]
pub struct SchedulerHandle {
    reader_sender: mpsc::Sender<SchedulerReaderMessage>,
    writer_sender: mpsc::UnboundedSender<SchedulerWriterMessage>,
    backpressure: bool,
    drops: Drops,
    // Dropping the last handle must also interrupt a blocked socket write or a rate-limit wait.
    _in_use: Arc<oneshot::Sender<()>>,
}

impl SchedulerHandle {
    const DROP_REASON: &str = "scheduler channel full or closed";

    pub fn new(config: LocalConfig, mut net_interface: NetworkInterfaceHandle) -> Self {
        let (reader_sender, reader_receiver) = mpsc::channel(config.channel_capacity);
        let (writer_sender, writer_receiver) = mpsc::unbounded_channel();
        let backpressure = config.channel_backpressure;

        let capacity = config.queue_capacity;
        let capacity_unit = CapacityUnit::Packets;

        let packet_drop: Box<dyn PacketDrop + Send + Sync> = match config.scheduler_drop_strategy {
            DropStrategy::TailDrop => Box::new(TailDrop::new(capacity, capacity_unit)),
            DropStrategy::Red => Box::new(Red::new(capacity, capacity_unit, 0.7, 0.9, 0.8)),
        };

        let (fifo_capacity, reserve) = FifoReserve::for_config(&config);
        let queue_strategy: Arc<dyn SchedulerQueue + Send + Sync> = match config.scheduler_type {
            SchedulingDiscipline::Fifo => Arc::new(FifoQueue::new(fifo_capacity)),
            SchedulingDiscipline::Wrr => Arc::new(WrrQueue::new(capacity)),
        };

        let queues_not_empty = Arc::new(Notify::new());

        // When channel backpressure is enabled, also apply it to the scheduler queue so we block
        // instead of dropping when the queue reaches capacity.
        let capacity_semaphore = if config.channel_backpressure && capacity > 0 {
            Some(Arc::new(Semaphore::new(capacity)))
        } else {
            None
        };

        let mut reader = SchedulerReader::new(
            queue_strategy.clone(),
            packet_drop,
            queues_not_empty.clone(),
            capacity,
            capacity_semaphore.clone(),
            reader_receiver,
            config.scheduler_type,
        );
        reader.reserve = reserve;

        let mut network_reader = net_interface.take_reader_task();
        let mut writer = SchedulerWriter::new(
            queue_strategy,
            net_interface,
            queues_not_empty,
            capacity_semaphore,
            writer_receiver,
        );

        let queue_reader = AbortOnDropHandle::new(tokio::spawn(async move { reader.run().await }));
        let (in_use, replaced) = oneshot::channel::<()>();
        let node_id = config.node_id;
        tokio::spawn(async move {
            // The network reader can finish while the others are blocked. Dropping
            // the writer then releases the socket.
            tokio::select! {
                result = &mut network_reader => {
                    if let Err(error) = result && error.is_panic() {
                        error!(node_id, %error, "Link reader panicked");
                    }
                    return;
                }
                result = queue_reader => if let Err(error) = result {
                    error!(node_id, %error, "Queue reader failed, closing the link");
                    return;
                },
                _ = writer.run() => {},
                _ = replaced => {},
            }
            // Two nodes that dial each other can each replace the link that the
            // other one sends on. Free the queue, but keep both halves of the
            // socket open and receive until the peer closes it.
            let _interface = writer.into_interface();
            if let Err(error) = network_reader.await
                && error.is_panic()
            {
                error!(node_id, %error, "Replaced link reader panicked");
            }
        });

        Self {
            reader_sender,
            writer_sender,
            backpressure,
            drops: Drops::default(),
            _in_use: Arc::new(in_use),
        }
    }

    /// Expose the scheduler input to the session integration tests.
    #[doc(hidden)]
    #[allow(dead_code, reason = "Integration tests link the library directly")]
    pub fn new_for_test(
        reader_sender: mpsc::Sender<SchedulerReaderMessage>,
        backpressure: bool,
    ) -> Self {
        let (writer_sender, mut writer_receiver) = mpsc::unbounded_channel();
        tokio::spawn(async move { while writer_receiver.recv().await.is_some() {} });
        Self {
            reader_sender,
            writer_sender,
            backpressure,
            drops: Drops::default(),
            _in_use: Arc::new(oneshot::channel().0),
        }
    }

    /// Sends a packet to the scheduler.
    pub async fn send(&mut self, packet: Packet) {
        let flow_id = packet.flow_id;
        let msg = SchedulerReaderMessage::InboundPacket(packet);
        let dropped = if self.backpressure {
            self.reader_sender.send(msg).await.is_err()
        } else {
            self.reader_sender.try_send(msg).is_err()
        };
        if dropped {
            self.drops.add(1, Self::DROP_REASON, None, Some(flow_id));
        }
    }

    /// Sends a run without waiting for room.
    pub fn send_run(&mut self, run: Run) {
        let flow_id = run.flow_id;
        let dropped = run.try_send(
            &self.reader_sender,
            SchedulerReaderMessage::InboundRun,
            SchedulerReaderMessage::InboundPacket,
        );
        if dropped > 0 {
            self.drops
                .add(dropped, Self::DROP_REASON, None, Some(flow_id));
        }
    }

    /// Limits the rate of sending packets the outbound network connection, in bytes/second.
    pub fn limit_rate(&self, spec: TokenBucketSpec) {
        if let Err(e) = self
            .writer_sender
            .send(SchedulerWriterMessage::RateLimit(spec))
        {
            error!(
                "SchedulerHandle: Error sending a rate limit to the scheduler: {}.",
                e
            );
        }
    }

    /// Sends link-probe packets directly to the network interface.
    pub fn send_link_probe_packets(&self, packets: Vec<Packet>) {
        let _ = self
            .writer_sender
            .send(SchedulerWriterMessage::LinkProbePackets(packets));
    }

    /// Sets the weight of a flow.
    pub fn set_flow_weight(&self, flow_id: FlowId, weight: usize) {
        if let Err(e) = self
            .writer_sender
            .send(SchedulerWriterMessage::SetFlowWeight(flow_id, weight))
        {
            error!(
                "SchedulerHandle: Error sending a flow weight to the scheduler: {}.",
                e
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;
    use std::pin::pin;
    use std::task::{Context, Waker};
    use std::time::Duration;

    use nextmini_messages::{RouteForwardingMode, RoutingTableEntry};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    use super::*;
    use crate::node::FlowIdExt;
    use crate::node::controller::interface::ControllerInterfaceHandle;
    use crate::node::controller::reporter::ControllerReporterHandle;
    use crate::node::network::framing;
    use crate::node::network::interface::{LinkPeer, NetworkStream};
    use crate::node::network::scope::TransportScope;
    use crate::node::processor::ProcessorHandle;

    async fn connected_interface(
        processors: &ProcessorHandle,
    ) -> (NetworkInterfaceHandle, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (peer, stream) = tokio::join!(
            TcpStream::connect(listener.local_addr().unwrap()),
            listener.accept()
        );
        let config = LocalConfig::default();
        let (controller, _messages) = ControllerInterfaceHandle::test_handle();
        let interface = NetworkInterfaceHandle::new(
            config,
            NetworkStream::Tcp(stream.unwrap().0),
            processors.clone(),
            ControllerReporterHandle::new(controller, 60),
            LinkPeer::Accepted(2),
            TransportScope::Default,
        )
        .await;
        (interface, peer.unwrap())
    }

    async fn connected_scheduler(processors: &ProcessorHandle) -> (SchedulerHandle, TcpStream) {
        let (interface, peer) = connected_interface(processors).await;
        (
            SchedulerHandle::new(LocalConfig::default(), interface),
            peer,
        )
    }

    #[tokio::test]
    async fn writer_returns_when_the_control_channel_closes() {
        let processors = ProcessorHandle::new(LocalConfig::default());
        let (interface, _peer) = connected_interface(&processors).await;
        let (sender, receiver) = mpsc::unbounded_channel();
        let mut writer = SchedulerWriter::new(
            Arc::new(FifoQueue::new(1)),
            interface,
            Arc::new(Notify::new()),
            None,
            receiver,
        );
        drop(sender);
        timeout(Duration::from_secs(1), writer.run())
            .await
            .expect("closed control channel must stop the writer");
    }

    #[tokio::test]
    async fn peer_eof_closes_both_scheduler_channels_and_the_socket() {
        let processors = ProcessorHandle::new(LocalConfig::default());
        let (scheduler, mut peer) = connected_scheduler(&processors).await;
        peer.shutdown().await.unwrap();
        timeout(Duration::from_secs(2), async {
            scheduler.reader_sender.closed().await;
            scheduler.writer_sender.closed().await;
            assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
        })
        .await
        .expect("the peer closed while the processor still held its handle");
    }

    #[tokio::test]
    async fn a_replaced_link_drops_its_queue_but_receives_until_the_peer_closes() {
        let processors = ProcessorHandle::new(LocalConfig {
            num_packet_processors: 2,
            ..Default::default()
        });
        processors
            .update_routing_table(vec![RoutingTableEntry {
                route_id: 1,
                next_hops: vec![2],
                src_node_id: 1,
                dst_node_id: 2,
                forward_mode: RouteForwardingMode::Unicast,
            }])
            .await;
        let (first, mut old_peer) = connected_scheduler(&processors).await;
        let packets = first.reader_sender.clone();
        let control = first.writer_sender.clone();
        processors
            .add_node(2, TransportScope::Default, first)
            .unwrap();
        processors.sync_workers().await;
        let (second, mut new_peer) = connected_scheduler(&processors).await;
        processors
            .add_node(2, TransportScope::Default, second)
            .unwrap();
        processors.sync_workers().await;
        timeout(Duration::from_secs(2), async {
            packets.closed().await;
            control.closed().await;
        })
        .await
        .expect("the replaced link kept its queue");

        // A packet that arrives on the old link leaves on the new one.
        let mut packet = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            Ipv4Addr::new(10, 0, 0, 2),
            5000,
            b"old link",
        );
        packet.envelope.header = Some(crate::node::header::TEST_HEADER);
        framing::write_records(&mut old_peer, std::slice::from_ref(&packet), &mut None)
            .await
            .unwrap();
        let received = timeout(
            Duration::from_secs(2),
            framing::read_record(
                &mut new_peer,
                TransportScope::Default,
                &mut framing::RecordReader::default(),
            ),
        )
        .await
        .expect("the replaced link stopped receiving")
        .unwrap();
        assert_eq!(received.bytes(), packet.bytes());

        old_peer.shutdown().await.unwrap();
        let read = timeout(Duration::from_secs(2), old_peer.read(&mut [0]))
            .await
            .expect("the replaced socket outlived its peer")
            .unwrap();
        assert_eq!(read, 0);
    }

    #[tokio::test]
    async fn writer_takes_256_packets_per_turn_without_a_rate_limit() {
        assert_writer_round(256, None).await;
    }

    #[tokio::test]
    async fn writer_takes_32_packets_per_turn_with_a_rate_limit() {
        let limit = TokenBucketSpec {
            rate: 100_000,
            bucket_size: 100_000,
        };
        assert_writer_round(32, Some(limit)).await;
    }

    async fn assert_writer_round(packets: usize, limit: Option<TokenBucketSpec>) {
        let processors = ProcessorHandle::new(LocalConfig::default());
        let (interface, _peer) = connected_interface(&processors).await;
        let queue = Arc::new(FifoQueue::new(packets + 1));
        let mut packet = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            Ipv4Addr::new(10, 0, 0, 2),
            5000,
            b"waiting",
        );
        packet.envelope.header = Some(crate::node::header::TEST_HEADER);
        for _ in 0..=packets {
            assert!(queue.enqueue(packet.clone()).is_ok());
        }
        let (sender, receiver) = mpsc::unbounded_channel();
        if let Some(spec) = limit {
            sender
                .send(SchedulerWriterMessage::RateLimit(spec))
                .unwrap();
        }
        let mut writer = SchedulerWriter::new(
            queue.clone(),
            interface,
            Arc::new(Notify::new()),
            None,
            receiver,
        );

        // The writer takes one batch before yielding.
        let mut context = Context::from_waker(Waker::noop());
        assert!(pin!(writer.run()).poll(&mut context).is_pending());
        assert_eq!(queue.queue_len(packet.flow_id), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_shared_link_holds_a_thousand_packets_and_keeps_each_senders_order() {
        // Each sender sends ten groups of one single packet and a 24-packet run.
        const SLOTS: usize = 4 * 10 * (1 + 3);
        let (tx, mut rx) = mpsc::channel(SLOTS);
        let mut scheduler = SchedulerHandle::new_for_test(tx.clone(), false);
        let mut senders = tokio::task::JoinSet::new();
        for port in 0..4 {
            let mut link = scheduler.clone();
            senders.spawn(async move {
                let packet = |id| {
                    Packet::build_ipv4_tcp_packet(
                        [10, 0, 0, 1].into(),
                        port,
                        [10, 0, 0, 2].into(),
                        5000,
                        &[id],
                    )
                };
                for first in (0..250).step_by(25) {
                    link.send(packet(first)).await;
                    let packets = (first + 1..first + 25).map(packet).collect();
                    link.send_run(Run::split(packets).next().unwrap());
                }
            });
        }
        senders.join_all().await;
        assert_eq!(tx.capacity(), 0);
        assert_eq!(rx.len(), SLOTS);
        scheduler.send(Packet::from_vec(vec![0xff])).await;
        let mut ids = [const { Vec::new() }; 4];
        let mut record = |p: Packet| {
            ids[usize::from(p.flow_id.src_port())].push(p.tcp_payload().unwrap()[0]);
        };
        while let Ok(msg) = rx.try_recv() {
            match msg {
                SchedulerReaderMessage::InboundPacket(packet) => record(packet),
                SchedulerReaderMessage::InboundRun(Some(run)) => {
                    run.into_packets().for_each(&mut record)
                }
                SchedulerReaderMessage::InboundRun(None) => {}
            }
        }
        for received in ids {
            assert!(received.into_iter().eq(0..250));
        }
        assert_eq!(tx.capacity(), SLOTS);
    }

    #[tokio::test]
    async fn a_partially_admitted_run_uses_ordinary_packets_for_the_prefix() {
        let (tx, mut rx) = mpsc::channel(2);
        let mut link = SchedulerHandle::new_for_test(tx, false);
        let packets = (0..17).map(|id| Packet::from_vec(vec![id])).collect();
        link.send_run(Run::split(packets).next().unwrap());
        for id in 0..2 {
            let SchedulerReaderMessage::InboundPacket(packet) = rx.try_recv().unwrap() else {
                panic!("a partial send should not allocate one run per packet");
            };
            assert_eq!(packet.bytes(), &[id]);
        }
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn scheduler_test_handle_keeps_writer_channel_open() {
        let (reader_sender, _reader_receiver) = mpsc::channel(1);
        let handle = SchedulerHandle::new_for_test(reader_sender, true);

        tokio::task::yield_now().await;

        assert!(!handle.writer_sender.is_closed());
    }
}
