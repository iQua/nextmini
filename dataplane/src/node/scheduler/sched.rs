use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;
use tracing::error;

use nextmini_messages::TokenBucketSpec;

use crate::node::FlowId;
use crate::node::config::LocalConfig;
use crate::node::network::framing::Drops;
use crate::node::network::interface::NetworkInterfaceHandle;
use crate::node::packet::Packet;
use crate::node::run::Run;
use crate::node::scheduler::link::LinkScheduler;

/// The types of messages sent to the scheduler.
#[derive(Debug)]
pub enum SchedulerMessage {
    InboundPacket(Packet),
    /// Only the first reserved slot carries the run.
    InboundRun(Option<Run>),
}

impl SchedulerMessage {
    pub(super) fn packets(self) -> impl Iterator<Item = Packet> {
        let (packet, run) = match self {
            Self::InboundPacket(packet) => (Some(packet), None),
            Self::InboundRun(run) => (None, run),
        };
        packet
            .into_iter()
            .chain(run.into_iter().flat_map(Run::into_packets))
    }
}

/// The rate limit is to be sent by the processor, and in the unit of bytes per second.
pub enum SchedulerUpdate {
    RateLimit(TokenBucketSpec),
    SetFlowWeight(FlowId, usize),
    /// Link-probe packets sent directly to the network interface.
    LinkProbePackets(Vec<Packet>),
}

/// Closes when its link has ended or has been replaced.
pub(crate) type LinkSender = mpsc::Sender<SchedulerMessage>;

/// The handle for the scheduler actor, which is between the processors and the network interface.
#[derive(Clone, Debug)]
pub struct SchedulerHandle {
    pub(super) packets: mpsc::Sender<SchedulerMessage>,
    updates: mpsc::UnboundedSender<SchedulerUpdate>,
    backpressure: bool,
    drops: Drops,
    // Dropping the last handle must also interrupt a blocked socket write or a rate-limit wait.
    _in_use: Arc<oneshot::Sender<()>>,
}

impl SchedulerHandle {
    const DROP_REASON: &str = "scheduler channel full or closed";

    pub fn new(config: LocalConfig, link: NetworkInterfaceHandle) -> Self {
        Self::start(config, link).0
    }

    /// Aborting the task closes the link, even one that has been replaced and only receives.
    pub(crate) fn start(
        config: LocalConfig,
        mut link: NetworkInterfaceHandle,
    ) -> (Self, AbortHandle) {
        let (packets, input) = mpsc::channel(config.channel_capacity);
        let (updates, update_receiver) = mpsc::unbounded_channel();
        let backpressure = config.channel_backpressure;

        let mut network_reader = link.take_reader_task();
        let mut scheduler = LinkScheduler::new(&config, link, input, update_receiver);
        let (in_use, replaced) = oneshot::channel::<()>();
        let node_id = config.node_id;
        let task = tokio::spawn(async move {
            // The network reader can finish while a send is blocked. Dropping the
            // scheduler then releases the socket.
            tokio::select! {
                result = &mut network_reader => {
                    if let Err(error) = result && error.is_panic() {
                        error!(node_id, %error, "Link reader panicked");
                    }
                    return;
                }
                _ = scheduler.run() => {},
                _ = replaced => {},
            }
            // Two nodes that dial each other can each replace the link that the
            // other one sends on. Free the queue, but keep both halves of the
            // socket open and receive until the peer closes it.
            let _interface = scheduler.into_link();
            if let Err(error) = network_reader.await
                && error.is_panic()
            {
                error!(node_id, %error, "Replaced link reader panicked");
            }
        });

        let handle = Self {
            packets,
            updates,
            backpressure,
            drops: Drops::default(),
            _in_use: Arc::new(in_use),
        };
        (handle, task.abort_handle())
    }

    pub(crate) fn sender(&self) -> LinkSender {
        self.packets.clone()
    }

    #[cfg(test)]
    pub(crate) fn new_for_test(
        packets: mpsc::Sender<SchedulerMessage>,
        backpressure: bool,
    ) -> Self {
        let (updates, mut update_receiver) = mpsc::unbounded_channel();
        tokio::spawn(async move { while update_receiver.recv().await.is_some() {} });
        Self {
            backpressure,
            ..Self::from_channels(packets, updates)
        }
    }

    /// The worker behind these channels ends by itself, once its link is gone.
    pub(crate) fn from_channels(
        packets: mpsc::Sender<SchedulerMessage>,
        updates: mpsc::UnboundedSender<SchedulerUpdate>,
    ) -> Self {
        Self {
            packets,
            updates,
            backpressure: false,
            drops: Drops::default(),
            _in_use: Arc::new(oneshot::channel().0),
        }
    }

    /// Sends a packet to the scheduler.
    pub async fn send(&mut self, packet: Packet) {
        let flow_id = packet.flow_id;
        let msg = SchedulerMessage::InboundPacket(packet);
        let dropped = if self.backpressure {
            self.packets.send(msg).await.is_err()
        } else {
            self.packets.try_send(msg).is_err()
        };
        if dropped {
            self.drops.add(1, Self::DROP_REASON, None, Some(flow_id));
        }
    }

    /// Sends a run without waiting for room.
    pub fn send_run(&mut self, run: Run) {
        let flow_id = run.flow_id;
        let dropped = run.try_send(
            &self.packets,
            SchedulerMessage::InboundRun,
            SchedulerMessage::InboundPacket,
        );
        if dropped > 0 {
            self.drops
                .add(dropped, Self::DROP_REASON, None, Some(flow_id));
        }
    }

    /// Limits the rate of sending packets the outbound network connection, in bytes/second.
    pub fn limit_rate(&self, spec: TokenBucketSpec) {
        if let Err(e) = self.updates.send(SchedulerUpdate::RateLimit(spec)) {
            error!(
                "SchedulerHandle: Error sending a rate limit to the scheduler: {}.",
                e
            );
        }
    }

    /// Sends link-probe packets directly to the network interface.
    pub fn send_link_probe_packets(&self, packets: Vec<Packet>) {
        let _ = self
            .updates
            .send(SchedulerUpdate::LinkProbePackets(packets));
    }

    /// Sets the weight of a flow.
    pub fn set_flow_weight(&self, flow_id: FlowId, weight: usize) {
        if let Err(e) = self
            .updates
            .send(SchedulerUpdate::SetFlowWeight(flow_id, weight))
        {
            error!(
                "SchedulerHandle: Error sending a flow weight to the scheduler: {}.",
                e
            );
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::cell::Cell;
    use std::net::Ipv4Addr;
    use std::time::Duration;

    use nextmini_messages::{RouteForwardingMode, RoutingTableEntry, TokenBucketSpec};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::{Instant, timeout};

    use super::*;
    use crate::node::FlowIdExt;
    use crate::node::controller::reporter::ControllerReporterHandle;
    use crate::node::network::framing;
    use crate::node::network::interface::{LinkPeer, NetworkStream};
    use crate::node::processor::ProcessorHandle;

    pub(in crate::node::scheduler) async fn connected_interface(
        processors: &ProcessorHandle,
    ) -> (NetworkInterfaceHandle, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (peer, stream) = tokio::join!(
            TcpStream::connect(listener.local_addr().unwrap()),
            listener.accept()
        );
        let interface = NetworkInterfaceHandle::new(
            LocalConfig::default(),
            NetworkStream::Tcp(stream.unwrap().0),
            processors.clone(),
            ControllerReporterHandle::without_timer(),
            LinkPeer::Accepted(2),
        )
        .await;
        (interface, peer.unwrap())
    }

    #[tokio::test]
    async fn a_full_link_keeps_its_limit_and_takes_a_changed_rate_before_it_is_empty() {
        const PLACES: usize = 64;
        const PACKETS: usize = 224;
        let config = LocalConfig {
            channel_backpressure: true,
            channel_capacity: 1,
            queue_capacity: Some(PLACES),
            num_packet_processors: 1,
            ..LocalConfig::default()
        };
        let processors = ProcessorHandle::new(config.clone());
        let (interface, mut peer) = connected_interface(&processors).await;
        let mut scheduler = SchedulerHandle::new(config, interface);
        processors.add_node(2, scheduler.clone()).unwrap();
        // A round of 32 packets takes half a second.
        let rate = |rate| TokenBucketSpec {
            rate,
            bucket_size: 1000,
        };
        processors.limit_rate(2, rate(64_000)).await;
        processors.sync_workers().await;
        // From here on the clock moves only when nothing else can run, and then to the end of the
        // wait for the rate. So the sender fills the link before the next packet is due, and what
        // is measured below doesn't depend on how busy the machine is.
        tokio::time::pause();

        let (sent, received) = (Cell::new(0), Cell::new(0));
        let most_waiting = Cell::new(0);
        let send = async {
            for _ in 0..PACKETS {
                let mut packet = Packet::from_vec(vec![7; 1000]);
                packet.envelope =
                    crate::node::packet::Envelope::Link(crate::node::header::TEST_HEADER);
                scheduler.send(packet).await;
                sent.set(sent.get() + 1);
                most_waiting.set(most_waiting.get().max(sent.get() - received.get()));
            }
        };
        let receive = async {
            let mut records = framing::RecordReader::default();
            let mut changed = Instant::now();
            while received.get() < PACKETS {
                framing::read_record(&mut peer, &mut records).await.unwrap();
                received.set(received.get() + 1);
                if received.get() == 5 {
                    // One packet waits in the channel. The others count while they are being sent.
                    let most = most_waiting.get();
                    assert!((PLACES..PLACES + 16).contains(&most), "{most} were waiting");
                    processors.limit_rate(2, rate(100_000_000)).await;
                    changed = Instant::now();
                }
            }
            changed.elapsed()
        };
        let ((), rest) = tokio::join!(send, receive);
        // With the old rate the rest takes more than three seconds.
        assert!(rest < Duration::from_millis(1500), "{rest:?}");
    }

    async fn connected_scheduler(processors: &ProcessorHandle) -> (SchedulerHandle, TcpStream) {
        let (interface, peer) = connected_interface(processors).await;
        (
            SchedulerHandle::new(LocalConfig::default(), interface),
            peer,
        )
    }

    #[tokio::test]
    async fn peer_eof_closes_both_scheduler_channels_and_the_socket() {
        let processors = ProcessorHandle::new(LocalConfig::default());
        let (scheduler, mut peer) = connected_scheduler(&processors).await;
        peer.shutdown().await.unwrap();
        timeout(Duration::from_secs(2), async {
            scheduler.packets.closed().await;
            scheduler.updates.closed().await;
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
        let packets = first.packets.clone();
        let control = first.updates.clone();
        processors.add_node(2, first).unwrap();
        processors.sync_workers().await;
        let (second, mut new_peer) = connected_scheduler(&processors).await;
        processors.add_node(2, second).unwrap();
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
        packet.envelope = crate::node::packet::Envelope::Link(crate::node::header::TEST_HEADER);
        framing::write_records(&mut old_peer, std::slice::from_ref(&packet), &mut None)
            .await
            .unwrap();
        let received = timeout(
            Duration::from_secs(2),
            framing::read_record(&mut new_peer, &mut framing::RecordReader::default()),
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
    async fn a_replaced_link_frees_the_packets_of_a_blocked_send_and_of_a_full_queue() {
        // Bytes::from_owner drops this with the last reference to its packet.
        struct Payload(Vec<u8>, #[allow(dead_code)] mpsc::Sender<()>);
        impl AsRef<[u8]> for Payload {
            fn as_ref(&self) -> &[u8] {
                &self.0
            }
        }
        let slow = TokenBucketSpec {
            rate: 60_000,
            bucket_size: 60_000,
        };
        for rate in [None, Some(slow)] {
            let processors = ProcessorHandle::new(LocalConfig::default());
            let (mut scheduler, mut peer) = connected_scheduler(&processors).await;
            if let Some(spec) = rate {
                scheduler.limit_rate(spec);
            }
            let (alive, mut freed) = mpsc::channel::<()>(1);
            // The first round is larger than the socket buffers. The rest fills the queue.
            for _ in 0..3 {
                for _ in 0..700 {
                    let payload = Payload(vec![7; 60_000], alive.clone());
                    let bytes = bytes::Bytes::from_owner(payload);
                    let packet = Packet::from_link(crate::node::header::TEST_HEADER, bytes);
                    scheduler.send(packet).await;
                }
                timeout(Duration::from_secs(2), async {
                    while scheduler.packets.capacity() < scheduler.packets.max_capacity() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("packets piled up in the channel");
            }
            drop(alive);
            assert!(freed.try_recv() == Err(mpsc::error::TryRecvError::Empty));

            drop(scheduler);
            timeout(Duration::from_secs(2), freed.recv())
                .await
                .expect("the replaced link kept its packets");
            // Both halves of the socket stay open until the peer closes it.
            let mut rest = Vec::new();
            let open = timeout(Duration::from_millis(200), peer.read_to_end(&mut rest)).await;
            assert!(open.is_err(), "the replaced link closed its socket");
            peer.shutdown().await.unwrap();
            let closed = timeout(Duration::from_secs(2), peer.read_to_end(&mut rest)).await;
            assert!(
                closed
                    .expect("the replaced socket outlived its peer")
                    .is_ok()
            );
        }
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
                SchedulerMessage::InboundPacket(packet) => record(packet),
                SchedulerMessage::InboundRun(Some(run)) => run.into_packets().for_each(&mut record),
                SchedulerMessage::InboundRun(None) => {}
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
            let SchedulerMessage::InboundPacket(packet) = rx.try_recv().unwrap() else {
                panic!("a partial send should not allocate one run per packet");
            };
            assert_eq!(packet.bytes(), &[id]);
        }
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn scheduler_test_handle_keeps_writer_channel_open() {
        let (packets, _input) = mpsc::channel(1);
        let handle = SchedulerHandle::new_for_test(packets, true);

        tokio::task::yield_now().await;

        assert!(!handle.updates.is_closed());
    }
}
