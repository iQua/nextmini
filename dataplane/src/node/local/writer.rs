use std::cmp::Ordering;
use std::collections::{BTreeSet, BinaryHeap, HashMap};
use std::io;
use std::sync::Arc;

use tokio::sync::{broadcast, mpsc};
use tokio::time::{Duration, Instant};
use tracing::{error, info};
use tun_rs::AsyncDevice;

use crate::node::config::{Feature, LocalConfig};
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::local::interface::{LocalInterfaceMessage, ShutdownMessage};
use crate::node::packet::Packet;
use crate::node::run::Run;
use crate::node::{FlowId, NodeId};

#[cfg(target_os = "linux")]
use super::writer_tso::GroBatch;
#[cfg(target_os = "linux")]
use tun_rs::IDEAL_BATCH_SIZE as BATCH_SIZE;
#[cfg(not(target_os = "linux"))]
const BATCH_SIZE: usize = 128;

pub enum LocalWriter {
    Sequential(SequentialLocalWriter),
    Concurrent(Box<ConcurrentLocalWriter>),
}

impl LocalWriter {
    pub fn new(
        config: &LocalConfig,
        device: Arc<AsyncDevice>,
        shutdown_receiver: broadcast::Receiver<ShutdownMessage>,
        packet_receiver: mpsc::Receiver<LocalInterfaceMessage>,
        reporter: FlowStatsReporterHandle,
    ) -> Self {
        let writer = BatchLocalWriter::new(config.node_id, device, reporter);
        let (enforce, gap_timeout, backlog) = config.reorder_tolerances();
        #[cfg(test)]
        let writer = tests::Sink::Tun(writer);
        if config.feature == Feature::Concurrent && enforce {
            Self::Concurrent(Box::new(ConcurrentLocalWriter {
                writer,
                shutdown_receiver,
                packet_receiver,
                gap_timeout,
                backlog_tolerance: backlog,
            }))
        } else {
            Self::Sequential(SequentialLocalWriter {
                writer,
                shutdown_receiver,
                packet_receiver,
            })
        }
    }

    pub async fn run(&mut self) {
        match self {
            LocalWriter::Sequential(writer) => writer.run().await,
            LocalWriter::Concurrent(writer) => writer.run().await,
        }
    }
}

struct BatchLocalWriter {
    node_id: NodeId,
    device: Arc<AsyncDevice>,
    reporter: Box<FlowStatsReporterHandle>,
    #[cfg(target_os = "linux")]
    gro: GroBatch,
}

impl BatchLocalWriter {
    fn new(node_id: NodeId, device: Arc<AsyncDevice>, reporter: FlowStatsReporterHandle) -> Self {
        Self {
            node_id,
            device,
            reporter: Box::new(reporter),
            #[cfg(target_os = "linux")]
            gro: GroBatch::new(),
        }
    }

    #[cfg(target_os = "linux")]
    async fn write(&mut self, mut packets: &[Packet]) {
        while !packets.is_empty() {
            // A refused run changes the length of the next one.
            let (run, rest) = packets.split_at(self.gro.run_len(packets));
            if let Err(error) = self.gro.send(&self.device, run).await {
                error!(node_id = self.node_id, flow_id = %run[0].flow_id, packets = run.len(),
                    %error, "TUN batch write failed. Some packets may have been dropped");
            } else {
                self.reporter.report_peer_resets(run);
            }
            packets = rest;
        }
    }

    #[cfg(not(target_os = "linux"))]
    async fn write(&mut self, packets: &[Packet]) {
        for packet in packets {
            let bytes = packet.bytes();
            let result = self
                .device
                .send(bytes)
                .await
                .and_then(|n| check_write(n, bytes.len()));
            if let Err(error) = result {
                error!(node_id = self.node_id, flow_id = %packet.flow_id, %error, "TUN packet write failed. Packet dropped");
            } else {
                self.reporter
                    .report_peer_resets(std::slice::from_ref(packet));
            }
        }
    }
}

pub(super) fn check_write(written: usize, expected: usize) -> io::Result<()> {
    if written != expected {
        return Err(io::Error::new(
            io::ErrorKind::WriteZero,
            format!("TUN wrote {written} of {expected} bytes"),
        ));
    }
    Ok(())
}

pub(super) fn packets(message: LocalInterfaceMessage) -> impl Iterator<Item = Packet> {
    let (one, run) = match message {
        LocalInterfaceMessage::WritePacket(packet) => (Some(packet), None),
        LocalInterfaceMessage::WriteRun(run) => (None, run),
    };
    one.into_iter()
        .chain(run.into_iter().flat_map(Run::into_packets))
}

// A run in the last slot can extend past the batch boundary.
pub(super) fn next_batch(
    ready: &mut impl Iterator<Item = Packet>,
    batch: &mut Vec<Packet>,
) -> bool {
    batch.clear();
    batch.extend(ready.take(BATCH_SIZE));
    !batch.is_empty()
}

pub struct SequentialLocalWriter {
    #[cfg(not(test))]
    writer: BatchLocalWriter,
    #[cfg(test)]
    writer: tests::Sink,
    shutdown_receiver: broadcast::Receiver<ShutdownMessage>,
    packet_receiver: mpsc::Receiver<LocalInterfaceMessage>,
}

impl SequentialLocalWriter {
    pub async fn run(&mut self) {
        let mut messages = Vec::with_capacity(BATCH_SIZE);
        let mut batch = Vec::with_capacity(BATCH_SIZE);
        loop {
            tokio::select! {
                _ = self.shutdown_receiver.recv() => {
                    info!("LocalWriter received shutdown signal, stopping...");
                    break;
                }
                count = self.packet_receiver.recv_many(&mut messages, BATCH_SIZE) => {
                    if count == 0 {
                        break;
                    }
                    let mut ready = messages.drain(..).flat_map(packets);
                    while next_batch(&mut ready, &mut batch) {
                        self.writer.write(&batch).await;
                    }
                }
            }
        }
    }
}

struct SequencedPacket {
    seq: u32,
    packet: Packet,
}

impl SequencedPacket {
    fn seq_less(a: u32, b: u32) -> bool {
        let diff = a.wrapping_sub(b) as i32;
        diff < 0
    }
}

impl PartialEq for SequencedPacket {
    fn eq(&self, other: &Self) -> bool {
        self.seq == other.seq
    }
}

impl Eq for SequencedPacket {}

impl PartialOrd for SequencedPacket {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SequencedPacket {
    fn cmp(&self, other: &Self) -> Ordering {
        if self.seq == other.seq {
            Ordering::Equal
        } else if Self::seq_less(self.seq, other.seq) {
            Ordering::Greater
        } else {
            Ordering::Less
        }
    }
}

#[derive(Default)]
struct ReorderQueue {
    expected: Option<u32>,
    packets: BinaryHeap<SequencedPacket>,
    deadline: Option<Instant>,
}

impl ReorderQueue {
    fn control(&mut self, packet: &Packet) {
        let next = packet.seq_num().wrapping_add(1);
        // A new SYN seeds the flow. A late FIN must not move it backwards.
        if packet.is_tcp_syn()
            || self
                .expected
                .is_none_or(|seq| SequencedPacket::seq_less(seq, next))
        {
            self.expected = Some(next);
        }
    }

    fn clear_gap(&mut self, id: FlowId, gaps: &mut BTreeSet<(Instant, FlowId)>) {
        if let Some(at) = self.deadline.take() {
            gaps.remove(&(at, id));
        }
    }

    fn pop_ready(
        &mut self,
        id: FlowId,
        gaps: &mut BTreeSet<(Instant, FlowId)>,
        deadline: Option<Instant>,
        backlog: usize,
    ) -> Option<Packet> {
        let seq = self.packets.peek()?.seq;
        let expected = *self.expected.get_or_insert(seq);
        if SequencedPacket::seq_less(seq, expected) {
            // The local TCP stack still needs retransmissions to generate ACKs.
            return self.packets.pop().map(|p| p.packet);
        }
        if seq != expected && (backlog == 0 || self.packets.len() < backlog) {
            if self.deadline.is_none() {
                let at = deadline?;
                self.deadline = Some(at);
                gaps.insert((at, id));
            }
            return None;
        }
        self.clear_gap(id, gaps);
        let packet = self.packets.pop()?.packet;
        let len = packet.tcp_payload_len() as u32 + u32::from(packet.is_tcp_fin_or_rst());
        self.expected = Some(seq.wrapping_add(len));
        Some(packet)
    }
}

async fn next_gap(gaps: &BTreeSet<(Instant, FlowId)>) {
    let Some(&(deadline, _)) = gaps.first() else {
        return std::future::pending().await;
    };
    tokio::time::sleep_until(deadline).await;
}

pub struct ConcurrentLocalWriter {
    #[cfg(not(test))]
    writer: BatchLocalWriter,
    #[cfg(test)]
    writer: tests::Sink,
    shutdown_receiver: broadcast::Receiver<ShutdownMessage>,
    packet_receiver: mpsc::Receiver<LocalInterfaceMessage>,
    gap_timeout: Option<Duration>,
    backlog_tolerance: usize,
}

impl ConcurrentLocalWriter {
    pub async fn run(&mut self) {
        let mut flows = HashMap::<FlowId, ReorderQueue>::new();
        let mut gaps = BTreeSet::<(Instant, FlowId)>::new();
        let mut messages = Vec::with_capacity(BATCH_SIZE);
        let mut batch = Vec::with_capacity(BATCH_SIZE);

        loop {
            tokio::select! {
                biased;
                _ = self.shutdown_receiver.recv() => break,
                _ = next_gap(&gaps) => {},
                count = self.packet_receiver.recv_many(&mut messages, BATCH_SIZE) => {
                    if count == 0 {
                        break;
                    }
                }
            }

            // A TUN write can outlast a gap. Include packets already waiting in
            // the channel before releasing any flow, even across several writes.
            let read_at = Instant::now();
            let deadline = self.gap_timeout.map(|delay| read_at + delay);
            if gaps.first().is_some_and(|&(at, _)| at <= read_at) {
                let queued = self.packet_receiver.len();
                self.packet_receiver.recv_many(&mut messages, queued).await;
            }

            let mut drain = None;
            let mut incoming = messages.drain(..).flat_map(packets);
            let mut ready = std::iter::from_fn(|| {
                loop {
                    // Finish the current flow before reading another packet, even
                    // when a gap closes over more than one TUN batch.
                    if let Some(id) = drain.take()
                        && let Some(flow) = flows.get_mut(&id)
                        && let Some(packet) =
                            flow.pop_ready(id, &mut gaps, deadline, self.backlog_tolerance)
                    {
                        if !flow.packets.is_empty() {
                            drain = Some(id);
                        }
                        return Some(packet);
                    }

                    let Some(packet) = incoming.next() else {
                        let &(_, id) = gaps.first().filter(|(at, _)| *at <= read_at)?;
                        // Resume at the first segment beyond the expired gap.
                        flows.get_mut(&id)?.expected = None;
                        drain = Some(id);
                        continue;
                    };
                    let id = packet.flow_id;
                    if !packet.is_tcp_data() {
                        if packet.is_tcp_syn() || packet.is_tcp_fin_or_rst() {
                            let flow = flows.entry(id).or_default();
                            flow.clear_gap(id, &mut gaps);
                            flow.control(&packet);
                            drain = Some(id);
                        }
                        return Some(packet);
                    }
                    flows.entry(id).or_default().packets.push(SequencedPacket {
                        seq: packet.seq_num(),
                        packet,
                    });
                    drain = Some(id);
                }
            });
            while next_batch(&mut ready, &mut batch) {
                self.writer.write(&batch).await;
                if batch.len() == BATCH_SIZE
                    && !matches!(
                        self.shutdown_receiver.try_recv(),
                        Err(broadcast::error::TryRecvError::Empty)
                    )
                {
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    pub(super) enum Sink {
        Tun(BatchLocalWriter),
        Recorded(Vec<Vec<u8>>),
        Sequences(mpsc::UnboundedSender<u32>, Option<oneshot::Receiver<()>>),
    }

    impl Sink {
        pub(super) async fn write(&mut self, batch: &[Packet]) {
            match self {
                Self::Tun(writer) => writer.write(batch).await,
                Self::Sequences(out, pause) => {
                    assert!(batch.len() <= BATCH_SIZE);
                    for packet in batch {
                        out.send(packet.seq_num()).unwrap();
                    }
                    if let Some(resume) = pause.take() {
                        resume.await.unwrap();
                    }
                }
                Self::Recorded(batches) => {
                    batches.push(batch.iter().map(|p| p.bytes()[0]).collect())
                }
            }
        }
    }

    fn segment(seq: u32, flags: u8, payload: &[u8]) -> LocalInterfaceMessage {
        let packet = Packet::build_ipv4_tcp_packet(
            [10, 0, 0, 1].into(),
            1000,
            [10, 0, 0, 2].into(),
            80,
            payload,
        );
        let mut bytes = packet.bytes().to_vec();
        bytes[24..28].copy_from_slice(&seq.to_be_bytes());
        bytes[33] = flags;
        LocalInterfaceMessage::WritePacket(Packet::from_vec(bytes))
    }

    struct OrderedWriter {
        input: mpsc::Sender<LocalInterfaceMessage>,
        output: mpsc::UnboundedReceiver<u32>,
        shutdown: broadcast::Sender<ShutdownMessage>,
        task: tokio::task::JoinHandle<()>,
    }

    impl OrderedWriter {
        fn start(timeout: Option<Duration>, backlog: usize) -> Self {
            Self::with_write_pause(timeout, backlog, None)
        }

        fn with_write_pause(
            timeout: Option<Duration>,
            backlog: usize,
            pause: Option<oneshot::Receiver<()>>,
        ) -> Self {
            let (input, packet_receiver) = mpsc::channel(BATCH_SIZE * 3);
            let (shutdown, shutdown_receiver) = broadcast::channel(1);
            let (tx, output) = mpsc::unbounded_channel();
            let mut writer = ConcurrentLocalWriter {
                writer: Sink::Sequences(tx, pause),
                shutdown_receiver,
                packet_receiver,
                gap_timeout: timeout,
                backlog_tolerance: backlog,
            };
            let task = tokio::spawn(async move { writer.run().await });
            Self {
                input,
                output,
                shutdown,
                task,
            }
        }

        async fn expect(&mut self, seq: u32) {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(1), self.output.recv()).await,
                Ok(Some(seq))
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fills_a_gap_from_packets_received_during_a_slow_write() {
        // Also put the missing packet beyond the first channel batch.
        for extra in [0, BATCH_SIZE as u32] {
            let (resume, pause) = oneshot::channel();
            let mut w =
                OrderedWriter::with_write_pause(Some(Duration::from_micros(500)), 0, Some(pause));
            w.input.try_send(segment(1, 0, b"a")).unwrap();
            w.input.try_send(segment(3, 0, b"c")).unwrap();
            w.expect(1).await;
            tokio::time::advance(Duration::from_micros(100)).await;
            for seq in 4..4 + extra {
                w.input.try_send(segment(seq, 0, b"x")).unwrap();
            }
            w.input.try_send(segment(2, 0, b"b")).unwrap();
            tokio::time::advance(Duration::from_micros(900)).await;
            resume.send(()).unwrap();
            for seq in 2..4 + extra {
                w.expect(seq).await;
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn restarts_and_late_fins_reset_the_gap_without_losing_sequence_order() {
        let gap = Duration::from_millis(10);
        for (seq, flags, probe, wait) in [
            (5, Packet::TCP_SYN, Some(8), gap), // Restart on the same ports, expecting 6.
            (5, Packet::TCP_FIN, Some(11), Duration::ZERO), // A late FIN still expects 11.
            (5, Packet::TCP_FIN, None, gap),    // Start a fresh deadline for 15.
            (14, Packet::TCP_FIN, None, Duration::ZERO), // The FIN closes the gap.
        ] {
            let mut w = OrderedWriter::start(Some(gap), 0);
            w.input.try_send(segment(10, Packet::TCP_SYN, b"")).unwrap();
            w.input.try_send(segment(15, 0, b"x")).unwrap();
            w.expect(10).await;
            tokio::time::advance(gap / 2).await;
            let start = Instant::now();
            w.input.try_send(segment(seq, flags, b"")).unwrap();
            w.expect(seq).await;
            if let Some(n) = probe {
                w.input.try_send(segment(n, 0, b"y")).unwrap();
            }
            w.expect(probe.unwrap_or(15)).await;
            assert_eq!(start.elapsed(), wait, "seq {seq}, flags {flags}, {probe:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn delivers_ready_data_before_a_fin_in_the_same_batch() {
        let mut w = OrderedWriter::start(None, 0);
        w.input.try_send(segment(0, Packet::TCP_SYN, b"")).unwrap();
        w.input.try_send(segment(3, 0, b"cd")).unwrap();
        w.input.try_send(segment(1, 0, b"ab")).unwrap();
        w.input.try_send(segment(5, Packet::TCP_FIN, b"")).unwrap();
        for seq in [0, 1, 3, 5] {
            w.expect(seq).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fills_a_gap_across_wraparound_and_forwards_retransmissions() {
        let mut w = OrderedWriter::start(None, 0);
        w.input
            .try_send(segment(u32::MAX - 1, Packet::TCP_SYN, b""))
            .unwrap();
        w.input.try_send(segment(1, 0, b"c")).unwrap();
        w.expect(u32::MAX - 1).await;
        assert!(w.output.is_empty());
        w.input.try_send(segment(u32::MAX, 0, b"ab")).unwrap();
        w.expect(u32::MAX).await;
        w.expect(1).await;
        w.input.try_send(segment(1, 0, b"c")).unwrap();
        w.input.try_send(segment(2, 0, b"d")).unwrap();
        w.expect(1).await;
        w.expect(2).await;
    }

    #[tokio::test(start_paused = true)]
    async fn expires_a_gap_without_another_packet_and_rearms_for_the_next_gap() {
        let gap = Duration::from_millis(10);
        let mut w = OrderedWriter::start(Some(gap), 0);
        w.input.try_send(segment(0, Packet::TCP_SYN, b"")).unwrap();
        w.input.try_send(segment(4, 0, b"x")).unwrap();
        w.input.try_send(segment(8, 0, b"y")).unwrap();
        w.expect(0).await;
        for seq in [4, 8] {
            let start = Instant::now();
            w.expect(seq).await;
            assert_eq!(start.elapsed(), gap);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_filled_gap_cancels_only_its_own_deadline() {
        let gap = Duration::from_millis(10);
        let mut w = OrderedWriter::start(Some(gap), 0);
        for (id, seq, flags, bytes) in [
            (1, 0, Packet::TCP_SYN, b"".as_slice()),
            (2, 10, Packet::TCP_SYN, b""),
            (1, 2, 0, b"b"),
            (2, 12, 0, b"y"),
            (1, 1, 0, b"a"),
        ] {
            let LocalInterfaceMessage::WritePacket(mut p) = segment(seq, flags, bytes) else {
                unreachable!()
            };
            p.flow_id = id;
            w.input
                .try_send(LocalInterfaceMessage::WritePacket(p))
                .unwrap();
        }
        let start = Instant::now();
        for seq in [0, 10, 1, 2] {
            w.expect(seq).await;
        }
        assert_eq!(start.elapsed(), Duration::ZERO);
        w.expect(12).await;
        assert_eq!(start.elapsed(), gap);
    }

    #[tokio::test(start_paused = true)]
    async fn flushes_a_backlog_across_batches_without_another_arrival() {
        let mut w = OrderedWriter::start(None, BATCH_SIZE + 1);
        w.input.try_send(segment(0, Packet::TCP_SYN, b"")).unwrap();
        for seq in 2..BATCH_SIZE as u32 + 2 {
            w.input.try_send(segment(seq, 0, b"x")).unwrap();
        }
        w.expect(0).await;
        assert!(
            tokio::time::timeout(Duration::from_secs(1), w.output.recv())
                .await
                .is_err()
        );
        w.input
            .try_send(segment(BATCH_SIZE as u32 + 2, 0, b"x"))
            .unwrap();
        for seq in 2..=BATCH_SIZE as u32 + 2 {
            w.expect(seq).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_discards_packets_still_waiting_for_a_gap() {
        let mut w = OrderedWriter::start(Some(Duration::from_secs(60)), 0);
        w.input.try_send(segment(0, Packet::TCP_SYN, b"")).unwrap();
        w.input.try_send(segment(2, 0, b"waiting")).unwrap();
        w.expect(0).await;
        assert!(w.shutdown.send(ShutdownMessage::Shutdown).is_ok());
        tokio::time::timeout(Duration::from_secs(1), w.task)
            .await
            .unwrap()
            .unwrap();
        assert!(w.input.is_closed());
        assert_eq!(w.output.recv().await, None);
    }

    #[tokio::test]
    async fn bounds_ready_drain_and_keeps_fifo_order_when_a_run_spans_batches() {
        let (tx, rx) = mpsc::channel(BATCH_SIZE * 2);
        let packet = |id: usize| Packet::from_vec(vec![id as u8]);
        for id in 0..BATCH_SIZE - 1 {
            tx.try_send(LocalInterfaceMessage::WritePacket(packet(id)))
                .unwrap();
        }
        let run = Run::split((BATCH_SIZE - 1..BATCH_SIZE + 3).map(packet).collect())
            .next()
            .unwrap();
        assert_eq!(
            run.try_send(
                &tx,
                LocalInterfaceMessage::WriteRun,
                LocalInterfaceMessage::WritePacket
            ),
            0
        );
        tx.try_send(LocalInterfaceMessage::WritePacket(packet(BATCH_SIZE + 3)))
            .unwrap();
        drop(tx);

        let (_shutdown, shutdown_receiver) = broadcast::channel(1);
        let mut writer = SequentialLocalWriter {
            writer: Sink::Recorded(Vec::new()),
            shutdown_receiver,
            packet_receiver: rx,
        };
        writer.run().await;
        let Sink::Recorded(batches) = writer.writer else {
            unreachable!()
        };
        assert_eq!(
            batches.iter().map(Vec::len).collect::<Vec<_>>(),
            [BATCH_SIZE, 3, 1]
        );
        assert!(batches.into_iter().flatten().eq(0..BATCH_SIZE as u8 + 4));
    }

    #[test]
    fn accepts_only_complete_tun_writes() {
        assert!(check_write(1400, 1400).is_ok());
        for written in [0, 1, 1399] {
            assert_eq!(
                check_write(written, 1400).unwrap_err().kind(),
                io::ErrorKind::WriteZero
            );
        }
    }

    #[test]
    fn seq_less_orders_increasing_values() {
        assert!(
            SequencedPacket::seq_less(100, 200),
            "lower sequence numbers should compare as less"
        );
        assert!(
            !SequencedPacket::seq_less(200, 100),
            "higher sequence numbers should not be considered less"
        );
    }

    #[test]
    fn seq_less_handles_wraparound_correctly() {
        let near_max = u32::MAX - 5;
        assert!(
            SequencedPacket::seq_less(near_max, 10),
            "numbers near wraparound should precede small sequence numbers"
        );
        assert!(
            !SequencedPacket::seq_less(10, near_max),
            "new sequence numbers after wrap should not precede the tail end"
        );
    }

    #[test]
    fn binary_heap_respects_sequence_order_with_wraparound() {
        let mut heap = BinaryHeap::new();
        let sequences = [u32::MAX - 1, 0, 1, 500, u32::MAX];

        for &seq in &sequences {
            let mut packet = Packet::from_vec(Vec::new());
            packet.flow_id = seq as u128;
            packet.packet_size = 0;
            heap.push(SequencedPacket { seq, packet });
        }

        let mut result = Vec::new();
        while let Some(entry) = heap.pop() {
            result.push(entry.seq);
        }

        assert_eq!(
            result,
            vec![u32::MAX - 1, u32::MAX, 0, 1, 500],
            "heap should yield packets in ascending sequence order accounting for wraparound"
        );
    }
}
