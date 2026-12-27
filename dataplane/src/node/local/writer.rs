use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::io;
use std::sync::Arc;

use tokio::sync::{Mutex, Notify, broadcast, mpsc};
use tokio::time::{Duration, Instant};
use tracing::{error, info};
use tun_rs::AsyncDevice;

use crate::node::config::{Feature, LocalConfig};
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
    Concurrent(Box<ConcurrentLocalWriterProducer>),
}

impl LocalWriter {
    pub fn new(
        config: LocalConfig,
        device: Arc<AsyncDevice>,
        shutdown_receiver: broadcast::Receiver<ShutdownMessage>,
        packet_receiver: mpsc::Receiver<LocalInterfaceMessage>,
    ) -> Self {
        let writer = BatchLocalWriter::new(config.node_id, device);
        let (enforce, gap_timeout, backlog) = config.reorder_tolerances();
        if config.feature == Feature::Concurrent && enforce {
            Self::Concurrent(Box::new(ConcurrentLocalWriterProducer::new(
                writer,
                shutdown_receiver,
                packet_receiver,
                gap_timeout,
                backlog,
            )))
        } else {
            #[cfg(test)]
            let writer = tests::Sink::Tun(writer);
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
            LocalWriter::Concurrent(writer_producer) => writer_producer.run().await,
        }
    }
}

struct BatchLocalWriter {
    node_id: NodeId,
    device: Arc<AsyncDevice>,
    #[cfg(target_os = "linux")]
    gro: GroBatch,
}

impl BatchLocalWriter {
    fn new(node_id: NodeId, device: Arc<AsyncDevice>) -> Self {
        Self {
            node_id,
            device,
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

fn packets(message: LocalInterfaceMessage) -> impl Iterator<Item = Packet> {
    let (one, run) = match message {
        LocalInterfaceMessage::WritePacket(packet) => (Some(packet), None),
        LocalInterfaceMessage::WriteRun(run) => (None, run),
    };
    one.into_iter()
        .chain(run.into_iter().flat_map(Run::into_packets))
}

// A run in the last slot can extend past the batch boundary.
fn next_batch(ready: &mut impl Iterator<Item = Packet>, batch: &mut Vec<Packet>) -> bool {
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

pub struct ConcurrentLocalWriterProducer {
    shutdown_receiver: broadcast::Receiver<ShutdownMessage>,
    packet_receiver: mpsc::Receiver<LocalInterfaceMessage>,
    writer: BatchLocalWriter,
    queue_map: Arc<Mutex<HashMap<FlowId, BinaryHeap<SequencedPacket>>>>,
    active_flows: Arc<Mutex<HashSet<FlowId>>>,
    queue_not_empty: Arc<Notify>,
    expected_seq_map: Arc<Mutex<HashMap<FlowId, u32>>>,
    gap_deadlines: Arc<Mutex<HashMap<FlowId, Instant>>>,
}

impl ConcurrentLocalWriterProducer {
    fn new(
        writer: BatchLocalWriter,
        shutdown_receiver: broadcast::Receiver<ShutdownMessage>,
        packet_receiver: mpsc::Receiver<LocalInterfaceMessage>,
        gap_timeout: Option<Duration>,
        backlog_tolerance: usize,
    ) -> Self {
        let queue_map = Arc::new(Mutex::new(HashMap::new()));
        let active_flows = Arc::new(Mutex::new(HashSet::new()));
        let queue_not_empty = Arc::new(Notify::new());
        let expected_seq_map = Arc::new(Mutex::new(HashMap::new()));
        let gap_deadlines = Arc::new(Mutex::new(HashMap::new()));

        let consumer = ConcurrentLocalWriterConsumer {
            shutdown_receiver: shutdown_receiver.resubscribe(),
            queue_map: queue_map.clone(),
            active_flows: active_flows.clone(),
            writer: BatchLocalWriter::new(writer.node_id, writer.device.clone()),
            queue_not_empty: queue_not_empty.clone(),
            expected_seq_map: expected_seq_map.clone(),
            gap_deadlines: gap_deadlines.clone(),
            gap_timeout,
            backlog_tolerance,
        };

        tokio::spawn(async move {
            let mut consumer = consumer;
            consumer.run().await;
        });

        Self {
            shutdown_receiver,
            packet_receiver,
            writer,
            queue_map,
            active_flows,
            queue_not_empty,
            expected_seq_map,
            gap_deadlines,
        }
    }

    pub async fn run(&mut self) {
        loop {
            tokio::select! {
                msg = self.packet_receiver.recv() => {
                    let Some(message) = msg else { break };
                    for packet in packets(message) {
                        self.receive(packet).await;
                    }
                }
                _ = self.shutdown_receiver.recv() => {
                    info!("ConcurrentLocalWriter producer received shutdown signal, stopping...");
                    break;
                }
            }
        }
    }

    async fn receive(&mut self, packet: Packet) {
        let flow_id = packet.flow_id;

        if !packet.is_tcp_data() {
            // seeds on SYN; keep expectation monotonic on FIN/RST
            if packet.is_tcp_syn() {
                let start = packet.seq_num().wrapping_add(1);
                let mut exp = self.expected_seq_map.lock().await;
                exp.insert(flow_id, start);

                let mut active = self.active_flows.lock().await;
                active.insert(flow_id);

                let mut deadlines = self.gap_deadlines.lock().await;
                deadlines.remove(&flow_id);
            } else if packet.is_tcp_fin_or_rst() {
                // do not remove expectation; FIN may arrive out of order
                let fin_next = packet.seq_num().wrapping_add(1);
                let mut exp = self.expected_seq_map.lock().await;

                exp.entry(flow_id)
                    .and_modify(|e| {
                        // keeps it monotonic in TCP sequence space
                        if SequencedPacket::seq_less(*e, fin_next) {
                            *e = fin_next;
                        }
                    })
                    .or_insert(fin_next);

                let mut deadlines = self.gap_deadlines.lock().await;
                deadlines.remove(&flow_id);
            }

            self.writer.write(std::slice::from_ref(&packet)).await;
            return;
        }

        let sequenced_packet = SequencedPacket {
            seq: packet.seq_num(),
            packet,
        };
        {
            let mut q = self.queue_map.lock().await;
            let heap = q.entry(flow_id).or_insert_with(BinaryHeap::new);
            heap.push(sequenced_packet);
        }

        {
            let mut active = self.active_flows.lock().await;
            active.insert(flow_id);
        }

        self.queue_not_empty.notify_one();
    }
}

struct ConcurrentLocalWriterConsumer {
    shutdown_receiver: broadcast::Receiver<ShutdownMessage>,
    queue_map: Arc<Mutex<HashMap<FlowId, BinaryHeap<SequencedPacket>>>>,
    active_flows: Arc<Mutex<HashSet<FlowId>>>,
    writer: BatchLocalWriter,
    queue_not_empty: Arc<Notify>,
    expected_seq_map: Arc<Mutex<HashMap<FlowId, u32>>>,
    gap_deadlines: Arc<Mutex<HashMap<FlowId, Instant>>>,
    gap_timeout: Option<Duration>,
    backlog_tolerance: usize,
}

impl ConcurrentLocalWriterConsumer {
    async fn run(&mut self) {
        let mut pending_packets = Vec::with_capacity(BATCH_SIZE);

        loop {
            tokio::select! {
                _ = self.shutdown_receiver.recv() => {
                    info!("ConcurrentLocalWriter consumer received shutdown signal, stopping...");
                    break;
                }
                _ = self.queue_not_empty.notified() => {
                    'drain: loop {
                        // snapshots active flows
                        let flow_ids: Vec<FlowId> = {
                            let active = self.active_flows.lock().await;
                            active.iter().copied().collect()
                        };
                        if flow_ids.is_empty() {
                            break;
                        }

                        let mut progressed_any = false;

                        for flow_id in flow_ids {
                            'per_flow: loop {
                                if pending_packets.len() == BATCH_SIZE {
                                    // Resume ready queues after this bounded write, even without a new arrival.
                                    self.queue_not_empty.notify_one();
                                    break 'drain;
                                }
                                let top_seq_opt = {
                                    let q = self.queue_map.lock().await;
                                    q.get(&flow_id).and_then(|h| h.peek().map(|sp| sp.seq))
                                };

                                let top_seq = match top_seq_opt {
                                    Some(s) => s,
                                    None => {
                                        let mut active = self.active_flows.lock().await;
                                        active.remove(&flow_id);
                                        {
                                            let mut deadlines = self.gap_deadlines.lock().await;
                                            deadlines.remove(&flow_id);
                                        }
                                        break 'per_flow;
                                    }
                                };

                                let expected = {
                                    let mut exp = self.expected_seq_map.lock().await;
                                    match exp.get(&flow_id).copied() {
                                        Some(e) => e,
                                        None => { exp.insert(flow_id, top_seq); top_seq }
                                    }
                                };

                                let maybe_stale = {
                                    let mut q = self.queue_map.lock().await;
                                    if let Some(h) = q.get_mut(&flow_id) {
                                        if let Some(peek) = h.peek() {
                                            if SequencedPacket::seq_less(peek.seq, expected) {
                                                h.pop()
                                            } else { None }
                                        } else { None }
                                    } else { None }
                                };

                                if let Some(stale) = maybe_stale {
                                    pending_packets.push(stale.packet);
                                    progressed_any = true;

                                    continue 'per_flow;
                                }

                                if self.backlog_tolerance > 0 && top_seq != expected {
                                    let backlog_len = {
                                        let q = self.queue_map.lock().await;
                                        q.get(&flow_id).map(|h| h.len()).unwrap_or(0)
                                    };
                                    if backlog_len >= self.backlog_tolerance {
                                        {
                                            let mut deadlines = self.gap_deadlines.lock().await;
                                            deadlines.remove(&flow_id);
                                        }
                                        {
                                            let mut exp = self.expected_seq_map.lock().await;
                                            let entry = exp.entry(flow_id).or_insert(top_seq);
                                            if SequencedPacket::seq_less(*entry, top_seq) || *entry == top_seq {
                                                *entry = top_seq;
                                            }
                                        }

                                        progressed_any = true;
                                    }
                                }

                                if top_seq == expected {
                                    let maybe_sp = {
                                        let mut q = self.queue_map.lock().await;
                                        if let Some(h) = q.get_mut(&flow_id) {
                                            h.pop()
                                        } else { None }
                                    };

                                    if let Some(sp) = maybe_sp {
                                        let packet = sp.packet;

                                        let exp_now = {
                                            let exp = self.expected_seq_map.lock().await;
                                            *exp.get(&flow_id).unwrap_or(&expected)
                                        };

                                        let payload = packet.tcp_payload_len() as u32;
                                        let fin_inc = if packet.is_tcp_fin_or_rst() { 1 } else { 0 };
                                        let next_expected = exp_now.wrapping_add(payload + fin_inc);

                                        {
                                            let mut exp = self.expected_seq_map.lock().await;
                                            let e = exp.entry(flow_id).or_insert(next_expected);
                                            if SequencedPacket::seq_less(*e, next_expected) {
                                                *e = next_expected;
                                            }
                                        }

                                        pending_packets.push(packet);
                                        {
                                            let mut deadlines = self.gap_deadlines.lock().await;
                                            deadlines.remove(&flow_id);
                                        }
                                        progressed_any = true;

                                        let is_empty = {
                                            let q = self.queue_map.lock().await;
                                            match q.get(&flow_id) {
                                                Some(h) => h.is_empty(),
                                                None => true,
                                            }
                                        };

                                        if is_empty {
                                            let mut active = self.active_flows.lock().await;
                                            active.remove(&flow_id);
                                            {
                                                let mut deadlines = self.gap_deadlines.lock().await;
                                                deadlines.remove(&flow_id);
                                            }
                                        }

                                        continue 'per_flow;
                                    } else {
                                        break 'per_flow;
                                    }
                                }

                                if SequencedPacket::seq_less(top_seq, expected) {
                                    let mut q = self.queue_map.lock().await;
                                    if let Some(h) = q.get_mut(&flow_id) {
                                        h.pop();
                                    }
                                    progressed_any = true;
                                    continue 'per_flow;
                                }

                                let now = Instant::now();
                                let mut arm_timer = false;
                                let mut advance_expected = false;

                                {
                                    let mut deadlines = self.gap_deadlines.lock().await;
                                    match deadlines.get(&flow_id).copied() {
                                        Some(deadline) => {
                                            if now >= deadline {
                                                deadlines.remove(&flow_id);
                                                advance_expected = true;
                                            }
                                        }
                                        None => {
                                            if let Some(timeout) = self.gap_timeout {
                                                deadlines.insert(flow_id, now + timeout);
                                            }
                                            arm_timer = true;
                                        }
                                    }
                                }

                                if arm_timer
                                    && let Some(timeout) = self.gap_timeout {
                                        let notify = self.queue_not_empty.clone();
                                        tokio::spawn(async move {
                                            tokio::time::sleep(timeout).await;
                                            notify.notify_one();
                                        });
                                    }

                                if advance_expected {
                                    {
                                        let mut exp = self.expected_seq_map.lock().await;
                                        let entry = exp.entry(flow_id).or_insert(top_seq);
                                        if SequencedPacket::seq_less(*entry, top_seq) || *entry == top_seq {
                                            *entry = top_seq;
                                        }
                                    }

                                    progressed_any = true;
                                    continue 'per_flow;
                                }

                                break 'per_flow;
                            }
                        }

                        if !progressed_any {
                            // no in-order progress possible right now
                            break;
                        }
                    }

                    self.writer.write(&pending_packets).await;
                    pending_packets.clear();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) enum Sink {
        Tun(BatchLocalWriter),
        Recorded(Vec<Vec<u8>>),
    }

    impl Sink {
        pub(super) async fn write(&mut self, batch: &[Packet]) {
            match self {
                Self::Tun(writer) => writer.write(batch).await,
                Self::Recorded(batches) => {
                    batches.push(batch.iter().map(|p| p.bytes()[0]).collect())
                }
            }
        }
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
