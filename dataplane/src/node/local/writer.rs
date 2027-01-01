use std::io;
use std::sync::Arc;

use tokio::sync::{broadcast, mpsc};
use tracing::{error, info};
use tun_rs::AsyncDevice;

use crate::node::NodeId;
use crate::node::config::LocalConfig;
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::local::interface::{LocalInterfaceMessage, ShutdownMessage};
use crate::node::packet::Packet;
use crate::node::run::Run;

#[cfg(target_os = "linux")]
use super::writer_tso::GroBatch;
#[cfg(target_os = "linux")]
use tun_rs::IDEAL_BATCH_SIZE as BATCH_SIZE;
#[cfg(not(target_os = "linux"))]
const BATCH_SIZE: usize = 128;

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

pub struct LocalWriter {
    #[cfg(not(test))]
    writer: BatchLocalWriter,
    #[cfg(test)]
    writer: tests::Sink,
    shutdown_receiver: broadcast::Receiver<ShutdownMessage>,
    packet_receiver: mpsc::Receiver<LocalInterfaceMessage>,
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
        #[cfg(test)]
        let writer = tests::Sink::Tun(writer);
        Self {
            writer,
            shutdown_receiver,
            packet_receiver,
        }
    }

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
        let mut writer = LocalWriter {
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
}
