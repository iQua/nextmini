use std::io;
use std::os::fd::AsFd;
use std::sync::Arc;
use std::time::Instant;

use bytes::BytesMut;
use tokio::sync::broadcast;
use tracing::{error, info, warn};
use tun_rs::{AsyncDevice, DeviceImpl, IDEAL_BATCH_SIZE, VIRTIO_NET_HDR_LEN, VirtioNetHdr};

use crate::node::MAX_MTU;
use crate::node::controller::flowstats::{FlowStatsReporterHandle, TunReports};
use crate::node::flow;
use crate::node::local::interface::ShutdownMessage;
use crate::node::local::turn::{Turner, Verdict};
use crate::node::packet::{MAX_FRAMED_PACKET_SIZE, Packet, PacketBuf};
use crate::node::processor::ProcessorHandle;

/// Reads packets asynchronously from a TUN device, and sends them out to the Processor for processing.
pub struct LocalReader {
    device: Arc<AsyncDevice>, // each device is shared by both LocalReader and LocalWriter actors
    shutdown_receiver: broadcast::Receiver<ShutdownMessage>,
    batch: ReadBatch,
}

impl LocalReader {
    pub fn new(
        device: Arc<AsyncDevice>,
        shutdown_receiver: broadcast::Receiver<ShutdownMessage>,
        processor: ProcessorHandle,
        reporter: FlowStatsReporterHandle,
        turner: Option<Turner>,
    ) -> Self {
        let batch = ReadBatch::new(&device, processor, reporter, turner);
        Self {
            device,
            shutdown_receiver,
            batch,
        }
    }

    pub async fn run(&mut self) {
        let batch = &mut self.batch;
        loop {
            let cut = tokio::select! {
                _ = self.shutdown_receiver.recv() => {
                    info!("LocalReader received shutdown signal, stopping...");
                    return;
                }
                size = self.device.recv(&mut batch.raw) => size.and_then(|n| batch.read(&**self.device, n)),
                held = Turner::answer(&mut batch.turner), if batch.turner.is_some() => batch.release(&**self.device, held),
            };
            match cut {
                Ok(_) => batch.forward().await,
                Err(error) => error!(%error, "Failed to read from TUN device"),
            }
        }
    }
}

// A moving reader keeps its report history and all offload buffers.
pub(super) struct ReadBatch {
    processor: ProcessorHandle,
    reporter: FlowStatsReporterHandle,
    reports: TunReports,
    pub(super) turner: Option<Turner>,
    pub(super) raw: Vec<u8>,
    buffers: Vec<Vec<u8>>,
    sizes: Vec<usize>,
    /// How many packets of the last frame take the tunnel.
    count: usize,
}

impl ReadBatch {
    pub(super) fn new(
        device: &DeviceImpl,
        processor: ProcessorHandle,
        reporter: FlowStatsReporterHandle,
        turner: Option<Turner>,
    ) -> Self {
        let mtu = device.mtu().unwrap_or_else(|error| {
            warn!(%error, "Could not read TUN MTU. Using the maximum supported packet size");
            MAX_MTU as u16
        });
        Self {
            processor,
            reporter,
            reports: TunReports::default(),
            turner,
            raw: vec![0; VIRTIO_NET_HDR_LEN + MAX_FRAMED_PACKET_SIZE],
            buffers: packet_buffers(mtu),
            sizes: vec![0; IDEAL_BATCH_SIZE],
            count: 0,
        }
    }

    /// Takes the frame of `n` bytes in `raw`. Returns how many packets it stands for.
    pub(super) fn read(&mut self, device: impl AsFd, n: usize) -> io::Result<usize> {
        let verdict = match &mut self.turner {
            Some(turner) => turner.check(&mut self.raw[..n]),
            None => Verdict::Tunnel,
        };
        self.pass(device, verdict, n)
    }

    /// Sends a held SYN on its way, if a task has just decided about one.
    pub(super) fn release(
        &mut self,
        device: impl AsFd,
        held: Option<(Verdict, Vec<u8>)>,
    ) -> io::Result<usize> {
        let (verdict, frame) = held.unwrap_or((Verdict::Kept, Vec::new()));
        self.raw[..frame.len()].copy_from_slice(&frame);
        self.pass(device, verdict, frame.len())
    }

    fn pass(&mut self, device: impl AsFd, verdict: Verdict, n: usize) -> io::Result<usize> {
        self.count = 0;
        if verdict != Verdict::Tunnel {
            if verdict == Verdict::Turned {
                // A TUN interface takes each write at once.
                nix::unistd::write(device, &self.raw[..n])?;
            }
            return Ok(n / self.buffers[0].len() + 1);
        }
        let (header, data) = self.raw[..n]
            .split_at_mut_checked(VIRTIO_NET_HDR_LEN)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Short TUN frame"))?;
        let header = VirtioNetHdr::decode(header)?;
        self.count =
            DeviceImpl::handle_virtio_read(header, data, &mut self.buffers, &mut self.sizes, 0)?;
        Ok(self.count)
    }

    pub(super) async fn forward(&mut self) {
        if self.count == 0 {
            return;
        }
        let read_at = Instant::now();
        let mut packets = Vec::with_capacity(self.count);
        for packet in packets_from_read(&self.buffers, &self.sizes[..self.count]) {
            if packet.flow_id != flow::INVALID_FLOW_ID {
                if !self
                    .turner
                    .as_ref()
                    .is_some_and(|turner| turner.website_reply(&packet))
                {
                    self.reports.report(&self.reporter, &packet, read_at);
                }
                packets.push(packet);
            }
        }
        self.processor.process_packets(packets).await;
    }
}

// A queued segment keeps this allocation alive. Size it to the actual segments,
// including the headers copied by TSO, and leave a single packet on its usual path.
fn packets_from_read(buffers: &[Vec<u8>], sizes: &[usize]) -> impl Iterator<Item = Packet> {
    let mut storage = (sizes.len() > 1).then(|| BytesMut::with_capacity(sizes.iter().sum()));
    buffers
        .iter()
        .zip(sizes)
        .filter_map(move |(buffer, &size)| {
            if size == 0 {
                warn!("LocalReader received an empty packet.");
                return None;
            }
            let Some(storage) = &mut storage else {
                return Some(Packet::from_slice(size, buffer));
            };
            storage.extend_from_slice(&buffer[..size]);
            Some(Packet::new(
                size,
                PacketBuf::from_bytes_mut(storage.split()),
            ))
        })
}

fn packet_buffers(mtu: u16) -> Vec<Vec<u8>> {
    vec![vec![0; usize::from(mtu)]; IDEAL_BATCH_SIZE]
}

#[cfg(test)]
mod tests {
    use super::*;
    use tun_rs::{DeviceImpl, VIRTIO_NET_HDR_GSO_TCPV4, VirtioNetHdr};

    #[test]
    fn receives_a_full_packet_at_the_configured_mtu() {
        let mut buffers = packet_buffers(6400);
        let mut sizes = [0; IDEAL_BATCH_SIZE];
        let mut input = vec![0xab; 6400];
        let count = DeviceImpl::handle_virtio_read(
            VirtioNetHdr::default(),
            &mut input,
            &mut buffers,
            &mut sizes,
            0,
        )
        .unwrap();
        assert_eq!(count, 1);
        assert_eq!(sizes[0], input.len());
        assert_eq!(&buffers[0][..sizes[0]], input);
        let single = packets_from_read(&buffers, &sizes[..count]).next().unwrap();
        assert_eq!(single.bytes(), input);
    }

    #[test]
    fn splits_offloaded_tcp_into_full_mtu_segments() {
        let mtu = 6400;
        let mut buffers = packet_buffers(mtu);
        let mut sizes = [0; IDEAL_BATCH_SIZE];
        let packet = Packet::build_ipv4_tcp_packet(
            [10, 0, 0, 1].into(),
            1234,
            [10, 0, 0, 2].into(),
            80,
            &[0xab; 2 * 6360],
        );
        let hdr = VirtioNetHdr {
            gso_type: VIRTIO_NET_HDR_GSO_TCPV4,
            gso_size: mtu - 40,
            csum_start: 20,
            csum_offset: 16,
            ..Default::default()
        };
        let count = DeviceImpl::handle_virtio_read(
            hdr,
            &mut packet.bytes().to_vec(),
            &mut buffers,
            &mut sizes,
            0,
        )
        .unwrap();
        assert_eq!(count, 2);
        assert_eq!(sizes[..count], [6400, 6400]);
        let segments: Vec<_> = packets_from_read(&buffers, &sizes[..count]).collect();
        drop(buffers);
        assert_eq!(segments.len(), count);
        for (i, segment) in segments.iter().enumerate() {
            assert_eq!(segment.flow_id, packet.flow_id);
            assert_eq!(segment.seq_num(), i as u32 * 6360);
            assert_eq!(segment.tcp_payload().unwrap(), &[0xab; 6360]);
        }
    }

    #[test]
    fn segments_share_one_buffer_without_empty_slots_or_unused_bytes() {
        let buffers = [vec![1; 1500], vec![2; 1500], vec![3; 1500]];
        let segments: Vec<_> = packets_from_read(&buffers, &[41, 0, 57]).collect();
        assert_eq!(segments.len(), 2);
        assert_eq!(segments[0].bytes(), &[1; 41]);
        assert_eq!(segments[1].bytes(), &[3; 57]);
        assert_eq!(
            segments[1].bytes().as_ptr(),
            segments[0].bytes().as_ptr().wrapping_add(41)
        );
    }
}
