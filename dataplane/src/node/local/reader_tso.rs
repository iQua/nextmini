use std::sync::Arc;
use std::time::Instant;

use bytes::BytesMut;
use tokio::sync::broadcast;
use tracing::{error, info, warn};
use tun_rs::{AsyncDevice, IDEAL_BATCH_SIZE, VIRTIO_NET_HDR_LEN};

use crate::node::MAX_MTU;
use crate::node::controller::flowstats::{FlowStatsReporterHandle, TunReports};
use crate::node::flow;
use crate::node::local::interface::ShutdownMessage;
use crate::node::packet::{MAX_FRAMED_PACKET_SIZE, Packet, PacketBuf};
use crate::node::processor::ProcessorHandle;

/// Reads packets asynchronously from a TUN device, and sends them out to the Processor for processing.
pub struct LocalReader {
    device: Arc<AsyncDevice>, // each device is shared by both LocalReader and LocalWriter actors
    shutdown_receiver: broadcast::Receiver<ShutdownMessage>,
    processor: ProcessorHandle,
    flowstats_reporter: FlowStatsReporterHandle,
    // for TSO support on Linux
    original_buffer: Vec<u8>,
    packet_buffers: Vec<Vec<u8>>,
    packet_sizes: Vec<usize>,
}

impl LocalReader {
    pub fn new(
        device: Arc<AsyncDevice>,
        shutdown_receiver: broadcast::Receiver<ShutdownMessage>,
        processor: ProcessorHandle,
        flowstats_reporter: FlowStatsReporterHandle,
    ) -> Self {
        // The interface has already applied config.mtu. Read it once per queue
        // so both plain frames and offloaded segments fit their destination.
        let mtu = device.mtu().unwrap_or_else(|error| {
            warn!(%error, "Could not read TUN MTU. Using the maximum supported packet size");
            MAX_MTU as u16
        });
        Self {
            device,
            shutdown_receiver,
            processor,
            flowstats_reporter,
            original_buffer: vec![0; VIRTIO_NET_HDR_LEN + MAX_FRAMED_PACKET_SIZE],
            packet_buffers: packet_buffers(mtu),
            packet_sizes: vec![0; IDEAL_BATCH_SIZE],
        }
    }

    pub async fn run(&mut self) {
        let mut reports = TunReports::default();
        loop {
            tokio::select! {
                // also stops when the handle is gone
                _ = self.shutdown_receiver.recv() => {
                    info!("LocalReader received shutdown signal, stopping...");
                    break;
                }
                // receives packets with TSO support
                result = self.device.recv_multiple(
                    &mut self.original_buffer,
                    &mut self.packet_buffers,
                    &mut self.packet_sizes,
                    0
                ) => {
                    let num_packets = match result {
                        Ok(num) => num,
                        Err(e) => {
                            error!("Failed to read from TUN device: {:?}", e);
                            continue;
                        }
                    };

                    // processes each packet
                    let read_at = Instant::now();
                    let mut packets = Vec::with_capacity(num_packets);
                    let sizes = &self.packet_sizes[..num_packets];
                    for packet in packets_from_read(&self.packet_buffers, sizes) {
                        // checks if packet creation was successful
                        if packet.flow_id == flow::INVALID_FLOW_ID {
                            continue;
                        }

                        // reports packet flow stats (app flow start and flow finish if FIN/RST)
                        reports.report(&self.flowstats_reporter, &packet, read_at);

                        packets.push(packet);
                    }
                    // sends to the processor for routing and forwarding
                    self.processor.process_packets(packets).await;
                }
            }
        }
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
