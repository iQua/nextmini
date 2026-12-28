use std::io;

use nix::libc;
use tracing::warn;
use tun_rs::{AsyncDevice, GROTable, IDEAL_BATCH_SIZE, VIRTIO_NET_HDR_LEN, VirtioNetHdr};

use crate::node::packet::{MAX_FRAMED_PACKET_SIZE, Packet};

// Keep the Linux actor types available at their original module path.
pub use super::writer::*;

// tun-rs checks capacity against the merged IP length plus twice the offset.
const BUFFER_CAPACITY: usize = MAX_FRAMED_PACKET_SIZE + 2 * VIRTIO_NET_HDR_LEN;

pub(super) struct GroBatch {
    table: Box<GROTable>,
    buffers: Vec<Vec<u8>>,
    // Cleared for good once the kernel refuses a merged frame.
    merge: bool,
}

impl GroBatch {
    pub(super) fn new() -> Self {
        Self {
            table: Box::new(GROTable::new()),
            buffers: Vec::with_capacity(IDEAL_BATCH_SIZE),
            merge: true,
        }
    }

    /// Counts the leading packets to write as one run.
    ///
    /// GRO can prepend late TCP data or append across an intervening pure ACK.
    /// Keep each run in arrival order and leave checksum and flag checks to tun-rs.
    pub(super) fn run_len(&self, packets: &[Packet]) -> usize {
        if !self.merge {
            return packets.len().min(1);
        }
        packets[..packets.len().min(IDEAL_BATCH_SIZE)]
            .chunk_by(can_follow)
            .next()
            .map_or(0, <[Packet]>::len)
    }

    pub(super) async fn send(
        &mut self,
        device: &AsyncDevice,
        packets: &[Packet],
    ) -> io::Result<()> {
        let buffers = prepare_buffers(&mut self.buffers, packets);
        let result = device
            .send_multiple(&mut self.table, buffers, VIRTIO_NET_HDR_LEN)
            .await;
        self.finish(packets, result)
    }

    pub(super) async fn send_on(
        &mut self,
        device: &tokio::io::unix::AsyncFd<tun_rs::SyncDevice>,
        packets: &[Packet],
    ) -> io::Result<()> {
        let buffers = prepare_buffers(&mut self.buffers, packets);
        let mut ready = device.writable().await?;
        // A multi-frame write can already have sent a prefix. Never replay a batch.
        let result = device
            .get_ref()
            .send_multiple(&mut self.table, buffers, VIRTIO_NET_HDR_LEN);
        if result
            .as_ref()
            .is_err_and(|e| e.kind() == io::ErrorKind::WouldBlock)
        {
            ready.clear_ready();
        }
        self.finish(packets, result)
    }

    // Some stable kernels from 2023 and 2024 answer valid merged frames with
    // EINVAL. Without this, every later run on the queue would be lost too.
    fn finish(&mut self, packets: &[Packet], result: io::Result<usize>) -> io::Result<()> {
        let buffers = &self.buffers[..packets.len()];
        if let Err(error) = &result
            && error.raw_os_error() == Some(libc::EINVAL)
            && buffers.iter().any(|buf| is_merged(buf))
        {
            self.merge = false;
            warn!(flow_id = %packets[0].flow_id, "The kernel refused a merged TUN write. Later packets on this queue are sent unmerged");
        }
        finish_write(packets, buffers, result)
    }
}

fn is_merged(buf: &[u8]) -> bool {
    VirtioNetHdr::decode(buf).is_ok_and(|hdr| hdr.gso_size != 0)
}

fn can_follow(a: &Packet, b: &Packet) -> bool {
    if a.flow_id != b.flow_id {
        return false;
    }
    let payload = a.tcp_payload_len();
    if payload > 0 {
        return b.is_tcp_data() && a.seq_num().wrapping_add(payload as u32) == b.seq_num();
    }
    a.is_udp_data() && b.is_udp_data()
}

fn prepare_buffers<'a>(buffers: &'a mut Vec<Vec<u8>>, packets: &[Packet]) -> &'a mut [Vec<u8>] {
    debug_assert!(packets.len() <= IDEAL_BATCH_SIZE);
    if buffers.len() < packets.len() {
        buffers.resize_with(packets.len(), || Vec::with_capacity(BUFFER_CAPACITY));
    }
    let active = &mut buffers[..packets.len()];
    for (buf, packet) in active.iter_mut().zip(packets) {
        buf.clear();
        buf.resize(VIRTIO_NET_HDR_LEN, 0);
        buf.extend_from_slice(packet.bytes());
    }
    active
}

// send_multiple returns bytes, including virtio headers, and cannot identify which
// writes succeeded on error. Replaying any part of the batch could duplicate data.
fn finish_write(
    packets: &[Packet],
    buffers: &[Vec<u8>],
    result: io::Result<usize>,
) -> io::Result<()> {
    let written = result?;
    let mut expected: usize = packets
        .iter()
        .map(|p| VIRTIO_NET_HDR_LEN + p.packet_size)
        .sum();
    for buf in buffers {
        let hdr = VirtioNetHdr::decode(buf)?;
        if hdr.gso_size != 0 {
            // Each additional segment contributed payload but no headers.
            let headers = VIRTIO_NET_HDR_LEN + usize::from(hdr.hdr_len);
            let segments = (buf.len() - headers).div_ceil(usize::from(hdr.gso_size));
            expected -= (segments - 1) * headers;
        }
    }
    check_write(written, expected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tun_rs::{VIRTIO_NET_HDR_GSO_TCPV4, VirtioNetHdr, checksum, checksum_no_fold, handle_gro};

    fn segment(seq: u32, payload: &[u8], port: u16, flags: u8) -> Packet {
        let packet = Packet::build_ipv4_tcp_packet(
            [10, 0, 0, 1].into(),
            port,
            [10, 0, 0, 2].into(),
            80,
            payload,
        );
        let mut bytes = packet.bytes().to_vec();
        bytes[24..28].copy_from_slice(&seq.to_be_bytes());
        bytes[33] = flags;
        let ip_sum = !checksum(&bytes[..20], 0);
        bytes[10..12].copy_from_slice(&ip_sum.to_be_bytes());
        let pseudo = checksum_no_fold(&bytes[12..20], 6 + (bytes.len() - 20) as u64);
        let tcp_sum = !checksum(&bytes[20..], pseudo);
        bytes[36..38].copy_from_slice(&tcp_sum.to_be_bytes());
        Packet::from_vec(bytes)
    }

    fn gro_indices(buffers: &mut [Vec<u8>]) -> Vec<usize> {
        let mut indices = Vec::new();
        handle_gro(
            buffers,
            VIRTIO_NET_HDR_LEN,
            &mut Default::default(),
            &mut Default::default(),
            true,
            &mut indices,
        )
        .unwrap();
        indices
    }

    #[test]
    fn merges_consecutive_tcp_segments_in_order() {
        let packets = [
            segment(1, b"first", 1234, 0x10),
            segment(6, b"last", 1234, 0x18),
        ];
        let mut pool = Vec::new();
        let buffers = prepare_buffers(&mut pool, &packets);
        assert_eq!(gro_indices(buffers), [0]);
        let hdr = VirtioNetHdr::decode(&buffers[0]).unwrap();
        assert_eq!(hdr.gso_type, VIRTIO_NET_HDR_GSO_TCPV4);
        assert_eq!(hdr.gso_size, 5);
        assert_eq!(&buffers[0][VIRTIO_NET_HDR_LEN + 40..], b"firstlast");
    }

    #[test]
    fn does_not_prepend_or_merge_across_a_control_packet_or_a_gap() {
        for packets in [
            vec![
                segment(6, b"later", 1234, 0x10),
                segment(1, b"first", 1234, 0x10),
            ],
            vec![
                segment(1, b"first", 1234, 0x10),
                segment(6, b"", 1234, 0x10),
                segment(6, b"later", 1234, 0x10),
            ],
            vec![
                segment(1, b"first", 1234, 0x10),
                segment(11, b"third", 1234, 0x10),
                segment(6, b"later", 1234, 0x10),
            ],
        ] {
            assert_unmerged(&packets);
        }
    }

    #[test]
    fn keeps_empty_udp_datagrams_between_nonempty_ones() {
        fn datagram(payload: &[u8]) -> Packet {
            let mut bytes = vec![0; 28];
            bytes.extend_from_slice(payload);
            let len = bytes.len() as u16;
            bytes[0] = 0x45;
            bytes[2..4].copy_from_slice(&len.to_be_bytes());
            bytes[8] = 64;
            bytes[9] = 17;
            bytes[12..20].copy_from_slice(&[10, 0, 0, 1, 10, 0, 0, 2]);
            bytes[20..24].copy_from_slice(&[0x12, 0x34, 0x56, 0x78]);
            bytes[24..26].copy_from_slice(&(len - 20).to_be_bytes());
            let ip_sum = !checksum(&bytes[..20], 0);
            bytes[10..12].copy_from_slice(&ip_sum.to_be_bytes());
            let pseudo = checksum_no_fold(&bytes[12..20], 17 + u64::from(len - 20));
            let udp_sum = !checksum(&bytes[20..], pseudo);
            bytes[26..28].copy_from_slice(&udp_sum.to_be_bytes());
            Packet::from_vec(bytes)
        }
        let mut pool = Vec::new();
        let pair = [datagram(b"first"), datagram(b"last")];
        let mut outputs = 0;
        for run in runs(&GroBatch::new(), &pair) {
            let bufs = prepare_buffers(&mut pool, run);
            let indices = gro_indices(bufs);
            outputs += indices.len();
            let written = indices.iter().map(|&i| bufs[i].len()).sum();
            finish_write(run, bufs, Ok(written)).unwrap();
        }
        assert_eq!(outputs, 1);
        let packets = [datagram(b"first"), datagram(b""), datagram(b"last")];
        assert_unmerged(&packets);
    }

    fn runs<'a>(gro: &GroBatch, mut packets: &'a [Packet]) -> Vec<&'a [Packet]> {
        let mut runs = Vec::new();
        while !packets.is_empty() {
            let (run, rest) = packets.split_at(gro.run_len(packets));
            runs.push(run);
            packets = rest;
        }
        runs
    }

    #[test]
    fn sends_unmerged_packets_after_the_kernel_refuses_a_merged_frame() {
        let packets = [
            segment(1, b"first", 1234, 0x10),
            segment(6, b"last", 1234, 0x10),
        ];
        let fail = |gro: &mut GroBatch, packets: &[Packet], errno| {
            gro_indices(prepare_buffers(&mut gro.buffers, packets));
            let error = io::Error::from_raw_os_error(errno);
            let error = gro.finish(packets, Err(error)).unwrap_err();
            assert_eq!(error.raw_os_error(), Some(errno));
        };

        let lengths = |gro: &GroBatch| -> Vec<usize> {
            runs(gro, &packets).iter().map(|run| run.len()).collect()
        };

        // Neither another error nor a refused single packet says anything about merging.
        let mut gro = GroBatch::new();
        fail(&mut gro, &packets, libc::EIO);
        fail(&mut gro, &packets[..1], libc::EINVAL);
        assert_eq!(lengths(&gro), [2]);

        fail(&mut gro, &packets, libc::EINVAL);
        assert_eq!(lengths(&gro), [1, 1]);
        assert_eq!(gro.run_len(&[]), 0);
    }

    fn assert_unmerged(packets: &[Packet]) {
        let mut pool = Vec::new();
        let mut outputs = Vec::new();
        for run in runs(&GroBatch::new(), packets) {
            let bufs = prepare_buffers(&mut pool, run);
            for i in gro_indices(bufs) {
                outputs.push(bufs[i][VIRTIO_NET_HDR_LEN..].to_vec());
            }
        }
        assert_eq!(
            outputs,
            packets.iter().map(Packet::bytes).collect::<Vec<_>>()
        );
    }

    #[test]
    fn does_not_merge_acks_other_flows_gaps_fin_or_rst() {
        for second in [
            segment(6, b"", 1234, 0x10),
            segment(6, b"last", 5678, 0x10),
            segment(7, b"last", 1234, 0x10),
            segment(6, b"last", 1234, 0x11),
            segment(6, b"last", 1234, 0x14),
        ] {
            let mut pool = Vec::new();
            let packets = [segment(1, b"first", 1234, 0x10), second];
            let buffers = prepare_buffers(&mut pool, &packets);
            assert_eq!(gro_indices(buffers), [0, 1]);
            for (buffer, packet) in buffers.iter().zip(packets) {
                assert_eq!(&buffer[..VIRTIO_NET_HDR_LEN], &[0; VIRTIO_NET_HDR_LEN]);
                assert_eq!(&buffer[VIRTIO_NET_HDR_LEN..], packet.bytes());
            }
        }
    }

    #[test]
    fn fills_a_maximum_ipv4_packet_then_starts_a_new_frame() {
        let mut packets: Vec<_> = (0..10)
            .map(|i| segment(1 + i * 6360, &[1; 6360], 1234, 0x10))
            .collect();
        packets.push(segment(63601, &[2; 1895], 1234, 0x10));
        packets.push(segment(65496, b"x", 1234, 0x10));
        let mut pool = Vec::new();
        let buffers = prepare_buffers(&mut pool, &packets);
        assert_eq!(gro_indices(buffers), [0, 11]);
        assert_eq!(buffers[0].len(), VIRTIO_NET_HDR_LEN + u16::MAX as usize);
        assert_eq!(&buffers[11][VIRTIO_NET_HDR_LEN..], packets[11].bytes());
    }

    #[test]
    fn refuses_a_merge_one_byte_below_the_capacity_threshold() {
        let packets = [
            segment(1, b"first", 1234, 0x10),
            segment(6, b"last", 1234, 0x10),
        ];
        let required = 2 * VIRTIO_NET_HDR_LEN + 40 + 9;
        for (capacity, expected) in [(required - 1, vec![0, 1]), (required, vec![0])] {
            let mut pool = vec![Vec::with_capacity(capacity), Vec::with_capacity(capacity)];
            let buffers = prepare_buffers(&mut pool, &packets);
            assert_eq!(gro_indices(buffers), expected);
        }
    }

    #[test]
    fn reuses_only_active_buffers_and_clears_old_virtio_headers() {
        let mut pool = Vec::new();
        let pair = [
            segment(1, b"first", 1234, 0x10),
            segment(6, b"last", 1234, 0x10),
        ];
        let buffers = prepare_buffers(&mut pool, &pair);
        let ptr = buffers[0].as_ptr();
        gro_indices(buffers);
        let ack = segment(10, b"", 1234, 0x10);
        let buffers = prepare_buffers(&mut pool, std::slice::from_ref(&ack));
        assert_eq!(buffers.len(), 1);
        assert_eq!(buffers[0].as_ptr(), ptr);
        assert_eq!(&buffers[0][..VIRTIO_NET_HDR_LEN], &[0; VIRTIO_NET_HDR_LEN]);
        assert_eq!(&buffers[0][VIRTIO_NET_HDR_LEN..], ack.bytes());
    }

    #[test]
    fn counts_only_surviving_headers_when_checking_a_merged_write() {
        let packets = [
            segment(1, b"first", 1234, 0x10),
            segment(6, b"last", 1234, 0x18),
            segment(10, b"", 1234, 0x10),
        ];
        let mut pool = Vec::new();
        let buffers = prepare_buffers(&mut pool, &packets);
        let indices = gro_indices(buffers);
        assert_eq!(indices, [0, 2]);
        let written = buffers[0].len() + buffers[2].len();
        finish_write(&packets, buffers, Ok(written)).unwrap();
        let err = finish_write(&packets, buffers, Ok(written - 1)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WriteZero);
    }

    #[test]
    fn reports_failed_or_short_writes_without_a_retry() {
        let packets = [
            segment(1, b"first", 1234, 0x10),
            segment(6, b"", 1234, 0x10),
        ];
        let mut pool = Vec::new();
        let buffers = prepare_buffers(&mut pool, &packets);
        let short = finish_write(&packets, buffers, Ok(buffers[0].len())).unwrap_err();
        assert_eq!(short.kind(), io::ErrorKind::WriteZero);
        let failed =
            finish_write(&packets, buffers, Err(io::ErrorKind::BrokenPipe.into())).unwrap_err();
        assert_eq!(failed.kind(), io::ErrorKind::BrokenPipe);
    }
}
