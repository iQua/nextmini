use std::net::Ipv4Addr;
use std::ops::Deref;
use std::sync::Mutex;

use byteorder::{BigEndian, ByteOrder};
use bytes::{Bytes, BytesMut};

use crate::node::flow;
use crate::node::{FlowId, RECEIVE_BUF_SIZE};

static PACKET_BUFFER_POOL: Mutex<Vec<BytesMut>> = Mutex::new(Vec::new());

/// Maximum serialized IPv4 packet size supported by the packet envelope.
pub(crate) const MAX_FRAMED_PACKET_SIZE: usize = u16::MAX as usize;
/// IPv4, TCP, and private lossless-option bytes around a lossless frame.
pub(crate) const LOSSLESS_TRANSPORT_OVERHEAD: usize = 20 + 20 + 16;

/// A reusable packet buffer backed by a global pool.
#[derive(Debug)]
pub struct PacketBuf {
    buf: Option<BytesMut>,
    pooled: bool,
}

impl Default for PacketBuf {
    fn default() -> Self {
        Self::new()
    }
}

impl PacketBuf {
    /// Acquires a buffer from the global pool, allocating on demand.
    pub fn new() -> Self {
        let mut pool = PACKET_BUFFER_POOL.lock().unwrap();
        let mut buf = pool
            .pop()
            .unwrap_or_else(|| BytesMut::with_capacity(RECEIVE_BUF_SIZE));
        buf.truncate(0);
        PacketBuf {
            buf: Some(buf),
            pooled: true,
        }
    }

    /// Wraps an existing vector without copying the contents.
    pub fn from_vec(vec: Vec<u8>) -> Self {
        let bytes = Bytes::from(vec);
        PacketBuf {
            buf: Some(BytesMut::from(bytes)),
            pooled: false,
        }
    }

    /// Wraps an existing BytesMut (used internally for zero-copy splits).
    pub fn from_bytes_mut(bytes: BytesMut) -> Self {
        PacketBuf {
            buf: Some(bytes),
            pooled: false,
        }
    }

    /// Ensures the buffer has space for `len` bytes and exposes them as a slice.
    /// The returned slice may contain uninitialised data; callers must fully
    /// overwrite it before using.
    pub fn prepare_uninit(&mut self, len: usize) -> &mut [u8] {
        let buf = self.buf.as_mut().expect("packet buffer already released");
        if buf.capacity() < len {
            // BytesMut::reserve() grows relative to the current length, not the
            // current capacity.
            buf.reserve(len.saturating_sub(buf.len()));
        }
        let current_len = buf.len();
        if len > current_len {
            unsafe {
                buf.set_len(len);
            }
        } else {
            buf.truncate(len);
        }
        buf.as_mut()
    }

    /// Shrinks the logical length to `len`.
    pub fn truncate(&mut self, len: usize) {
        if let Some(buf) = self.buf.as_mut() {
            buf.truncate(len);
        }
    }

    /// Consumes the buffer and freezes its contents into shared `Bytes`.
    ///
    /// A pooled buffer is detached from the pool: it is not returned on drop, so the pool
    /// allocates a replacement on demand and never hands out storage the `Bytes` still views.
    pub fn into_bytes(mut self) -> Bytes {
        self.buf
            .take()
            .expect("packet buffer already released")
            .freeze()
    }

    /// Returns the current length of valid data.
    pub fn len(&self) -> usize {
        self.buf.as_ref().map(|b| b.len()).unwrap_or(0)
    }

    /// Indicates whether the buffer currently holds any bytes.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Provides read-only access to the stored bytes.
    pub fn as_slice(&self) -> &[u8] {
        self.deref()
    }

    /// Provides mutable access to the currently initialised bytes.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        self.buf
            .as_mut()
            .expect("packet buffer already released")
            .as_mut()
    }
}

impl Deref for PacketBuf {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.buf.as_ref().map(|b| b.as_ref()).unwrap_or(&[])
    }
}

#[cfg(feature = "python-extension")]
impl AsRef<[u8]> for PacketBuf {
    fn as_ref(&self) -> &[u8] {
        self.deref()
    }
}

impl Drop for PacketBuf {
    fn drop(&mut self) {
        if self.pooled
            && let Some(mut buf) = self.buf.take()
        {
            buf.truncate(0);
            if buf.capacity() > RECEIVE_BUF_SIZE * 4 {
                buf = BytesMut::with_capacity(RECEIVE_BUF_SIZE);
            }
            PACKET_BUFFER_POOL.lock().unwrap().push(buf);
        }
    }
}

/// What decides the lane, the route and the link of a packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PacketPath {
    pub flow_id: FlowId,
    pub lossless: bool,
    pub tree_id: Option<u16>,
}

impl PacketPath {
    /// Reads the path from the headers of a packet.
    pub fn of(packet: &[u8]) -> Self {
        Self::new(Packet::get_flow_id_from_buf(packet), packet)
    }

    fn new(flow_id: FlowId, packet: &[u8]) -> Self {
        let meta = Packet::lossless_transport_meta(packet);
        Self {
            flow_id,
            lossless: meta.is_some(),
            tree_id: meta.and_then(|meta| meta.tree_id),
        }
    }
}

#[derive(Debug)]
pub struct Packet {
    pub flow_id: FlowId,
    pub packet_size: usize,
    buffer: PacketData,
}

/// QUIC provides immutable slices that can outlive the stream read. The other
/// readers still fill a writable buffer and keep its original pool lifetime.
#[derive(Debug)]
enum PacketData {
    Buffer(PacketBuf),
    Shared(Bytes),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LosslessTransportMeta {
    pub session_id: u64,
    pub tree_id: Option<u16>,
}

impl Packet {
    const IP_HLEN: usize = 20;
    const TCP_BASE_HLEN: usize = 20;
    const LOSSLESS_META_OPTION_KIND: u8 = 30;
    const LOSSLESS_META_OPTION_LEN: usize = 16;

    pub const TCP_FIN: u8 = 0x01;
    pub const TCP_SYN: u8 = 0x02;
    pub const TCP_RST: u8 = 0x04;

    pub fn new(packet_size: usize, mut buffer: PacketBuf) -> Self {
        if buffer.len() > packet_size {
            buffer.truncate(packet_size);
        }
        let actual_size = buffer.len().min(packet_size);
        let flow_id = if buffer.is_empty() {
            flow::INVALID_FLOW_ID
        } else {
            Self::get_flow_id_from_buf(&buffer[..actual_size])
        };
        Self {
            flow_id,
            packet_size: actual_size,
            buffer: PacketData::Buffer(buffer),
        }
    }

    /// Wraps the bytes of a packet whose flow is known.
    pub(crate) fn of_flow(flow_id: FlowId, bytes: Bytes) -> Self {
        Self {
            flow_id,
            packet_size: bytes.len(),
            buffer: PacketData::Shared(bytes),
        }
    }

    /// Convenience constructor for tests.
    pub fn from_vec(vec: Vec<u8>) -> Self {
        let len = vec.len();
        Packet::new(len, PacketBuf::from_vec(vec))
    }

    /// Returns a read-only view over the packet payload.
    pub fn bytes(&self) -> &[u8] {
        let bytes = match &self.buffer {
            PacketData::Buffer(buf) => buf.as_slice(),
            PacketData::Shared(bytes) => bytes.as_ref(),
        };
        &bytes[..self.packet_size]
    }

    #[cfg(feature = "python-extension")]
    pub fn tcp_payload_range(&self) -> Option<std::ops::Range<usize>> {
        self.tcp_payload_bounds().map(|(start, end)| start..end)
    }

    pub fn seq_num(&self) -> u32 {
        let buf = self.bytes();
        if self.packet_size < 20 || (buf[0] >> 4) != 4 {
            return 0;
        }
        let ihl = (buf[0] & 0x0F) as usize;
        let ip_header_len = ihl * 4;
        if self.packet_size < ip_header_len + 8 {
            return 0;
        }
        BigEndian::read_u32(&buf[ip_header_len + 4..ip_header_len + 8])
    }

    pub fn is_tcp_data(&self) -> bool {
        let buf = self.bytes();
        if self.packet_size < 20 || (buf[0] >> 4) != 4 {
            return false;
        }
        if buf[9] != 6 {
            return false;
        }

        self.has_tcp_payload()
    }

    /// The TCP flags. A packet of another protocol has none.
    pub fn tcp_flags(&self) -> Option<u8> {
        let buf = self.bytes();
        if self.packet_size < 20 || buf[9] != 6 {
            return None;
        }

        let tcp_offset = usize::from(buf[0] & 0x0F) * 4;
        buf.get(tcp_offset + 13).copied()
    }

    pub fn is_tcp_syn(&self) -> bool {
        self.tcp_flags()
            .is_some_and(|flags| flags & Self::TCP_SYN != 0)
    }

    pub fn is_tcp_fin_or_rst(&self) -> bool {
        self.tcp_flags()
            .is_some_and(|flags| flags & (Self::TCP_FIN | Self::TCP_RST) != 0)
    }

    pub fn tcp_payload_len(&self) -> usize {
        self.tcp_payload_bounds()
            .map(|(start, end)| end - start)
            .unwrap_or(0)
    }

    pub fn has_tcp_payload(&self) -> bool {
        self.tcp_payload_len() > 0
    }

    pub fn tcp_payload(&self) -> Option<&[u8]> {
        let (start, end) = self.tcp_payload_bounds()?;
        Some(&self.bytes()[start..end])
    }

    /// Consumes the packet and returns its TCP payload as a zero-copy `Bytes` view of the packet
    /// storage, or gives the packet back untouched when it carries no TCP payload.
    pub fn into_tcp_payload_bytes(self) -> Result<Bytes, Packet> {
        let Some((start, end)) = self.tcp_payload_bounds() else {
            return Err(self);
        };
        let bytes = match self.buffer {
            PacketData::Buffer(buf) => buf.into_bytes(),
            PacketData::Shared(bytes) => bytes,
        };
        Ok(bytes.slice(start..end))
    }

    pub fn path(&self) -> PacketPath {
        PacketPath::new(self.flow_id, self.bytes())
    }

    /// Returns the FEC tree id when this packet carries a lossless-session FEC data frame.
    pub fn lossless_fec_tree_id(&self) -> Option<u16> {
        Self::lossless_transport_meta(self.bytes())?.tree_id
    }

    pub fn lossless_session_id(&self) -> Option<u64> {
        Some(Self::lossless_transport_meta(self.bytes())?.session_id)
    }

    #[cfg(feature = "python-extension")]
    pub fn into_bytes(self) -> Bytes {
        let packet_size = self.packet_size;
        let bytes = match self.buffer {
            PacketData::Buffer(buf) => Bytes::from_owner(buf),
            PacketData::Shared(bytes) => bytes,
        };
        if bytes.len() > packet_size {
            bytes.slice(..packet_size)
        } else {
            bytes
        }
    }

    fn tcp_payload_bounds(&self) -> Option<(usize, usize)> {
        let buf = self.bytes();
        if self.packet_size < 20 || (buf[0] >> 4) != 4 {
            return None;
        }
        if buf[9] != 6 {
            return None;
        }

        let ihl = (buf[0] & 0x0F) as usize;
        let ip_header_len = ihl * 4;
        if self.packet_size < ip_header_len + 20 {
            return None;
        }

        let mut total_length = BigEndian::read_u16(&buf[2..4]) as usize;
        if total_length > self.packet_size {
            total_length = self.packet_size;
        }

        let tcp_offset = ip_header_len;
        if self.packet_size <= tcp_offset + 12 {
            return None;
        }
        let tcp_data_offset = ((buf[tcp_offset + 12] >> 4) & 0x0F) as usize;
        let tcp_header_len = tcp_data_offset * 4;

        if tcp_header_len < 20 || ip_header_len + tcp_header_len > total_length {
            return None;
        }

        let start = ip_header_len + tcp_header_len;
        if start > total_length {
            return None;
        }

        Some((start, total_length))
    }

    /// Compute the flow identifier directly from the IPv4+TCP tuple.
    pub fn flow_id_from_parts(
        src_ip: Ipv4Addr,
        src_port: u16,
        dst_ip: Ipv4Addr,
        dst_port: u16,
    ) -> FlowId {
        let mut ip_bytes = [0u8; 8];
        ip_bytes[..4].copy_from_slice(&src_ip.octets());
        ip_bytes[4..].copy_from_slice(&dst_ip.octets());
        let src_dst_ip = BigEndian::read_u64(&ip_bytes);

        let mut port_bytes = [0u8; 4];
        BigEndian::write_u16(&mut port_bytes[..2], src_port);
        BigEndian::write_u16(&mut port_bytes[2..], dst_port);
        let src_dst_port = BigEndian::read_u32(&port_bytes);

        ((src_dst_ip as u128) << 64) | ((src_dst_port as u128) << 32)
    }

    /// Construct a minimal IPv4/TCP packet that wraps the provided payload.
    /// Checksums are omitted—the overlay stack guarantees integrity.
    pub fn build_ipv4_tcp_packet(
        src_ip: Ipv4Addr,
        src_port: u16,
        dst_ip: Ipv4Addr,
        dst_port: u16,
        payload: &[u8],
    ) -> Self {
        Self::build_ipv4_tcp_packet_with_lossless_meta(
            src_ip, src_port, dst_ip, dst_port, None, payload,
        )
    }

    pub fn build_ipv4_tcp_packet_with_lossless_meta(
        src_ip: Ipv4Addr,
        src_port: u16,
        dst_ip: Ipv4Addr,
        dst_port: u16,
        lossless_meta: Option<LosslessTransportMeta>,
        payload: &[u8],
    ) -> Self {
        Self::build_ipv4_tcp_packet_with_payload_writer(
            src_ip,
            src_port,
            dst_ip,
            dst_port,
            lossless_meta,
            payload.len(),
            |buf| buf.extend_from_slice(payload),
        )
    }

    /// Same packet layout as `build_ipv4_tcp_packet_with_lossless_meta`, but the payload is
    /// appended by `write_payload` straight into the single packet allocation so callers can
    /// encode a frame in place without an intermediate copy or a zero-filled payload region.
    /// `write_payload` must append exactly `payload_len` bytes.
    pub fn build_ipv4_tcp_packet_with_payload_writer(
        src_ip: Ipv4Addr,
        src_port: u16,
        dst_ip: Ipv4Addr,
        dst_port: u16,
        lossless_meta: Option<LosslessTransportMeta>,
        payload_len: usize,
        write_payload: impl FnOnce(&mut Vec<u8>),
    ) -> Self {
        let tcp_hlen = Self::TCP_BASE_HLEN
            + if lossless_meta.is_some() {
                Self::LOSSLESS_META_OPTION_LEN
            } else {
                0
            };

        let total_len = Self::IP_HLEN + tcp_hlen + payload_len;
        debug_assert!(
            total_len <= MAX_FRAMED_PACKET_SIZE,
            "serialized IPv4 packet exceeds the framed packet limit"
        );
        let mut buf = Vec::with_capacity(total_len);
        buf.resize(Self::IP_HLEN + tcp_hlen, 0);

        // IPv4 header
        buf[0] = 0x45; // version=4, header length=5 words
        BigEndian::write_u16(&mut buf[2..4], total_len as u16);
        buf[8] = 64; // TTL
        buf[9] = 6; // protocol = TCP
        buf[12..16].copy_from_slice(&src_ip.octets());
        buf[16..20].copy_from_slice(&dst_ip.octets());

        let tcp_off = Self::IP_HLEN;
        BigEndian::write_u16(&mut buf[tcp_off..tcp_off + 2], src_port);
        BigEndian::write_u16(&mut buf[tcp_off + 2..tcp_off + 4], dst_port);
        buf[tcp_off + 12] = ((tcp_hlen / 4) as u8) << 4;
        buf[tcp_off + 13] = 0x18; // PSH + ACK to mark data frame

        if let Some(meta) = lossless_meta {
            let options_off = tcp_off + Self::TCP_BASE_HLEN;
            let option = &mut buf[options_off..options_off + Self::LOSSLESS_META_OPTION_LEN];
            option[0] = Self::LOSSLESS_META_OPTION_KIND;
            option[1] = Self::LOSSLESS_META_OPTION_LEN as u8;
            option[2] = u8::from(meta.tree_id.is_some());
            option[3] = 0;
            option[4..12].copy_from_slice(&meta.session_id.to_be_bytes());
            option[12..14].copy_from_slice(&meta.tree_id.unwrap_or_default().to_be_bytes());
            option[14..16].copy_from_slice(&0u16.to_be_bytes());
        }

        // Payload
        write_payload(&mut buf);
        debug_assert_eq!(buf.len(), total_len, "payload writer length mismatch");

        Packet::from_vec(buf)
    }

    fn is_fragment(buf: &[u8]) -> bool {
        BigEndian::read_u16(&buf[6..8]) & 0x3fff != 0
    }

    fn get_flow_id_from_buf(buf: &[u8]) -> FlowId {
        if buf.len() < 20 || buf[0] >> 4 != 4 {
            return flow::INVALID_FLOW_ID;
        }

        let src_dst_ip = BigEndian::read_u64(&buf[12..20]);

        // Only a whole TCP or UDP packet has ports. The same bytes of a ping or of a later
        // fragment differ from packet to packet, and each would look like a flow of its own.
        let src_dst_port = if matches!(buf[9], 6 | 17) && !Self::is_fragment(buf) {
            let ihl = (buf[0] & 0x0F) as usize;
            let ip_header_len = ihl * 4;
            if ip_header_len < 20 || buf.len() < ip_header_len + 4 {
                return flow::INVALID_FLOW_ID;
            }
            BigEndian::read_u32(&buf[ip_header_len..ip_header_len + 4])
        } else {
            0
        };

        (src_dst_ip as u128) << 64 | (src_dst_port as u128) << 32
    }

    fn lossless_transport_meta(buf: &[u8]) -> Option<LosslessTransportMeta> {
        if buf.len() < Self::IP_HLEN || (buf[0] >> 4) != 4 || buf[9] != 6 || Self::is_fragment(buf)
        {
            return None;
        }

        let ip_header_len = usize::from(buf[0] & 0x0F) * 4;
        if ip_header_len < Self::IP_HLEN || buf.len() < ip_header_len + Self::TCP_BASE_HLEN {
            return None;
        }

        let tcp_off = ip_header_len;
        let tcp_header_len = usize::from((buf[tcp_off + 12] >> 4) & 0x0F) * 4;
        if tcp_header_len < Self::TCP_BASE_HLEN || buf.len() < tcp_off + tcp_header_len {
            return None;
        }

        let mut pos = tcp_off + Self::TCP_BASE_HLEN;
        let end = tcp_off + tcp_header_len;
        while pos < end {
            match buf[pos] {
                0 => break,
                1 => pos += 1,
                kind => {
                    if pos + 1 >= end {
                        return None;
                    }
                    let len = usize::from(buf[pos + 1]);
                    if len < 2 || pos + len > end {
                        return None;
                    }

                    if kind == Self::LOSSLESS_META_OPTION_KIND
                        && len == Self::LOSSLESS_META_OPTION_LEN
                    {
                        let flags = buf[pos + 2];
                        let session_id =
                            u64::from_be_bytes(buf[pos + 4..pos + 12].try_into().ok()?);
                        let tree_id = u16::from_be_bytes(buf[pos + 12..pos + 14].try_into().ok()?);
                        return Some(LosslessTransportMeta {
                            session_id,
                            tree_id: if (flags & 0x01) != 0 {
                                Some(tree_id)
                            } else {
                                None
                            },
                        });
                    }
                    pos += len;
                }
            }
        }

        None
    }

    #[cfg(target_os = "linux")]
    pub fn from_slice(packet_size: usize, slice: &[u8]) -> Self {
        Self::from_vec(slice[..packet_size].to_vec())
    }
}

impl Clone for Packet {
    fn clone(&self) -> Self {
        // Duplicate the underlying bytes; flow_id will be recomputed consistently.
        Packet::from_vec(self.bytes().to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    #[test]
    fn existing_packet_buffers_remain_writable() {
        for mut buf in [
            PacketBuf::from_vec(vec![1, 2]),
            PacketBuf::from_bytes_mut(BytesMut::from(&[3, 4][..])),
        ] {
            buf.prepare_uninit(4).copy_from_slice(b"data");
            buf.as_mut_slice()[0] = b'D';
            assert_eq!(buf.as_slice(), b"Data");
        }
    }

    #[test]
    fn fragments_do_not_get_a_lossless_path_from_payload_bytes() {
        let packet = Packet::build_ipv4_tcp_packet_with_lossless_meta(
            [10, 0, 0, 1].into(),
            1000,
            [10, 0, 0, 2].into(),
            2000,
            Some(LosslessTransportMeta {
                session_id: 17,
                tree_id: Some(2),
            }),
            b"data",
        );
        let mut bytes = packet.bytes().to_vec();
        let expected = PacketPath {
            flow_id: Packet::flow_id_from_parts([10, 0, 0, 1].into(), 0, [10, 0, 0, 2].into(), 0),
            lossless: false,
            tree_id: None,
        };
        for fragment in [0x2000_u16, 1] {
            bytes[6..8].copy_from_slice(&fragment.to_be_bytes());
            assert_eq!(PacketPath::of(&bytes), expected);
            assert_eq!(Packet::from_vec(bytes.clone()).path(), expected);
        }
    }

    #[test]
    fn into_tcp_payload_bytes_returns_payload_of_unpooled_packet() {
        let packet = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            Ipv4Addr::new(10, 0, 0, 2),
            5000,
            b"payload",
        );
        let payload = packet.into_tcp_payload_bytes().expect("tcp payload");
        assert_eq!(&payload[..], b"payload");
    }

    #[test]
    fn into_tcp_payload_bytes_survives_pool_reuse_for_pooled_packets() {
        let wire = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            Ipv4Addr::new(10, 0, 0, 2),
            5000,
            b"pooled payload",
        );
        let mut buf = PacketBuf::new();
        buf.prepare_uninit(wire.packet_size)
            .copy_from_slice(wire.bytes());
        let payload = Packet::new(wire.packet_size, buf)
            .into_tcp_payload_bytes()
            .expect("tcp payload");

        // Churn the pool: a buffer wrongly returned to it would be handed out and overwritten.
        for _ in 0..4 {
            let mut churn = PacketBuf::new();
            churn.prepare_uninit(RECEIVE_BUF_SIZE).fill(0xFF);
        }
        assert_eq!(&payload[..], b"pooled payload");
    }

    #[test]
    fn into_tcp_payload_bytes_returns_non_tcp_packet_unchanged() {
        let mut bytes = vec![0u8; 40];
        bytes[0] = 0x45;
        bytes[9] = 17; // UDP
        let packet = Packet::from_vec(bytes.clone());
        let packet = packet
            .into_tcp_payload_bytes()
            .expect_err("udp packet has no tcp payload");
        assert_eq!(packet.bytes(), &bytes[..]);
    }

    #[test]
    fn lossless_packet_layout_is_stable() {
        let packet = Packet::build_ipv4_tcp_packet_with_lossless_meta(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            Ipv4Addr::new(10, 0, 0, 2),
            5000,
            Some(LosslessTransportMeta {
                session_id: 0x0102_0304_0506_0708,
                tree_id: Some(9),
            }),
            &[0xAA, 0xBB],
        );
        #[rustfmt::skip]
        let expected: Vec<u8> = vec![
            // IPv4: version/IHL, TOS, total length 58, id, flags, TTL 64, TCP, checksum, addrs.
            0x45, 0, 0, 58, 0, 0, 0, 0, 64, 6, 0, 0, 10, 0, 0, 1, 10, 0, 0, 2,
            // TCP: ports, seq, ack, data offset 9 words, PSH|ACK, window, checksum, urgent.
            0x0f, 0xa0, 0x13, 0x88, 0, 0, 0, 0, 0, 0, 0, 0, 0x90, 0x18, 0, 0, 0, 0, 0, 0,
            // Lossless option: kind, length, has-tree flag, pad, session id, tree id, pad.
            Packet::LOSSLESS_META_OPTION_KIND, 16, 1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 0, 9, 0, 0,
            // Payload.
            0xAA, 0xBB,
        ];
        assert_eq!(packet.bytes(), &expected[..]);
    }

    fn make_tcp_packet(flags: u8, payload_len: usize) -> Packet {
        let ip_hlen = 20usize;
        let tcp_hlen = 20usize;
        let total_len = ip_hlen + tcp_hlen + payload_len;

        let mut buf = vec![0u8; total_len];

        buf[0] = 0x45;
        BigEndian::write_u16(&mut buf[2..4], total_len as u16);
        buf[8] = 64;
        buf[9] = 6;
        buf[12..16].copy_from_slice(&Ipv4Addr::new(10, 0, 0, 1).octets());
        buf[16..20].copy_from_slice(&Ipv4Addr::new(10, 0, 0, 2).octets());

        let tcp_off = ip_hlen;
        BigEndian::write_u16(&mut buf[tcp_off..tcp_off + 2], 4000);
        BigEndian::write_u16(&mut buf[tcp_off + 2..tcp_off + 4], 5000);
        BigEndian::write_u32(&mut buf[tcp_off + 4..tcp_off + 8], 1);
        buf[tcp_off + 12] = 0x50;
        buf[tcp_off + 13] = flags;

        Packet::from_vec(buf)
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "serialized IPv4 packet exceeds the framed packet limit")]
    fn packet_builder_rejects_total_length_that_would_truncate() {
        let payload = vec![0u8; MAX_FRAMED_PACKET_SIZE];
        Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            45000,
            Ipv4Addr::new(10, 0, 0, 2),
            46000,
            &payload,
        );
    }

    #[test]
    fn is_tcp_data_true_for_ack_with_payload() {
        let p = make_tcp_packet(0x10, 64);
        assert!(p.is_tcp_data());
        assert!(p.has_tcp_payload());
    }

    #[test]
    fn is_tcp_data_false_for_pure_ack() {
        let p = make_tcp_packet(0x10, 0);
        assert!(!p.is_tcp_data());
        assert!(!p.has_tcp_payload());
    }

    #[test]
    fn is_tcp_data_true_for_fin_with_payload() {
        let p = make_tcp_packet(0x11, 32);
        assert!(p.is_tcp_data());
        assert!(p.has_tcp_payload());
    }

    #[test]
    fn flow_id_from_parts_matches_packet_flow_id() {
        let src_ip = Ipv4Addr::new(10, 0, 0, 1);
        let dst_ip = Ipv4Addr::new(10, 0, 0, 2);
        let src_port = 4000;
        let dst_port = 5000;

        let packet = Packet::build_ipv4_tcp_packet(src_ip, src_port, dst_ip, dst_port, &[1, 2, 3]);
        let flow_from_parts = Packet::flow_id_from_parts(src_ip, src_port, dst_ip, dst_port);

        assert_eq!(flow_from_parts, packet.flow_id);
    }

    #[test]
    fn pings_and_fragments_between_two_addresses_share_one_flow() {
        let packet = |protocol, fragment: u16, start: [u8; 4]| {
            let mut buf = vec![0u8; 28];
            buf[0] = 0x45;
            BigEndian::write_u16(&mut buf[6..8], fragment);
            buf[9] = protocol;
            buf[12..16].copy_from_slice(&Ipv4Addr::new(10, 0, 0, 1).octets());
            buf[16..20].copy_from_slice(&Ipv4Addr::new(10, 0, 0, 2).octets());
            buf[20..24].copy_from_slice(&start);
            Packet::from_vec(buf).flow_id
        };
        let (src, dst) = (Ipv4Addr::new(10, 0, 0, 1), Ipv4Addr::new(10, 0, 0, 2));
        let host_pair = Packet::flow_id_from_parts(src, 0, dst, 0);
        // The checksum of an echo request changes with its sequence number.
        assert_eq!(packet(1, 0, [8, 0, 0x12, 0x34]), host_pair);
        assert_eq!(packet(1, 0, [8, 0, 0x56, 0x78]), host_pair);
        // More fragments, the last fragment, and a whole datagram that must not be fragmented.
        assert_eq!(packet(17, 0x2000, [0, 1, 0, 2]), host_pair);
        assert_eq!(packet(17, 0x00b9, [9, 9, 9, 9]), host_pair);
        assert_eq!(
            packet(17, 0x4000, [0, 1, 0, 2]),
            Packet::flow_id_from_parts(src, 1, dst, 2)
        );
    }

    #[test]
    fn build_ipv4_tcp_packet_copies_payload() {
        let payload = vec![1u8, 2, 3, 4, 5];
        let packet = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            Ipv4Addr::new(10, 0, 0, 2),
            5000,
            &payload,
        );

        assert!(packet.is_tcp_data());
        let header_len = 20 + 20;
        assert_eq!(
            &packet.bytes()[header_len..header_len + payload.len()],
            payload.as_slice()
        );
    }

    #[test]
    fn extracts_lossless_transport_metadata_from_tcp_header() {
        let packet = Packet::build_ipv4_tcp_packet_with_lossless_meta(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            Ipv4Addr::new(10, 0, 0, 2),
            5000,
            Some(LosslessTransportMeta {
                session_id: 17,
                tree_id: Some(4),
            }),
            b"fec",
        );

        assert_eq!(packet.lossless_session_id(), Some(17));
        assert_eq!(packet.lossless_fec_tree_id(), Some(4));
    }

    #[test]
    fn returns_none_when_lossless_transport_metadata_is_absent() {
        let packet = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            Ipv4Addr::new(10, 0, 0, 2),
            5000,
            b"data",
        );

        assert_eq!(packet.lossless_session_id(), None);
        assert_eq!(packet.lossless_fec_tree_id(), None);
    }
}
