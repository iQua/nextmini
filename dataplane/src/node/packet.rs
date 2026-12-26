use std::net::Ipv4Addr;
use std::ops::Deref;
use std::sync::Mutex;

use byteorder::{BigEndian, ByteOrder};
use bytes::{Bytes, BytesMut};

use crate::node::flow;
use crate::node::{FlowId, RECEIVE_BUF_SIZE};

static PACKET_BUFFER_POOL: Mutex<Vec<BytesMut>> = Mutex::new(Vec::new());

/// Length of the `u32` big-endian prefix of a framed packet (`[len][packet bytes]`).
pub(crate) const FRAME_LEN_BYTES: usize = std::mem::size_of::<u32>();

/// Per-thread `PACKET_BUFFER_POOL` counters so tests can prove a path never touches the pool.
#[cfg(test)]
pub(crate) mod pool_stats {
    use std::cell::Cell;

    thread_local! {
        static ACQUIRED: Cell<u64> = const { Cell::new(0) };
        static DETACHED: Cell<u64> = const { Cell::new(0) };
    }

    pub(super) fn record_acquired() {
        ACQUIRED.with(|count| count.set(count.get() + 1));
    }

    pub(super) fn record_detached() {
        DETACHED.with(|count| count.set(count.get() + 1));
    }

    /// Pool buffers handed out on this thread.
    pub(crate) fn acquired() -> u64 {
        ACQUIRED.with(Cell::get)
    }

    /// Pooled buffers detached from the pool (frozen into `Bytes`) on this thread.
    pub(crate) fn detached() -> u64 {
        DETACHED.with(Cell::get)
    }
}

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
        #[cfg(test)]
        pool_stats::record_acquired();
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
        #[cfg(test)]
        if self.pooled {
            pool_stats::record_detached();
        }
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

/// Backing storage of a [`Packet`].
#[derive(Debug)]
enum PacketStorage {
    /// Packet bytes at offset 0 of a pooled or vector-backed buffer (TUN, UDP, local sockets,
    /// locally built packets).
    Pooled(PacketBuf),
    /// The exact received frame `[u32 BE len][packet bytes]` (allocation of exactly
    /// `FRAME_LEN_BYTES + len` bytes, never a slab): the packet is `frame[4..]`, clones are
    /// refcount bumps, and the frame is forwarded verbatim without re-framing.
    Shared(Bytes),
}

#[derive(Debug)]
pub struct Packet {
    pub flow_id: FlowId,
    pub packet_size: usize,
    storage: PacketStorage,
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
            storage: PacketStorage::Pooled(buffer),
        }
    }

    /// Wraps one exact `[u32 BE len][packet bytes]` frame without copying it.
    pub(crate) fn from_frame(frame: Bytes) -> Self {
        debug_assert!(
            frame.len() >= FRAME_LEN_BYTES,
            "frame shorter than its prefix"
        );
        debug_assert_eq!(
            frame
                .get(..FRAME_LEN_BYTES)
                .map(|prefix| u32::from_be_bytes(prefix.try_into().expect("prefix")) as usize),
            Some(frame.len() - FRAME_LEN_BYTES),
            "frame prefix must match the frame length"
        );
        let packet_size = frame.len().saturating_sub(FRAME_LEN_BYTES);
        let flow_id = Self::get_flow_id_from_buf(&frame[FRAME_LEN_BYTES.min(frame.len())..]);
        Self {
            flow_id,
            packet_size,
            storage: PacketStorage::Shared(frame),
        }
    }

    /// Convenience constructor for tests.
    pub fn from_vec(vec: Vec<u8>) -> Self {
        let len = vec.len();
        Packet::new(len, PacketBuf::from_vec(vec))
    }

    /// Returns a read-only view over the packet payload.
    pub fn bytes(&self) -> &[u8] {
        match &self.storage {
            PacketStorage::Pooled(buffer) => &buffer[..self.packet_size],
            PacketStorage::Shared(frame) => {
                &frame[FRAME_LEN_BYTES..FRAME_LEN_BYTES + self.packet_size]
            }
        }
    }

    /// The stored frame while its prefix still matches `packet_size`.
    fn exact_frame(&self) -> Option<&Bytes> {
        match &self.storage {
            PacketStorage::Shared(frame) if frame.len() == FRAME_LEN_BYTES + self.packet_size => {
                Some(frame)
            }
            _ => None,
        }
    }

    /// The complete `[u32 BE len][packet bytes]` wire frame when the packet is stored as one
    /// (received frames), so writers can send it without re-framing.
    pub(crate) fn wire_frame(&self) -> Option<&[u8]> {
        self.exact_frame().map(|frame| &frame[..])
    }

    /// Zero-copy handle on the complete `[u32 BE len][packet bytes]` frame of a received packet
    /// (an `O(1)` refcount bump), or `None` when the packet must be framed with a copy.
    pub fn framed_bytes(&self) -> Option<Bytes> {
        self.exact_frame().cloned()
    }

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

    pub fn is_tcp_syn(&self) -> bool {
        let buf = self.bytes();
        if self.packet_size < 20 || buf[9] != 6 {
            return false;
        }

        let ihl = (buf[0] & 0x0F) as usize;
        let tcp_offset = ihl * 4;
        if self.packet_size <= tcp_offset + 13 {
            return false;
        }

        let tcp_flags = buf[tcp_offset + 13];
        (tcp_flags & 0x02) != 0
    }

    pub fn is_tcp_fin_or_rst(&self) -> bool {
        let buf = self.bytes();
        if self.packet_size < 20 || buf[9] != 6 {
            return false;
        }

        let ihl = (buf[0] & 0x0F) as usize;
        let tcp_offset = ihl * 4;
        if self.packet_size <= tcp_offset + 13 {
            return false;
        }
        let tcp_flags = buf[tcp_offset + 13];

        (tcp_flags & 0x01) != 0 || (tcp_flags & 0x04) != 0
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
        Ok(match self.storage {
            PacketStorage::Pooled(buffer) => buffer.into_bytes().slice(start..end),
            PacketStorage::Shared(frame) => {
                frame.slice(FRAME_LEN_BYTES + start..FRAME_LEN_BYTES + end)
            }
        })
    }

    /// Returns the FEC tree id when this packet carries a lossless-session FEC data frame.
    pub fn lossless_fec_tree_id(&self) -> Option<u16> {
        self.lossless_transport_meta()?.tree_id
    }

    pub fn lossless_session_id(&self) -> Option<u64> {
        Some(self.lossless_transport_meta()?.session_id)
    }

    #[cfg(feature = "python-extension")]
    pub fn into_bytes(self) -> Bytes {
        let packet_size = self.packet_size;
        match self.storage {
            PacketStorage::Pooled(buffer) => {
                let bytes = Bytes::from_owner(buffer);
                if bytes.len() > packet_size {
                    bytes.slice(..packet_size)
                } else {
                    bytes
                }
            }
            PacketStorage::Shared(frame) => {
                frame.slice(FRAME_LEN_BYTES..FRAME_LEN_BYTES + packet_size)
            }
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

    fn get_flow_id_from_buf(buf: &[u8]) -> FlowId {
        if buf.len() < 20 || buf[0] >> 4 != 4 {
            return flow::INVALID_FLOW_ID;
        }

        let src_dst_ip = BigEndian::read_u64(&buf[12..20]);

        let ihl = (buf[0] & 0x0F) as usize;
        let ip_header_len = ihl * 4;
        if ip_header_len < 20 || buf.len() < ip_header_len + 4 {
            return flow::INVALID_FLOW_ID;
        }

        let src_dst_port = BigEndian::read_u32(&buf[ip_header_len..ip_header_len + 4]);

        (src_dst_ip as u128) << 64 | (src_dst_port as u128) << 32
    }

    fn lossless_transport_meta(&self) -> Option<LosslessTransportMeta> {
        let buf = self.bytes();
        if self.packet_size < Self::IP_HLEN || (buf[0] >> 4) != 4 || buf[9] != 6 {
            return None;
        }

        let ip_header_len = usize::from(buf[0] & 0x0F) * 4;
        if self.packet_size < ip_header_len + Self::TCP_BASE_HLEN {
            return None;
        }

        let tcp_off = ip_header_len;
        let tcp_header_len = usize::from((buf[tcp_off + 12] >> 4) & 0x0F) * 4;
        if tcp_header_len < Self::TCP_BASE_HLEN || self.packet_size < tcp_off + tcp_header_len {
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
        match &self.storage {
            // Duplicate the underlying bytes; flow_id will be recomputed consistently.
            PacketStorage::Pooled(_) => Packet::from_vec(self.bytes().to_vec()),
            // O(1): share the received frame.
            PacketStorage::Shared(frame) => Self {
                flow_id: Self::get_flow_id_from_buf(self.bytes()),
                packet_size: self.packet_size,
                storage: PacketStorage::Shared(frame.clone()),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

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

    /// `[u32 BE len][packet bytes]` in one exact allocation, as `read_packet` produces it.
    fn frame_of(packet: &Packet) -> Bytes {
        let mut frame = Vec::with_capacity(FRAME_LEN_BYTES + packet.packet_size);
        frame.extend_from_slice(&(packet.packet_size as u32).to_be_bytes());
        frame.extend_from_slice(packet.bytes());
        Bytes::from(frame)
    }

    fn lossless_wire_packet(payload: &[u8]) -> Packet {
        Packet::build_ipv4_tcp_packet_with_lossless_meta(
            Ipv4Addr::new(10, 0, 0, 1),
            4000,
            Ipv4Addr::new(10, 0, 0, 2),
            5000,
            Some(LosslessTransportMeta {
                session_id: 42,
                tree_id: Some(3),
            }),
            payload,
        )
    }

    #[test]
    fn shared_packet_clone_shares_the_frame_allocation() {
        let wire = lossless_wire_packet(&[0xAB; 256]);
        let frame = frame_of(&wire);
        let packet = Packet::from_frame(frame.clone());
        assert_eq!(packet.bytes(), wire.bytes());
        assert_eq!(packet.flow_id, wire.flow_id);
        assert_eq!(packet.lossless_fec_tree_id(), Some(3));

        let clones: Vec<Packet> = (0..8).map(|_| packet.clone()).collect();
        for clone in &clones {
            assert_eq!(
                clone.bytes().as_ptr(),
                packet.bytes().as_ptr(),
                "O(1) clone"
            );
            assert_eq!(clone.packet_size, packet.packet_size);
            assert_eq!(clone.flow_id, packet.flow_id);
            let framed = clone.framed_bytes().expect("received frame");
            assert_eq!(framed.as_ptr(), frame.as_ptr());
            assert_eq!(framed, frame);
        }
        drop((packet, clones));
        assert!(frame.is_unique(), "clones release the shared frame");
    }

    #[test]
    fn shared_packet_views_are_slices_of_the_frame_without_pool_traffic() {
        let (acquired, detached) = (pool_stats::acquired(), pool_stats::detached());
        let wire = lossless_wire_packet(b"shared payload");
        let frame = frame_of(&wire);
        let packet = Packet::from_frame(frame.clone());
        assert_eq!(packet.wire_frame(), Some(&frame[..]));
        assert_eq!(packet.bytes().as_ptr(), frame[FRAME_LEN_BYTES..].as_ptr());

        let payload = packet.into_tcp_payload_bytes().expect("tcp payload");
        assert_eq!(&payload[..], b"shared payload");
        let frame_range = frame.as_ptr_range();
        assert!(
            frame_range.contains(&payload.as_ptr()),
            "payload is a frame slice"
        );
        assert_eq!(
            (pool_stats::acquired(), pool_stats::detached()),
            (acquired, detached),
            "shared packets never use PACKET_BUFFER_POOL"
        );

        // pooled packets keep their existing semantics (and the counter works)
        let mut buf = PacketBuf::new();
        buf.prepare_uninit(wire.packet_size)
            .copy_from_slice(wire.bytes());
        let pooled = Packet::new(wire.packet_size, buf);
        assert!(pooled.framed_bytes().is_none());
        assert!(pooled.wire_frame().is_none());
        let copy = pooled.clone();
        assert_ne!(
            copy.bytes().as_ptr(),
            pooled.bytes().as_ptr(),
            "pooled clones copy"
        );
        assert_eq!(
            &pooled.into_tcp_payload_bytes().expect("tcp payload")[..],
            b"shared payload"
        );
        assert_eq!(pool_stats::acquired(), acquired + 1);
        assert_eq!(pool_stats::detached(), detached + 1);
    }

    #[test]
    fn framed_bytes_requires_the_frame_to_match_the_packet_size() {
        let wire = lossless_wire_packet(&[1; 32]);
        let mut packet = Packet::from_frame(frame_of(&wire));
        assert!(packet.framed_bytes().is_some());
        packet.packet_size -= 1;
        assert!(
            packet.framed_bytes().is_none() && packet.wire_frame().is_none(),
            "a resized packet no longer matches its frame prefix and must be re-framed"
        );
        assert_eq!(packet.bytes(), &wire.bytes()[..wire.packet_size - 1]);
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
