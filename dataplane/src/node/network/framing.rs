use std::io::{ErrorKind, IoSlice};
use tokio::time::{Duration, Instant};

use bytes::{Buf, Bytes, BytesMut};
use tokio::io::Result;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tracing::warn;

use crate::node::header::{CONTROL, Header, IPV4, LOSSLESS, PROBE};
use crate::node::network::scope::TransportScope;
use crate::node::packet::{MAX_FRAMED_PACKET_SIZE, MAX_LOSSLESS_FRAME_SIZE, Packet, PacketBuf};
use crate::node::run::Run;

const FRAME_LEN_BYTES: usize = std::mem::size_of::<u32>();
const PREFIX: usize = FRAME_LEN_BYTES + Header::LEN;
const REUSE_HEADER: u32 = 1 << 31;

/// A run with fewer packets is copied. A slice keeps a whole receive buffer of 64 KiB alive, which
/// is as much as the buffers of seven packets that arrive over TCP or UDP.
const MIN_SHARED_PACKETS: usize = 7;

#[derive(Clone, Debug, Default)]
pub(crate) struct Drops {
    pub count: u64,
    last_log: Option<Instant>,
}

impl Drops {
    pub fn record(&mut self, reason: &'static str, header: Option<Header>) {
        self.add(1, reason, header, None);
    }

    pub fn add(
        &mut self,
        count: usize,
        reason: &str,
        header: Option<Header>,
        flow_id: Option<crate::node::FlowId>,
    ) {
        if let Some(drops) = self.record_count(count) {
            warn!(drops, reason, flow_id, ?header, "Dropped packet");
        }
    }

    /// Count every drop and return the running total only when a warning is due.
    pub(crate) fn record_count(&mut self, count: usize) -> Option<u64> {
        self.count = self.count.saturating_add(count as u64);
        let now = Instant::now();
        if self
            .last_log
            .is_some_and(|t| now.duration_since(t) < Duration::from_millis(500))
        {
            return None;
        }
        self.last_log = Some(now);
        Some(self.count)
    }
}

fn valid_data_size(kind: u16, size: usize) -> bool {
    match kind {
        IPV4 => (20..=MAX_FRAMED_PACKET_SIZE).contains(&size),
        LOSSLESS => (1..=MAX_LOSSLESS_FRAME_SIZE).contains(&size),
        _ => false,
    }
}

/// RunFinder already checked the record. Leave the cursor at its payload.
pub(crate) fn read_payload_len(data: &mut impl Buf) -> usize {
    let prefix = data.get_u32();
    if prefix & REUSE_HEADER != 0 {
        (prefix & !REUSE_HEADER) as usize
    } else {
        data.advance(Header::LEN);
        prefix as usize - Header::LEN
    }
}

#[derive(Default)]
pub(crate) struct RecordReader {
    last: Option<Header>,
    drops: Drops,
}

impl RecordReader {
    fn record_len(&self, prefix: u32) -> Result<usize> {
        let len = (prefix & !REUSE_HEADER) as usize;
        let valid = if prefix & REUSE_HEADER == 0 {
            (Header::LEN + 1..=Header::LEN + MAX_FRAMED_PACKET_SIZE).contains(&len)
        } else {
            match self.last.ok_or(ErrorKind::InvalidData)?.kind {
                kind @ (IPV4 | LOSSLESS) => valid_data_size(kind, len),
                _ => (1..=MAX_FRAMED_PACKET_SIZE).contains(&len),
            }
        };
        valid
            .then_some(len)
            .ok_or_else(|| ErrorKind::InvalidData.into())
    }

    fn accept(&mut self, prefix: u32, mut body: &[u8], tcp: bool) -> Result<Option<Header>> {
        if prefix & REUSE_HEADER == 0 {
            // Even a skipped record supplies the header for the next one.
            self.last = Some(Header::parse(body).ok_or(ErrorKind::InvalidData)?);
            body.advance(Header::LEN);
        }
        let header = self.last.ok_or(ErrorKind::InvalidData)?;
        Ok(accept_payload(header, body, tcp, &mut self.drops).then_some(header))
    }
}

pub(super) fn accept_payload(header: Header, inner: &[u8], tcp: bool, drops: &mut Drops) -> bool {
    let probe = tcp
        && header.kind == CONTROL
        && header.path == 0
        && inner.len() >= 18
        && inner[0] == PROBE
        && inner[1] <= 1;
    if probe || valid_data_size(header.kind, inner.len()) {
        return true;
    }
    drops.record("unsupported kind or payload", Some(header));
    false
}

/// Only a record that lies across two chunks needs reassembly.
pub struct RunFinder {
    partial: BytesMut,
    scope: TransportScope,
    reader: RecordReader,
}

impl RunFinder {
    pub fn new(scope: TransportScope) -> Self {
        Self {
            partial: BytesMut::new(),
            scope,
            reader: RecordReader::default(),
        }
    }

    /// Preserve complete runs before a framing error.
    pub fn add(&mut self, mut chunk: Bytes, runs: &mut Vec<Run>) -> Result<()> {
        while !self.partial.is_empty() {
            let frame = match self.partial.first_chunk() {
                Some(prefix) => {
                    FRAME_LEN_BYTES + self.reader.record_len(u32::from_be_bytes(*prefix))?
                }
                None => FRAME_LEN_BYTES,
            };
            if chunk.is_empty() {
                return Ok(());
            }
            let missing = (frame - self.partial.len()).min(chunk.len());
            self.partial.extend_from_slice(&chunk.split_to(missing));
            if self.partial.len() == frame && frame > FRAME_LEN_BYTES {
                let data = self.partial.split().freeze();
                let mut body = data.as_ref();
                if let Some(header) = self.reader.accept(body.get_u32(), body, false)? {
                    runs.push(Run::framed(header, self.scope, data, 1));
                }
            }
        }

        while let Some(prefix) = chunk.first_chunk() {
            let prefix = u32::from_be_bytes(*prefix);
            let mut len = FRAME_LEN_BYTES + self.reader.record_len(prefix)?;
            if len > chunk.len() {
                break;
            }
            let Some(header) = self
                .reader
                .accept(prefix, &chunk[FRAME_LEN_BYTES..len], false)?
            else {
                chunk.advance(len);
                continue;
            };
            let mut count = 1;
            while let Some(prefix) = chunk[len..].first_chunk() {
                let prefix = u32::from_be_bytes(*prefix);
                let size = (prefix & !REUSE_HEADER) as usize;
                let end = len + FRAME_LEN_BYTES + size;
                if prefix & REUSE_HEADER == 0
                    || end > chunk.len()
                    || !valid_data_size(header.kind, size)
                {
                    break;
                }
                len = end;
                count += 1;
            }
            let mut data = chunk.split_to(len);
            if count < MIN_SHARED_PACKETS {
                data = Bytes::copy_from_slice(&data);
            }
            runs.push(Run::framed(header, self.scope, data, count));
        }
        self.partial.extend_from_slice(&chunk);
        Ok(())
    }
}

pub(crate) async fn read_record(
    reader: &mut (impl AsyncRead + Unpin),
    scope: TransportScope,
    state: &mut RecordReader,
) -> Result<Packet> {
    loop {
        let mut prefix = [0; FRAME_LEN_BYTES];
        reader.read_exact(&mut prefix).await?;
        let prefix = u32::from_be_bytes(prefix);
        let mut buf = BytesMut::zeroed(state.record_len(prefix)?);
        reader.read_exact(&mut buf).await?;
        if let Some(header) = state.accept(prefix, &buf, true)? {
            if prefix & REUSE_HEADER == 0 {
                buf.advance(Header::LEN);
            }
            return Ok(Packet::from_link(header, scope, buf.freeze()));
        }
        tokio::task::consume_budget().await;
    }
}

pub(crate) async fn write_records(
    writer: &mut (impl AsyncWrite + Unpin),
    packets: &[Packet],
    last: &mut Option<Header>,
) -> Result<()> {
    write_prefixed(writer, packets, |packet| {
        let header = packet.envelope.header.ok_or(ErrorKind::InvalidInput)?;
        let mut prefix = [0; PREFIX];
        let len = if *last == Some(header) {
            REUSE_HEADER | packet.packet_size as u32
        } else {
            *last = Some(header);
            prefix[FRAME_LEN_BYTES..].copy_from_slice(&header.to_bytes());
            (Header::LEN + packet.packet_size) as u32
        };
        prefix[..FRAME_LEN_BYTES].copy_from_slice(&len.to_be_bytes());
        Ok(prefix)
    })
    .await
}

/// Max-mode flow streams carry bare length-prefixed IP after their opening.
pub async fn read_packet<R>(reader: &mut R) -> Result<Packet>
where
    R: AsyncRead + Unpin,
{
    let mut len_buf = [0u8; FRAME_LEN_BYTES];
    reader.read_exact(&mut len_buf).await?;
    let msg_len = u32::from_be_bytes(len_buf) as usize;
    if !(20..=MAX_FRAMED_PACKET_SIZE).contains(&msg_len) {
        return Err(ErrorKind::InvalidData.into());
    }

    let mut buf = PacketBuf::new();
    buf.prepare_for_read(msg_len);
    reader.read_exact(buf.as_mut_slice()).await?;

    Ok(Packet::new(msg_len, buf))
}

pub async fn write_packets<W>(writer: &mut W, packets: &[Packet]) -> Result<()>
where
    W: AsyncWrite + Unpin,
{
    write_prefixed(writer, packets, |packet| {
        Ok((packet.packet_size as u32).to_be_bytes())
    })
    .await
}

async fn write_prefixed<const N: usize>(
    writer: &mut (impl AsyncWrite + Unpin),
    packets: &[Packet],
    mut prefix: impl FnMut(&Packet) -> Result<[u8; N]>,
) -> Result<()> {
    let mut prefixes = Vec::with_capacity(packets.len());
    for packet in packets {
        prefixes.push(prefix(packet)?);
    }
    let mut io_slices: Vec<IoSlice<'_>> = Vec::with_capacity(packets.len() * 2);
    for (prefix, packet) in prefixes.iter().zip(packets) {
        let len = if N == PREFIX && prefix[0] & 0x80 != 0 {
            FRAME_LEN_BYTES
        } else {
            N
        };
        io_slices.push(IoSlice::new(&prefix[..len]));
        io_slices.push(IoSlice::new(packet.bytes()));
    }
    let mut slices = io_slices.as_mut_slice();

    while !slices.is_empty() {
        let written_this_call = writer.write_vectored(slices).await?;
        if written_this_call == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "write_vectored returned 0",
            ));
        }

        IoSlice::advance_slices(&mut slices, written_this_call);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use byteorder::{BigEndian, ByteOrder};
    use tokio::io::duplex;

    use super::*;

    #[tokio::test]
    async fn bare_framing_accepts_large_ipv4_packet() {
        let payload = vec![0x5Au8; 16 * 1024];
        let packet = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            45000,
            Ipv4Addr::new(10, 0, 0, 2),
            46000,
            &payload,
        );

        let (mut left, mut right) = duplex(64 * 1024);
        let expected = packet.bytes().to_vec();
        let writer = tokio::spawn(async move {
            write_packets(&mut left, &[packet])
                .await
                .expect("write should succeed");
        });

        let packet = read_packet(&mut right)
            .await
            .expect("reader should accept a large IPv4 packet");
        assert_eq!(packet.bytes(), expected.as_slice());
        assert_eq!(
            packet.tcp_payload().expect("packet should carry payload"),
            payload.as_slice()
        );

        writer.await.expect("writer task should finish");
    }

    #[tokio::test]
    async fn framing_preserves_packet_boundaries_even_if_inner_ipv4_length_is_wrong() {
        let first = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            47000,
            Ipv4Addr::new(10, 0, 0, 2),
            48000,
            &[0xAB; 512],
        );
        let mut first_bytes = first.bytes().to_vec();
        let shortened_len = first_bytes.len() - 40;
        BigEndian::write_u16(&mut first_bytes[2..4], shortened_len as u16);
        let first = Packet::from_vec(first_bytes.clone());

        let second = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            47001,
            Ipv4Addr::new(10, 0, 0, 2),
            48001,
            &[0xCD; 64],
        );
        let second_bytes = second.bytes().to_vec();

        let (mut left, mut right) = duplex(64 * 1024);
        let writer = tokio::spawn(async move {
            write_packets(&mut left, &[first, second])
                .await
                .expect("writer should send both packets");
        });

        let first_read = read_packet(&mut right)
            .await
            .expect("reader should return the first packet");
        assert_eq!(
            first_read.bytes(),
            first_bytes.as_slice(),
            "outer transport framing must not trust the inner IPv4 total length"
        );

        let second_read = read_packet(&mut right)
            .await
            .expect("reader should return the second packet");
        assert_eq!(second_read.bytes(), second_bytes.as_slice());

        writer.await.expect("writer task should finish");
    }

    fn found(chunks: &[&[u8]]) -> (Vec<Vec<u8>>, Vec<usize>, Result<()>) {
        let (mut finder, mut runs) = (RunFinder::new(TransportScope::Default), Vec::new());
        let result = chunks
            .iter()
            .try_for_each(|chunk| finder.add(Bytes::copy_from_slice(chunk), &mut runs));
        let lengths = runs.iter().map(Run::count).collect();
        let packets = runs.into_iter().flat_map(|run| {
            let (flow_id, envelope) = (run.flow_id, run.envelope);
            run.into_packets().map(move |packet| {
                assert_eq!((packet.flow_id, packet.envelope), (flow_id, envelope));
                packet.bytes().to_vec()
            })
        });
        (packets.collect(), lengths, result)
    }

    #[test]
    fn lossless_runs_use_the_link_scope_and_check_each_frame_size() {
        let mut header = WIRE;
        header[2..4].copy_from_slice(&0x88b5u16.to_be_bytes());
        let mut stream = record(header, &[1]);
        stream.extend(continuation(&[2; 9]));
        stream.extend(continuation(&vec![2; 65_479]));
        stream.extend(record(header, &vec![2; 65_480]));
        stream.extend(continuation(&[2; 2]));
        let mut finder = RunFinder::new(TransportScope::Tree(7));
        let mut runs = Vec::new();
        finder.add(stream.into(), &mut runs).unwrap();
        assert_eq!(finder.reader.drops.count, 1);
        assert_eq!(runs.iter().map(Run::count).collect::<Vec<_>>(), [3, 1]);
        for packet in runs.into_iter().flat_map(Run::into_packets) {
            assert_eq!(packet.lossless_fec_tree_id(), Some(7));
            assert_eq!(
                packet.lossless_session_id(),
                Some(Header::parse(&header).unwrap().label)
            );
        }
    }

    #[test]
    fn packets_of_one_path_form_one_run_wherever_the_chunks_end() {
        let ip = |port, size| {
            let (src, dst) = (Ipv4Addr::new(10, 0, 0, 1), Ipv4Addr::new(10, 0, 0, 2));
            Packet::build_ipv4_tcp_packet(src, port, dst, 80, &vec![size as u8; size])
                .bytes()
                .to_vec()
        };
        let packets = [
            ip(1, 1300),
            ip(1, 0),
            ip(1, 9000),
            ip(2, 5),
            ip(1, 7),
            vec![8; 8],
            vec![9; 9],
            vec![9; 9],
        ];
        let mut stream = Vec::new();
        let mut previous = None;
        for (packet, label) in packets.iter().zip([1, 1, 1, 2, 1, 3, 3, 4]) {
            let mut header = WIRE;
            if label >= 3 {
                header[2..4].copy_from_slice(&LOSSLESS.to_be_bytes());
            }
            header[27] = label;
            if previous == Some(header) {
                stream.extend(continuation(packet));
            } else {
                stream.extend(record(header, packet));
                previous = Some(header);
            }
        }

        let (all, lengths, result) = found(&[&stream]);
        result.unwrap();
        assert_eq!((all, lengths), (packets.to_vec(), vec![3, 1, 1, 2, 1]));
        for size in [1, 3, 4, 5, 700, 1343, 1344, 1345, 4000] {
            let chunks: Vec<_> = stream.chunks(size).collect();
            let (all, _, result) = found(&chunks);
            result.unwrap();
            assert_eq!(all, packets, "chunks of {size} bytes");
        }
    }

    #[test]
    fn long_runs_share_the_chunk_and_only_complete_frames_survive_a_cut() {
        let mut stream = Vec::new();
        let mut packets = Vec::new();
        for id in 0..MIN_SHARED_PACKETS + 1 {
            let packet = Packet::build_ipv4_tcp_packet(
                [10, 0, 0, 1].into(),
                1234,
                [10, 0, 0, 2].into(),
                80,
                &[id as u8],
            );
            stream.extend(if id == 0 {
                record(WIRE, packet.bytes())
            } else {
                continuation(packet.bytes())
            });
            packets.push(packet.bytes().to_vec());
        }
        let chunk = Bytes::from(stream);
        let frame_size = FRAME_LEN_BYTES + packets[0].len();
        for first in [0, 1] {
            let mut finder = RunFinder::new(TransportScope::Default);
            let mut runs = Vec::new();
            let mut rest = chunk.clone();
            if first == 1 {
                finder
                    .add(rest.split_to(Header::LEN + frame_size), &mut runs)
                    .unwrap();
                assert_eq!(runs.pop().unwrap().count(), 1);
            }
            finder.add(rest, &mut runs).unwrap();
            assert_eq!(runs.len(), 1);
            let run = runs.pop().unwrap();
            assert_eq!(run.count(), packets.len() - first);
            for (index, packet) in run.into_packets().enumerate() {
                let start = (first + index) * frame_size + PREFIX;
                assert_eq!(packet.bytes().as_ptr(), chunk[start..].as_ptr());
            }
        }

        for at in 0..=chunk.len() {
            let (prefix, rest) = chunk.split_at(at);
            let (complete, _, result) = found(&[prefix]);
            result.unwrap();
            let count = at.saturating_sub(Header::LEN) / frame_size;
            assert_eq!(complete, packets[..count], "EOF at {at}");
            let (all, _, result) = found(&[prefix, rest]);
            result.unwrap();
            assert_eq!(all, packets, "split at {at}");
        }
    }

    #[test]
    fn rejects_a_split_invalid_length_as_soon_as_the_header_is_complete() {
        for length in [
            0,
            19,
            28,
            (MAX_FRAMED_PACKET_SIZE + Header::LEN + 1) as u32,
            u32::MAX,
        ] {
            let header = length.to_be_bytes();
            for at in 1..FRAME_LEN_BYTES {
                let (packets, _, result) = found(&[&header[..at], &header[at..]]);
                assert!(packets.is_empty());
                assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::InvalidData);
            }
        }
    }

    #[test]
    fn a_wrong_length_ends_the_stream_after_the_packets_in_front_of_it() {
        let packet = Packet::build_ipv4_tcp_packet(
            Ipv4Addr::new(10, 0, 0, 1),
            1,
            Ipv4Addr::new(10, 0, 0, 2),
            80,
            &[],
        );
        let packet = packet.bytes().to_vec();
        for wrong in [
            19,
            28,
            (MAX_FRAMED_PACKET_SIZE + Header::LEN + 1) as u32,
            u32::MAX,
        ] {
            let stream = [&record(WIRE, &packet)[..], &wrong.to_be_bytes(), &[0; 30]].concat();
            for size in [1, 50, stream.len()] {
                let chunks: Vec<_> = stream.chunks(size).collect();
                let (all, _, result) = found(&chunks);
                assert_eq!(all, std::slice::from_ref(&packet));
                assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::InvalidData);
            }
        }
    }

    #[tokio::test]
    async fn framing_rejects_oversized_short_and_eof_frames() {
        let (mut left, mut right) = duplex(64);
        left.write_all(&u32::MAX.to_be_bytes())
            .await
            .expect("write oversized prefix");
        let error = read_packet(&mut right)
            .await
            .expect_err("oversized frame should fail");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);

        let (mut left, mut right) = duplex(64);
        left.write_all(&20u32.to_be_bytes())
            .await
            .expect("write short prefix");
        left.write_all(&[0u8; 5])
            .await
            .expect("write short payload");
        left.shutdown().await.expect("close short writer");
        let error = read_packet(&mut right)
            .await
            .expect_err("short frame should fail");
        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);

        let (left, mut right) = duplex(64);
        drop(left);
        let error = read_packet(&mut right).await.expect_err("EOF should fail");
        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
    }

    const WIRE: [u8; 28] = [
        5, 0x40, 8, 0, 0, 0, 7, 0, 0xff, 0x4e, 0x81, 4, 64, 0, 0, 1, 0, 0, 0, 2, 1, 2, 3, 4, 5, 6,
        7, 8,
    ];

    fn record(header: [u8; 28], inner: &[u8]) -> Vec<u8> {
        let len = (28 + inner.len()) as u32;
        [&len.to_be_bytes()[..], &header, inner].concat()
    }

    fn continuation(inner: &[u8]) -> Vec<u8> {
        let len = 0x8000_0000 | inner.len() as u32;
        [&len.to_be_bytes()[..], inner].concat()
    }

    fn link_stream(changed_byte: usize) -> ([Packet; 4], Vec<u8>) {
        let mut other = WIRE;
        other[changed_byte] ^= 1;
        let packets = std::array::from_fn(|i| {
            let mut packet = Packet::build_ipv4_tcp_packet(
                [10, 0, 0, 1].into(),
                1,
                [10, 0, 0, 2].into(),
                2,
                &[i as u8],
            );
            packet.envelope.header = Header::parse(if i == 2 { &other } else { &WIRE });
            packet
        });
        let bytes = [
            record(WIRE, packets[0].bytes()),
            continuation(packets[1].bytes()),
            record(other, packets[2].bytes()),
            record(WIRE, packets[3].bytes()),
        ]
        .concat();
        (packets, bytes)
    }

    #[tokio::test]
    async fn writes_only_changed_headers_even_across_batches() {
        // Change just one field at a time: kind, path, hops, source, destination, label.
        for byte in [3, 6, 12, 15, 19, 27] {
            let (packets, expected) = link_stream(byte);
            for cut in 0..=packets.len() {
                let mut bytes = Vec::new();
                let mut last = None;
                for batch in [&packets[..cut], &packets[cut..]] {
                    write_records(&mut bytes, batch, &mut last).await.unwrap();
                }
                assert_eq!(bytes, expected, "cut at packet {cut}");
            }
        }
    }

    async fn check_readers(chunks: Vec<&[u8]>, packets: &[Packet], drops: u64) {
        // Limit TCP reads to the same chunk boundaries as the QUIC reader.
        struct Chunks<'a>(std::collections::VecDeque<&'a [u8]>);
        impl AsyncRead for Chunks<'_> {
            fn poll_read(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<Result<()>> {
                while let Some(chunk) = self.0.front_mut() {
                    if !chunk.is_empty() {
                        return std::pin::Pin::new(chunk).poll_read(cx, buf);
                    }
                    self.0.pop_front();
                }
                std::task::Poll::Ready(Ok(()))
            }
        }
        let scope = packets[0].envelope.scope;
        let mut finder = RunFinder::new(scope);
        let mut runs = Vec::new();
        for chunk in &chunks {
            finder
                .add(Bytes::copy_from_slice(chunk), &mut runs)
                .unwrap();
        }
        let mut quic = runs.into_iter().flat_map(Run::into_packets);
        let mut tcp = Chunks(chunks.into());
        let mut reader = RecordReader::default();
        for expected in packets {
            let packet = read_record(&mut tcp, scope, &mut reader).await.unwrap();
            for got in [packet, quic.next().unwrap()] {
                assert_eq!(got.bytes(), expected.bytes());
                assert_eq!(got.envelope, expected.envelope);
                assert_eq!(got.flow_id, expected.flow_id);
            }
        }
        assert!(quic.next().is_none());
        assert!(tcp.0.iter().all(|chunk| chunk.is_empty()));
        assert_eq!(reader.drops.count, drops);
        assert_eq!(finder.reader.drops.count, drops);
    }

    #[tokio::test]
    async fn tcp_and_quic_keep_headers_and_order_across_every_cut() {
        let (packets, bytes) = link_stream(27);
        for cut in 0..=bytes.len() {
            check_readers(vec![&bytes[..cut], &bytes[cut..]], &packets, 0).await;
        }
        for size in [1, 3, 31] {
            check_readers(bytes.chunks(size).collect(), &packets, 0).await;
        }
    }

    #[tokio::test]
    async fn lossless_frames_reuse_the_session_header_on_each_tree() {
        use nextmini_messages::lossless_session::encode_block_data;

        let header = Header {
            kind: LOSSLESS,
            ..Header::parse(&WIRE).unwrap()
        };
        for scope in [
            TransportScope::Default,
            TransportScope::Tree(0),
            TransportScope::Tree(255),
        ] {
            let packets = [0, 1, 2].map(|i| {
                let frame = encode_block_data(header.label, i, &[i as u8; 5]);
                Packet::from_link(header, scope, frame.into())
            });
            let mut bytes = Vec::new();
            write_records(&mut bytes, &packets, &mut None)
                .await
                .unwrap();
            assert_eq!(bytes.len(), Header::LEN + 3 * (4 + packets[0].packet_size));
            check_readers(bytes.chunks(31).collect(), &packets, 0).await;
        }
    }

    #[tokio::test]
    async fn skipped_headers_replace_the_previous_header_for_both_readers() {
        let (packets, _) = link_stream(27);
        for kind in [0x86dd, CONTROL] {
            let mut header = WIRE;
            header[2..4].copy_from_slice(&kind.to_be_bytes());
            let stream = [
                record(WIRE, packets[0].bytes()),
                record(header, packets[1].bytes()),
                continuation(packets[2].bytes()),
                continuation(packets[3].bytes()),
                record(WIRE, packets[1].bytes()),
            ]
            .concat();
            for size in [1, 31, stream.len()] {
                check_readers(stream.chunks(size).collect(), &packets[..2], 3).await;
            }
        }
    }

    #[tokio::test]
    async fn both_readers_reject_invalid_continuations_before_reading_the_body() {
        let mut lossless = WIRE;
        lossless[2..4].copy_from_slice(&LOSSLESS.to_be_bytes());
        for (first, length) in [
            (None, 20u32),
            (Some(WIRE), 0),
            (Some(WIRE), 19),
            (Some(WIRE), 65_536),
            (Some(lossless), 0),
            (Some(lossless), 65_480),
        ] {
            let mut stream = first.map(|h| record(h, &[0; 20])).unwrap_or_default();
            stream.extend((0x8000_0000 | length).to_be_bytes());
            let mut tcp = stream.as_slice();
            let scope = TransportScope::Default;
            let mut reader = RecordReader::default();
            if first.is_some() {
                read_record(&mut tcp, scope, &mut reader).await.unwrap();
            }
            let error = read_record(&mut tcp, scope, &mut reader).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidData);
            for cut in stream.len() - 4..=stream.len() {
                let (packets, _, result) = found(&[&stream[..cut], &stream[cut..]]);
                assert_eq!(packets.len(), usize::from(first.is_some()));
                assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
            }
        }
    }

    #[test]
    fn each_explicit_header_starts_a_run_and_unknown_kinds_are_skipped() {
        let ip = |port| {
            Packet::build_ipv4_tcp_packet(
                [10, 0, 0, 1].into(),
                port,
                [10, 0, 0, 2].into(),
                80,
                b"x",
            )
        };
        let (a, b) = (ip(1), ip(2));
        let mut stream = record(WIRE, a.bytes());
        stream.extend(continuation(b.bytes()));
        stream.extend(record(WIRE, a.bytes()));
        for kind in [0x86ddu16, 0x7a11, 0x7a12, 0x88b6, 0xffff] {
            let mut header = WIRE;
            header[2..4].copy_from_slice(&kind.to_be_bytes());
            stream.extend(record(header, &[1]));
        }
        for i in [6, 12, 15, 19, 27] {
            let mut header = WIRE;
            header[i] ^= 1;
            stream.extend(record(header, a.bytes()));
        }
        let (all, lengths, result) = found(&[&stream]);
        result.unwrap();
        assert_eq!(lengths, [2, 1, 1, 1, 1, 1, 1]);
        assert_eq!(all[0], a.bytes());
        assert_eq!(all[1], b.bytes());
        for i in 0..=stream.len() {
            let (split, _, result) = found(&[&stream[..i], &stream[i..]]);
            result.unwrap();
            assert_eq!(split, all);
        }
    }

    #[test]
    fn malformed_header_ends_the_stream_after_valid_records() {
        let packet =
            Packet::build_ipv4_tcp_packet([10, 0, 0, 1].into(), 3, [10, 0, 0, 2].into(), 80, b"x");
        let mut bad = WIRE;
        bad[0] |= 0x40;
        let valid = record(WIRE, packet.bytes());
        let stream = [valid.clone(), record(bad, packet.bytes()), valid].concat();
        for i in 0..=stream.len() {
            let (all, _, result) = found(&[&stream[..i], &stream[i..]]);
            assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::InvalidData);
            assert_eq!(all, [packet.bytes()]);
        }
    }

    #[test]
    fn random_records_whole_or_split_never_panic() {
        use rand::{Rng, SeedableRng, rngs::StdRng};
        let mut rng = StdRng::seed_from_u64(0x1234);
        for len in 0..128 {
            let mut bytes = vec![0u8; len];
            rng.fill_bytes(&mut bytes);
            for stream in [
                &bytes[..],
                &record(WIRE, &bytes),
                &[&(len as u32).to_be_bytes()[..], &bytes].concat(),
            ] {
                let (all, _, result) = found(&[stream]);
                for cut in 0..=stream.len() {
                    let (split, _, other) = found(&[&stream[..cut], &stream[cut..]]);
                    assert_eq!(split, all);
                    assert_eq!(other.is_ok(), result.is_ok());
                }
            }
        }
    }

    #[tokio::test]
    async fn one_vectored_write_carries_32_complete_link_records() {
        use std::pin::Pin;
        use std::task::{Context, Poll};

        #[derive(Default)]
        struct Sink(Vec<u8>, usize);
        impl AsyncWrite for Sink {
            fn poll_write(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
                _: &[u8],
            ) -> Poll<Result<usize>> {
                panic!("expected a vectored write");
            }
            fn poll_write_vectored(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
                parts: &[IoSlice<'_>],
            ) -> Poll<Result<usize>> {
                self.1 += 1;
                for part in parts {
                    self.0.extend_from_slice(part);
                }
                Poll::Ready(Ok(parts.iter().map(|part| part.len()).sum()))
            }
            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<()>> {
                Poll::Ready(Ok(()))
            }
            fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<()>> {
                Poll::Ready(Ok(()))
            }
        }
        let mut packet = Packet::build_ipv4_tcp_packet(
            [10, 0, 0, 1].into(),
            1,
            [10, 0, 0, 2].into(),
            2,
            b"payload",
        );
        packet.envelope.header = Header::parse(&WIRE);
        let mut expected = record(WIRE, packet.bytes());
        expected.extend(continuation(packet.bytes()).repeat(31));
        let mut sink = Sink::default();
        write_records(&mut sink, &vec![packet; 32], &mut None)
            .await
            .unwrap();
        assert_eq!(sink.1, 1);
        assert_eq!(sink.0.len(), expected.len());
        assert_eq!(sink.0, expected);
    }

    #[tokio::test]
    async fn tcp_skips_unsupported_records_but_rejects_a_bad_header() {
        let mut stream = Vec::new();
        for (kind, form) in [
            (0x86ddu16, 0),
            (0x88b6, 1),
            (0x88b6, 2),
            (0x88b6, 3),
            (0x0800, 1),
        ] {
            let mut header = WIRE;
            header[2..4].copy_from_slice(&kind.to_be_bytes());
            stream.extend(record(header, &[form; 19]));
        }
        let ip = Packet::build_ipv4_tcp_packet(
            [10, 0, 0, 1].into(),
            1,
            [10, 0, 0, 2].into(),
            2,
            b"good",
        );
        stream.extend(record(WIRE, ip.bytes()));
        stream.extend(record([0; 28], ip.bytes()));
        let mut input = stream.as_slice();
        let mut reader = RecordReader::default();
        let scope = TransportScope::Tree(17);
        let packet = read_record(&mut input, scope, &mut reader).await.unwrap();
        assert_eq!(reader.drops.count, 5);
        assert_eq!(packet.bytes(), ip.bytes());
        assert_eq!(packet.envelope.scope, scope);
        assert_eq!(packet.envelope.header.unwrap().to_bytes(), WIRE);
        assert_eq!(
            read_record(&mut input, scope, &mut reader)
                .await
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidData
        );
    }
}
