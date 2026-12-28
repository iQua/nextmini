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

fn record_len(prefix: [u8; FRAME_LEN_BYTES]) -> Result<usize> {
    let len = u32::from_be_bytes(prefix) as usize;
    if !(Header::LEN + 1..=Header::LEN + MAX_FRAMED_PACKET_SIZE).contains(&len) {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(len)
}

fn valid_data_size(kind: u16, size: usize) -> bool {
    match kind {
        IPV4 => (20..=MAX_FRAMED_PACKET_SIZE).contains(&size),
        LOSSLESS => (1..=MAX_LOSSLESS_FRAME_SIZE).contains(&size),
        _ => false,
    }
}

/// A malformed header ends a stream. An unsupported kind consumes just this record.
pub(super) fn accept(record: &[u8], tcp: bool, drops: &mut Drops) -> Result<Option<Header>> {
    let header = Header::parse(record).ok_or(ErrorKind::InvalidData)?;
    let inner = &record[Header::LEN..];
    match header.kind {
        kind if valid_data_size(kind, inner.len()) => Ok(Some(header)),
        CONTROL
            if tcp
                && header.path == 0
                && inner.len() >= 18
                && inner[0] == PROBE
                && inner[1] <= 1 =>
        {
            Ok(Some(header))
        }
        _ => {
            drops.record("unsupported kind or payload", Some(header));
            Ok(None)
        }
    }
}

/// Only a record that lies across two chunks needs reassembly.
pub struct RunFinder {
    partial: BytesMut,
    scope: TransportScope,
    drops: Drops,
}

impl RunFinder {
    pub fn new(scope: TransportScope) -> Self {
        Self {
            partial: BytesMut::new(),
            scope,
            drops: Drops::default(),
        }
    }

    /// Preserve complete runs before a framing error.
    pub fn add(&mut self, mut chunk: Bytes, runs: &mut Vec<Run>) -> Result<()> {
        while !self.partial.is_empty() {
            let frame = match self.partial.first_chunk() {
                Some(prefix) => FRAME_LEN_BYTES + record_len(*prefix)?,
                None => FRAME_LEN_BYTES,
            };
            if chunk.is_empty() {
                return Ok(());
            }
            let missing = (frame - self.partial.len()).min(chunk.len());
            self.partial.extend_from_slice(&chunk.split_to(missing));
            if self.partial.len() == frame && frame > FRAME_LEN_BYTES {
                let data = self.partial.split().freeze();
                if let Some(header) = accept(&data[FRAME_LEN_BYTES..], false, &mut self.drops)? {
                    runs.push(Run::framed(header, self.scope, data, 1));
                }
            }
        }

        while let Some(prefix) = chunk.first_chunk() {
            let mut len = FRAME_LEN_BYTES + record_len(*prefix)?;
            if len > chunk.len() {
                break;
            }
            let Some(header) = accept(&chunk[FRAME_LEN_BYTES..len], false, &mut self.drops)? else {
                chunk.advance(len);
                continue;
            };
            // Compare the next header in place. Only the first inner packet gives us a flow ID.
            let mut count = 1;
            while let Some(prefix) = chunk[len..].first_chunk() {
                let Ok(size) = record_len(*prefix) else { break };
                let start = len + FRAME_LEN_BYTES;
                let end = start + size;
                if end > chunk.len()
                    || !valid_data_size(header.kind, size - Header::LEN)
                    || chunk[start..start + Header::LEN] != chunk[FRAME_LEN_BYTES..PREFIX]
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
    drops: &mut Drops,
) -> Result<Packet> {
    loop {
        let mut prefix = [0; FRAME_LEN_BYTES];
        reader.read_exact(&mut prefix).await?;
        let mut buf = BytesMut::zeroed(record_len(prefix)?);
        reader.read_exact(&mut buf).await?;
        if let Some(header) = accept(&buf, true, drops)? {
            buf.advance(Header::LEN);
            return Ok(Packet::from_link(header, scope, buf.freeze()));
        }
        tokio::task::consume_budget().await;
    }
}

pub(crate) async fn write_records(
    writer: &mut (impl AsyncWrite + Unpin),
    packets: &[Packet],
) -> Result<()> {
    write_prefixed(writer, packets, |packet| {
        let header = packet.envelope.header.ok_or(ErrorKind::InvalidInput)?;
        let mut prefix = [0; PREFIX];
        prefix[..FRAME_LEN_BYTES]
            .copy_from_slice(&((Header::LEN + packet.packet_size) as u32).to_be_bytes());
        prefix[FRAME_LEN_BYTES..].copy_from_slice(&header.to_bytes());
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
    prefix: impl Fn(&Packet) -> Result<[u8; N]>,
) -> Result<()> {
    let prefixes = packets.iter().map(prefix).collect::<Result<Vec<_>>>()?;
    let mut io_slices: Vec<IoSlice<'_>> = Vec::with_capacity(packets.len() * 2);
    for (len_prefix, packet) in prefixes.iter().zip(packets.iter()) {
        io_slices.push(IoSlice::new(len_prefix));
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
        for size in [9, 65_479, 65_480, 2] {
            stream.extend(record(header, &vec![2; size]));
        }
        let mut finder = RunFinder::new(TransportScope::Tree(7));
        let mut runs = Vec::new();
        finder.add(stream.into(), &mut runs).unwrap();
        assert_eq!(finder.drops.count, 1);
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
        for (packet, label) in packets.iter().zip([1, 1, 1, 2, 1, 3, 3, 4]) {
            let mut header = WIRE;
            if label >= 3 {
                header[2..4].copy_from_slice(&LOSSLESS.to_be_bytes());
            }
            header[27] = label;
            stream.extend(record(header, packet));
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
            stream.extend(record(WIRE, packet.bytes()));
            packets.push(packet.bytes().to_vec());
        }
        let chunk = Bytes::from(stream);
        let frame_size = PREFIX + packets[0].len();
        let mut runs = Vec::new();
        RunFinder::new(TransportScope::Default)
            .add(chunk.clone(), &mut runs)
            .unwrap();
        assert_eq!(runs.len(), 1);
        let run = runs.pop().unwrap();
        assert_eq!(run.count(), packets.len());
        for (index, packet) in run.into_packets().enumerate() {
            let start = index * frame_size + PREFIX;
            assert_eq!(packet.bytes().as_ptr(), chunk[start..].as_ptr());
        }

        for at in 0..=chunk.len() {
            let (prefix, rest) = chunk.split_at(at);
            let (complete, _, result) = found(&[prefix]);
            result.unwrap();
            assert_eq!(complete, packets[..at / frame_size], "EOF at {at}");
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

    #[test]
    fn runs_follow_only_equal_wire_headers_and_skip_unknown_kinds() {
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
        stream.extend(record(WIRE, b.bytes()));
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
        assert_eq!(lengths, [2, 1, 1, 1, 1, 1]);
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
        let expected = record(WIRE, packet.bytes()).repeat(32);
        let mut sink = Sink::default();
        write_records(&mut sink, &vec![packet; 32]).await.unwrap();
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
        let mut drops = Drops::default();
        let scope = TransportScope::Tree(17);
        let packet = read_record(&mut input, scope, &mut drops).await.unwrap();
        assert_eq!(drops.count, 5);
        assert_eq!(packet.bytes(), ip.bytes());
        assert_eq!(packet.envelope.scope, scope);
        assert_eq!(packet.envelope.header.unwrap().to_bytes(), WIRE);
        assert_eq!(
            read_record(&mut input, scope, &mut drops)
                .await
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidData
        );
    }
}
