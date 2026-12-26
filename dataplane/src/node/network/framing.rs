use std::io::IoSlice;

use bytes::{BufMut, Bytes};
use tokio::io::Result;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::node::packet::{FRAME_LEN_BYTES, MAX_FRAMED_PACKET_SIZE, Packet};

/// Reads one `[u32 BE len][packet bytes]` frame into its own exact allocation of
/// `FRAME_LEN_BYTES + len` bytes (prefix included, no pool buffer, no slab), so the packet can be
/// relayed verbatim and every slice of it pins exactly this one frame.
pub async fn read_packet<R>(reader: &mut R) -> Result<Packet>
where
    R: AsyncRead + Unpin,
{
    let mut len_buf = [0u8; FRAME_LEN_BYTES];
    reader.read_exact(&mut len_buf).await?;
    let msg_len = u32::from_be_bytes(len_buf) as usize;
    if !(20..=MAX_FRAMED_PACKET_SIZE).contains(&msg_len) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid framed packet length: {}", msg_len),
        ));
    }

    let frame_len = FRAME_LEN_BYTES + msg_len;
    let mut frame = Vec::with_capacity(frame_len);
    frame.extend_from_slice(&len_buf);
    while frame.len() < frame_len {
        // reads into the spare capacity (no zero fill), never past this frame
        let remaining = frame_len - frame.len();
        if reader.read_buf(&mut (&mut frame).limit(remaining)).await? == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
    }

    Ok(Packet::from_frame(Bytes::from(frame)))
}

pub async fn write_packets<W>(writer: &mut W, packets: &[Packet]) -> Result<()>
where
    W: AsyncWrite + Unpin,
{
    if packets.is_empty() {
        return Ok(());
    }

    let lengths: Vec<[u8; FRAME_LEN_BYTES]> = packets
        .iter()
        .map(|packet| (packet.packet_size as u32).to_be_bytes())
        .collect();
    let mut io_slices: Vec<IoSlice<'_>> = Vec::with_capacity(packets.len() * 2);
    for (len_prefix, packet) in lengths.iter().zip(packets.iter()) {
        // a received frame already carries its prefix
        if let Some(frame) = packet.wire_frame() {
            io_slices.push(IoSlice::new(frame));
        } else {
            io_slices.push(IoSlice::new(len_prefix));
            io_slices.push(IoSlice::new(packet.bytes()));
        }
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
    use crate::node::packet::{LosslessTransportMeta, pool_stats};

    #[tokio::test]
    async fn framing_accepts_large_lossless_packet() {
        let payload = vec![0x5Au8; 16 * 1024];
        let packet = Packet::build_ipv4_tcp_packet_with_lossless_meta(
            Ipv4Addr::new(10, 0, 0, 1),
            45000,
            Ipv4Addr::new(10, 0, 0, 2),
            46000,
            Some(LosslessTransportMeta {
                session_id: 0xA55A_A55A,
                tree_id: Some(7),
            }),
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
            .expect("reader should accept a large lossless packet");
        assert_eq!(packet.bytes(), expected.as_slice());
        assert_eq!(
            packet.tcp_payload().expect("packet should carry payload"),
            payload.as_slice()
        );

        writer.await.expect("writer task should finish");
    }

    #[tokio::test]
    async fn framing_preserves_packet_boundaries_even_if_inner_ipv4_length_is_wrong() {
        let first = Packet::build_ipv4_tcp_packet_with_lossless_meta(
            Ipv4Addr::new(10, 0, 0, 1),
            47000,
            Ipv4Addr::new(10, 0, 0, 2),
            48000,
            Some(LosslessTransportMeta {
                session_id: 0x1111_2222_3333_4444,
                tree_id: Some(9),
            }),
            &[0xAB; 512],
        );
        let mut first_bytes = first.bytes().to_vec();
        let shortened_len = first_bytes.len() - 40;
        BigEndian::write_u16(&mut first_bytes[2..4], shortened_len as u16);
        let first = Packet::from_vec(first_bytes.clone());

        let second = Packet::build_ipv4_tcp_packet_with_lossless_meta(
            Ipv4Addr::new(10, 0, 0, 1),
            47001,
            Ipv4Addr::new(10, 0, 0, 2),
            48001,
            Some(LosslessTransportMeta {
                session_id: 0x5555_6666_7777_8888,
                tree_id: Some(11),
            }),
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

    fn lossless_packet(port: u16, payload: &[u8]) -> Packet {
        Packet::build_ipv4_tcp_packet_with_lossless_meta(
            Ipv4Addr::new(10, 0, 0, 1),
            port,
            Ipv4Addr::new(10, 0, 0, 2),
            port + 1,
            Some(LosslessTransportMeta {
                session_id: 0xC7,
                tree_id: Some(2),
            }),
            payload,
        )
    }

    /// Every received packet is one exact `[len][packet]` allocation, so a slice of
    /// it (a decode payload, a relayed frame) never keeps a larger buffer or a neighbor alive,
    /// and the receive path never touches `PACKET_BUFFER_POOL`.
    #[tokio::test]
    async fn read_packet_allocates_one_exact_frame_per_packet() {
        let (acquired, detached) = (pool_stats::acquired(), pool_stats::detached());
        let sent = [
            lossless_packet(41000, &[0x11; 8192]),
            lossless_packet(41002, &[0x22; 100]),
            lossless_packet(41004, &[0x33; 3000]),
        ];
        let expected: Vec<Vec<u8>> = sent.iter().map(|packet| packet.bytes().to_vec()).collect();
        let (mut left, mut right) = duplex(64 * 1024);
        write_packets(&mut left, &sent).await.expect("write frames");

        let mut frames = Vec::new();
        for expected in &expected {
            let packet = read_packet(&mut right).await.expect("read frame");
            assert_eq!(packet.bytes(), expected.as_slice());
            let frame = packet
                .framed_bytes()
                .expect("received packets keep their frame");
            assert_eq!(frame.len(), FRAME_LEN_BYTES + expected.len());
            assert_eq!(
                &frame[..FRAME_LEN_BYTES],
                &(expected.len() as u32).to_be_bytes()
            );
            assert_eq!(packet.bytes().as_ptr(), frame[FRAME_LEN_BYTES..].as_ptr());
            let payload = packet.into_tcp_payload_bytes().expect("tcp payload");
            assert!(frame.as_ptr_range().contains(&payload.as_ptr()));
            drop(payload);
            frames.push(frame);
        }
        for (index, frame) in frames.iter().enumerate() {
            for other in &frames[index + 1..] {
                let (a, b) = (frame.as_ptr_range(), other.as_ptr_range());
                assert!(
                    a.end <= b.start || b.end <= a.start,
                    "frames never share a buffer"
                );
            }
        }
        for (frame, expected) in frames.into_iter().zip(&expected) {
            let exact = frame
                .try_into_mut()
                .expect("the frame is the sole owner of its allocation");
            assert_eq!(
                exact.capacity(),
                FRAME_LEN_BYTES + expected.len(),
                "allocation is exactly 4 + len bytes"
            );
        }
        assert_eq!(
            (pool_stats::acquired(), pool_stats::detached()),
            (acquired, detached),
            "no PACKET_BUFFER_POOL traffic on the TCP receive path"
        );
    }

    #[tokio::test]
    async fn received_frames_are_written_verbatim() {
        let (mut left, mut right) = duplex(64 * 1024);
        let original = lossless_packet(42000, &[0x5A; 1500]);
        write_packets(&mut left, std::slice::from_ref(&original))
            .await
            .expect("write original");
        let received = read_packet(&mut right).await.expect("read original");
        let frame = received.framed_bytes().expect("received frame");

        // relay the received packet (single-slice frame) next to a locally built one
        let local = lossless_packet(42002, &[0xA5; 64]);
        let (mut relay_left, mut relay_right) = duplex(64 * 1024);
        write_packets(&mut relay_left, &[received, local.clone()])
            .await
            .expect("relay frames");
        let relayed = read_packet(&mut relay_right).await.expect("relayed frame");
        assert_eq!(relayed.framed_bytes().expect("frame"), frame);
        assert_eq!(relayed.bytes(), original.bytes());
        let second = read_packet(&mut relay_right).await.expect("local frame");
        assert_eq!(second.bytes(), local.bytes());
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
}
