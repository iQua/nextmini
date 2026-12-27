use std::io::IoSlice;

use bytes::{Bytes, BytesMut};
use tokio::io::Result;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::node::packet::{MAX_FRAMED_PACKET_SIZE, Packet, PacketBuf, PacketPath};
use crate::node::run::Run;

const FRAME_LEN_BYTES: usize = std::mem::size_of::<u32>();

/// A run with fewer packets is copied. A slice keeps a whole receive buffer of 64 KiB alive, which
/// is as much as the buffers of seven packets that arrive over TCP or UDP.
const MIN_SHARED_PACKETS: usize = 7;

fn frame_len(header: [u8; FRAME_LEN_BYTES]) -> Result<usize> {
    let len = u32::from_be_bytes(header) as usize;
    if !(20..=MAX_FRAMED_PACKET_SIZE).contains(&len) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid framed packet length: {len}"),
        ));
    }
    Ok(len)
}

/// Finds the packets in the chunks of a stream. They stay where they are. Only a packet that lies
/// across two chunks is put together.
#[derive(Default)]
pub struct RunFinder {
    partial: BytesMut,
}

impl RunFinder {
    /// Adds the packets that `chunk` completes to `runs`, also those in front of a wrong length.
    pub fn add(&mut self, mut chunk: Bytes, runs: &mut Vec<Run>) -> Result<()> {
        while !self.partial.is_empty() {
            let frame = match self.partial.first_chunk() {
                Some(header) => FRAME_LEN_BYTES + frame_len(*header)?,
                None => FRAME_LEN_BYTES,
            };
            // Check the length even if the last byte in the chunk completed the header.
            if chunk.is_empty() {
                return Ok(());
            }
            let missing = (frame - self.partial.len()).min(chunk.len());
            self.partial.extend_from_slice(&chunk.split_to(missing));
            if self.partial.len() == frame && frame > FRAME_LEN_BYTES {
                let path = PacketPath::of(&self.partial[FRAME_LEN_BYTES..]);
                runs.push(Run::framed(path, self.partial.split().freeze(), 1));
            }
        }

        while !chunk.is_empty() {
            let (mut len, mut count, mut path) = (0, 0, None);
            while let Some(header) = chunk[len..].first_chunk() {
                let start = len + FRAME_LEN_BYTES;
                let end = match frame_len(*header) {
                    Ok(packet) => start + packet,
                    Err(error) if count == 0 => return Err(error),
                    Err(_) => break,
                };
                if end > chunk.len() {
                    break;
                }
                let next = PacketPath::of(&chunk[start..end]);
                if *path.get_or_insert(next) != next {
                    break;
                }
                (len, count) = (end, count + 1);
            }
            let Some(path) = path else {
                self.partial.extend_from_slice(&chunk);
                break;
            };
            let mut data = chunk.split_to(len);
            if count < MIN_SHARED_PACKETS {
                data = Bytes::copy_from_slice(&data);
            }
            runs.push(Run::framed(path, data, count));
        }
        Ok(())
    }
}

pub async fn read_packet<R>(reader: &mut R) -> Result<Packet>
where
    R: AsyncRead + Unpin,
{
    let mut len_buf = [0u8; FRAME_LEN_BYTES];
    reader.read_exact(&mut len_buf).await?;
    let msg_len = frame_len(len_buf)?;

    let mut buf = PacketBuf::new();
    buf.prepare_for_read(msg_len);
    reader.read_exact(buf.as_mut_slice()).await?;

    Ok(Packet::new(msg_len, buf))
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
    use crate::node::packet::LosslessTransportMeta;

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

    fn found(chunks: &[&[u8]]) -> (Vec<Vec<u8>>, Vec<usize>, Result<()>) {
        let (mut finder, mut runs) = (RunFinder::default(), Vec::new());
        let result = chunks
            .iter()
            .try_for_each(|chunk| finder.add(Bytes::copy_from_slice(chunk), &mut runs));
        let lengths = runs.iter().map(Run::count).collect();
        let packets = runs.into_iter().flat_map(|run| {
            let path = run.path;
            run.into_packets().map(move |packet| {
                assert_eq!(packet.path(), path);
                packet.bytes().to_vec()
            })
        });
        (packets.collect(), lengths, result)
    }

    #[test]
    fn packets_of_one_path_form_one_run_wherever_the_chunks_end() {
        let packet = |port, session: Option<u16>, size| {
            let meta = session.map(|tree| LosslessTransportMeta {
                session_id: 1,
                tree_id: Some(tree),
            });
            let (src, dst) = (Ipv4Addr::new(10, 0, 0, 1), Ipv4Addr::new(10, 0, 0, 2));
            let payload = vec![size as u8; size];
            Packet::build_ipv4_tcp_packet_with_lossless_meta(src, port, dst, 80, meta, &payload)
        };
        let packets = [
            packet(1, None, 1300),
            packet(1, None, 0),
            packet(1, None, 9000),
            packet(2, None, 5),
            packet(1, None, 7),
            packet(1, Some(3), 8),
            packet(1, Some(3), 9),
            packet(1, Some(4), 9),
        ];
        let packets = packets.map(|packet| packet.bytes().to_vec());
        let stream = packets.each_ref().map(|packet| {
            let header = (packet.len() as u32).to_be_bytes();
            [&header, packet.as_slice()].concat()
        });
        let stream = stream.concat();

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
            stream.extend_from_slice(&(packet.packet_size as u32).to_be_bytes());
            stream.extend_from_slice(packet.bytes());
            packets.push(packet.bytes().to_vec());
        }
        let chunk = Bytes::from(stream);
        let frame_size = FRAME_LEN_BYTES + packets[0].len();
        let mut runs = Vec::new();
        RunFinder::default().add(chunk.clone(), &mut runs).unwrap();
        assert_eq!(runs.len(), 1);
        let run = runs.pop().unwrap();
        assert_eq!(run.count(), packets.len());
        for (index, packet) in run.into_packets().enumerate() {
            let start = index * frame_size + FRAME_LEN_BYTES;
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
        for length in [0, 19, MAX_FRAMED_PACKET_SIZE as u32 + 1, u32::MAX] {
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
        for wrong in [19, MAX_FRAMED_PACKET_SIZE as u32 + 1, u32::MAX] {
            let header = (packet.len() as u32).to_be_bytes();
            let stream = [&header, packet.as_slice(), &wrong.to_be_bytes(), &[0; 30]].concat();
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
}
