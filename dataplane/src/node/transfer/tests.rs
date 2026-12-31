use std::io::ErrorKind;
use std::time::Duration;

use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

use super::Peer;
use super::link;
use super::wire::{Answer, Opening, Record};
use crate::node::header::{CONTROL, TEST_HEADER};
use crate::node::network::tcp_max;

const SECOND: Duration = Duration::from_secs(1);
const IPS: u128 = 0xc0a8_0001_c0a8_0002_0000_0000_0000_0000;

#[test]
fn quic_leaves_credit_for_all_stalled_streams_and_batched_updates() {
    let limits = super::limits().unwrap().advertised_flow_control_limits();
    let w = limits.stream_limits.max_data_bidi_remote.as_u64();
    let d = limits.max_data.as_u64();
    let count = limits.max_open_remote_bidirectional_streams.as_u64();
    assert_eq!((w, count, d), (40 << 20, 576, u32::MAX.into()));
    assert!(count >= super::STREAMS + count / 10);
    // Finished streams can still hold all they were sent. On a short path, that
    // is at most the window for 4 MiB in flight.
    let short = u64::from(link::SHORT_WINDOW);
    assert!(d > count * (short + 1500) + d / 10);
    for scale in [1, 5, 8] {
        let w = scale * short;
        for block in [1, 10, 128, 8500, 1 << 20, 4 << 20] {
            let bytes = scale * super::flight(block);
            let records = bytes.div_ceil(u64::from(block));
            assert!((u64::from(block)..=scale * (4 << 20)).contains(&bytes));
            let roster = 12 + 4 * super::MAX_RECEIVERS as u64;
            assert!(66 + roster + bytes + records * 12 + w / 10 < w);
        }
    }
}

#[test]
fn a_hop_may_have_4_mib_in_flight_per_10_ms_of_round_trip_up_to_32_mib() {
    for (ms, mib) in [(0, 4), (19, 4), (20, 8), (59, 20), (80, 32), (600, 32)] {
        let scale = link::scale(Duration::from_millis(ms));
        assert_eq!(opening(64 << 20, 8192).flight(scale), mib << 20, "{ms} ms");
    }
}

#[test]
fn a_sender_stops_only_where_the_receiver_has_counted_everything() {
    for (trees, scale) in [3, 4, 8, 17]
        .into_iter()
        .flat_map(|t| (1..=8).map(move |s| (t, s)))
    {
        for block in [8500, 1 << 20, 4 << 20] {
            let mut open = opening(64 << 20, block);
            open.trees = trees;
            let (sender, receiver) = (open.flight(scale), open.flight(1));
            assert_eq!(sender % receiver, 0, "{trees} trees, {scale}, {block}");
            assert!(sender * u64::from(trees) <= scale * (4 << 20));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn three_unanswered_dials_cost_one_timeout() {
    let (_pending, link) = tokio::sync::watch::channel(None);
    let next = (2..=4)
        .map(|i| (peer(i), super::Link::Quic(link.clone())))
        .collect();
    let start = tokio::time::Instant::now();
    assert!(
        super::dial(next, Default::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!((10 * SECOND..11 * SECOND).contains(&start.elapsed()));
}

fn peer(id: u32) -> Peer {
    Peer {
        id,
        ..Default::default()
    }
}

fn opening(total: u64, block_size: u32) -> Opening {
    Opening::plain(
        TEST_HEADER,
        IPS | 42,
        0x1234_5678_9abc_def0,
        total,
        block_size,
    )
}

async fn encoded(open: Opening) -> Vec<u8> {
    let mut bytes = vec![];
    open.write(&mut bytes, SECOND).await.unwrap();
    bytes
}

#[tokio::test]
async fn transfers_use_the_flow_prefix_and_preserve_the_entire_key() {
    let open = opening(5_000_000_000, 8500);
    let mut expected = vec![];
    tcp_max::write_opening(&mut expected, open.header, 4, IPS)
        .await
        .unwrap();
    assert_eq!(open.header.kind, CONTROL);
    assert_eq!(open.header.hops, TEST_HEADER.hops);
    assert_eq!(open.header.label, 42);
    let bytes = encoded(open).await;
    assert_eq!(&bytes[..42], expected);
    assert_eq!(&bytes[42..50], &open.key.to_be_bytes());
    assert_eq!(bytes.len(), 66);
    assert_eq!(
        Opening::read(&mut bytes.as_slice(), SECOND).await.unwrap(),
        open
    );
}

#[tokio::test]
async fn opening_records_and_answers_survive_one_byte_at_a_time() {
    let mut open = opening(13, 10);
    open.symbols = 3;
    open.trees = 37;
    let data = Record {
        block: 1,
        symbol: 4,
        bytes: Bytes::from_static(b"1234"),
    };
    let mark = Record {
        block: u32::MAX,
        symbol: 11,
        bytes: Bytes::new(),
    };
    let answers = [
        Answer::Here(2, 4),
        Answer::Ready(2),
        Answer::Missing(2, 11, vec![(0, 2), (1, 1)]),
        Answer::Done(2),
        Answer::Lost(3),
    ];
    let (mut tx, mut rx) = duplex(1);
    let send = async {
        open.write(&mut tx, SECOND).await.unwrap();
        data.write(&mut tx).await.unwrap();
        mark.write(&mut tx).await.unwrap();
        for answer in &answers {
            answer.write(&mut tx).await.unwrap();
        }
    };
    let receive = async {
        assert_eq!(Opening::read(&mut rx, SECOND).await.unwrap(), open);
        assert_eq!(Record::read(&mut rx, open).await.unwrap(), data);
        assert_eq!(Record::read(&mut rx, open).await.unwrap(), mark);
        for answer in &answers {
            assert_eq!(&Answer::read(&mut rx, open).await.unwrap(), answer);
        }
    };
    tokio::join!(send, receive);
}

#[tokio::test]
async fn rejects_other_openings_and_inconsistent_or_excessive_sizes() {
    let open = opening(1024, 512);
    let bytes = encoded(open).await;
    for end in 0..bytes.len() {
        assert!(Opening::read(&mut &bytes[..end], SECOND).await.is_err());
    }
    for (offset, value) in [(0, 7), (1, 0), (13, 0), (29, 2), (29, 3), (29, 5), (38, 1)] {
        let mut bad = bytes.clone();
        bad[offset] = value;
        assert_eq!(
            Opening::read(&mut bad.as_slice(), SECOND)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
    }
    for (total, block, symbols, trees) in [
        (u64::MAX, 4096, 1, 1),
        (1u64 << 32, 1, 1, 1),
        (1024, 0, 1, 1),
        (1024, u32::MAX, 1, 1),
        (1024, 512, 0, 1),
        (1024, 512, 513, 1),
        (1024, 65536, 56404, 1),
        (1024, 131071, 2, 1),
        (1024, 512, 1, 0),
        (1024, 512, 1, 257),
    ] {
        let mut bad = bytes[..50].to_vec();
        bad.write_u64(total).await.unwrap();
        bad.write_u32(block).await.unwrap();
        bad.write_u16(symbols).await.unwrap();
        bad.write_u16(trees).await.unwrap();
        assert_eq!(
            Opening::read(&mut bad.as_slice(), SECOND)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
    }
}

#[tokio::test]
async fn validates_record_lengths_and_missing_counts_before_reading_payloads() {
    let mut open = opening(11, 8);
    for (block, symbol, len) in [
        (0, 0, u32::MAX),
        (0, 0, 0),
        (0, 1, 8),
        (1, 0, 8),
        (2, 0, 1),
        (u32::MAX, 1, 2),
    ] {
        let mut data = vec![];
        data.write_u32(block).await.unwrap();
        data.write_u32(symbol).await.unwrap();
        data.write_u32(len).await.unwrap();
        assert_eq!(
            Record::read(&mut data.as_slice(), open)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
    }
    open.symbols = 2;
    for pairs in [
        vec![(2, 1)],
        vec![(1, 0)],
        vec![(0, 3)],
        vec![(1, 1), (1, 1)],
    ] {
        let mut data = vec![];
        Answer::Missing(2, 0, pairs).write(&mut data).await.unwrap();
        assert_eq!(
            Answer::read(&mut data.as_slice(), open)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
    }
    let mut data = vec![];
    Answer::Missing(2, 0, vec![])
        .write(&mut data)
        .await
        .unwrap();
    data[5..].fill(255);
    assert_eq!(
        Answer::read(&mut data.as_slice(), open)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
}

#[tokio::test(start_paused = true)]
async fn opening_timeouts_cover_both_directions_including_partial_input() {
    let (mut tx, mut rx) = duplex(1);
    tx.write_u8(6).await.unwrap();
    assert_eq!(
        Opening::read(&mut rx, SECOND).await.unwrap_err().kind(),
        ErrorKind::TimedOut
    );
    assert_eq!(
        opening(1, 1)
            .write(&mut tx, SECOND)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::TimedOut
    );
    assert_eq!(rx.read_u8().await.unwrap(), 6);
}

#[test]
fn a_group_opening_is_checked_against_the_installed_tree_and_directory() {
    use crate::node::{config::LocalConfig, packet::Packet, route::RoutingTable};
    use nextmini_messages::{FIRST_TREE_PATH, GroupDirectoryEntry, GroupRoutingTableEntry};
    let mut routes = RoutingTable::new(LocalConfig::default());
    let group_ip = "239.0.0.17".parse().unwrap();
    routes.install_group_directory(vec![GroupDirectoryEntry {
        group_id: 17,
        group_ip,
    }]);
    routes.install_group_routes(
        17,
        1,
        vec![GroupRoutingTableEntry {
            route_id: FIRST_TREE_PATH + 17 * 256 + 7,
            tree_id: 7,
            next_hops: vec![3, 4],
            src_node_id: 1,
            group_id: 17,
        }],
    );
    let mut id = Packet::lossless_flow_id("192.168.0.1".parse().unwrap(), group_ip, 123);
    let (header, hops) = routes.choose_lossless_path(&mut id, Some(7)).unwrap();
    let mut open = Opening::plain(header, id, 27, 4, 4);
    assert_eq!(open.header.destination, 17);
    assert_eq!(open.follow(&routes).unwrap(), hops);
    open.endpoints ^= 1 << 64;
    assert!(open.follow(&routes).is_err());
    open.endpoints ^= 1 << 64;
    open.header.destination = 3;
    assert!(open.follow(&routes).is_err());
}

mod streams;

#[tokio::test]
async fn a_coded_group_stream_distinguishes_admission_from_a_round_mark() {
    let mut open = opening(150_000, 131_070);
    open.header.path = nextmini_messages::FIRST_TREE_PATH as u32;
    open.symbols = 2;
    open.trees = 37;
    open.check().unwrap();
    for (symbol, bytes, ok) in [
        (0, vec![0, 0, 0, 2, 0, 0, 0, 3], true),
        (1, vec![], true),
        (0, vec![0, 0, 0, 3, 0, 0, 0, 2], false),
        (2, vec![0, 0, 0, 2], false),
        (0, vec![1, 2, 3], false),
    ] {
        let mut wire = vec![];
        let record = Record {
            block: u32::MAX,
            symbol,
            bytes: bytes.into(),
        };
        record.write(&mut wire).await.unwrap();
        let result = Record::read(&mut wire.as_slice(), open).await;
        assert_eq!(result.is_ok(), ok, "{record:?}");
        if ok {
            assert_eq!(result.unwrap(), record);
        }
    }
}

#[tokio::test]
async fn each_tree_has_its_own_share_of_quic_credit() {
    let mut open = opening(32 << 20, 128 << 10);
    open.symbols = 16;
    open.trees = 37;
    let up = super::Upstream::new(
        2,
        open,
        tokio::io::sink(),
        super::Options {
            quic: true,
            ..Default::default()
        },
    );
    assert_eq!(up.limit, (4 << 20) / 37);
}

#[tokio::test]
async fn one_source_symbol_can_have_a_repair_and_a_plain_block_cannot() {
    let mut open = opening(6, 6);
    let mut wire = vec![];
    Record {
        block: 0,
        symbol: 1,
        bytes: Bytes::from_static(b"repair"),
    }
    .write(&mut wire)
    .await
    .unwrap();
    assert!(Record::read(&mut wire.as_slice(), open).await.is_err());
    open.symbols = u16::MAX;
    assert!(open.check().is_ok());
    assert!(Record::read(&mut wire.as_slice(), open).await.is_ok());
    open.block_size = 65536;
    assert!(open.check().is_err());
}

#[tokio::test]
async fn missing_reports_send_all_deficits_together() {
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

    #[derive(Default)]
    struct Wire {
        bytes: Vec<u8>,
        writes: usize,
        reads: usize,
        position: usize,
    }
    impl AsyncWrite for Wire {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            input: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            self.writes += 1;
            self.bytes.extend_from_slice(input);
            Poll::Ready(Ok(input.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            self.poll_flush(cx)
        }
    }
    impl AsyncRead for Wire {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            dst: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let n = dst.remaining().min(self.bytes.len() - self.position);
            dst.put_slice(&self.bytes[self.position..self.position + n]);
            self.position += n;
            self.reads += 1;
            Poll::Ready(Ok(()))
        }
    }
    let mut open = opening(256 * 1024, 1024);
    open.symbols = 4;
    let reply = Answer::Missing(2, 3, (0..256).map(|i| (i, 4 - i % 4)).collect());
    let mut wire = Wire::default();
    reply.write(&mut wire).await.unwrap();
    assert_eq!(Answer::read(&mut wire, open).await.unwrap(), reply);
    assert_eq!((wire.writes, wire.reads), (1, 2));
}
