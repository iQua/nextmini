use super::*;
use bytes::Bytes;
use transfer::link::Socket;

fn coded() -> Opening {
    let mut open = group_opening();
    open.symbols = 2;
    open.trees = 2;
    open.block_size = 8;
    open.total = 13;
    open
}

fn data(block: u32, symbol: u32, bytes: &'static [u8]) -> Record {
    Record {
        block,
        symbol,
        bytes: Bytes::from_static(bytes),
    }
}

async fn attach(actor: Actor, mut open: Opening, path: u32, quic: bool) -> Socket {
    open.header.path += path;
    let opts = Options {
        quic,
        ..Default::default()
    };
    let (dial, accept) = hop(1, 2, quic).await;
    let mut socket = link::connect(dial, opts).await.unwrap();
    open.write(&mut socket.1, SECOND).await.unwrap();
    let (got, pair) = incoming(accept).await;
    tokio::spawn(actor.receive(got, pair, opts));
    socket
}

async fn read_answer(socket: &mut Socket, open: Opening) -> Answer {
    loop {
        let answer = timeout(3 * SECOND, Answer::read(&mut socket.0, open))
            .await
            .unwrap()
            .unwrap();
        if !matches!(answer, Answer::Here(..)) {
            return answer;
        }
    }
}

async fn put(socket: &mut Socket, record: Record) {
    record.write(&mut socket.1).await.unwrap();
    socket.1.flush().await.unwrap();
}

async fn admitted(links: &mut [Socket], open: Opening) {
    for link in links {
        assert_eq!(read_answer(link, open).await, Answer::Ready(2));
        put(link, data(u32::MAX, 0, b"\0\0\0\x02")).await;
    }
}

#[tokio::test]
async fn collector_inbox_bounds_records_by_their_size() {
    use transfer::actor::Input;

    for (symbols, size, capacity) in [
        (16, 8 << 10, 16),
        (16, 10_000, 13),
        (16, 1024, 64),
        (1, 256 << 10, 2),
    ] {
        let mut open = coded();
        open.symbols = symbols;
        open.block_size = size * open.k();
        open.total = 1 << 20;
        let actor = Actor::new(2);
        let _done = actor.register(open.key, open.total, sink()).await.unwrap();
        let (up, mut answers) = mpsc::channel(1);
        let inbox = actor.join(open, &up, SECOND).await.unwrap();
        assert_eq!(answers.recv().await, Some(Answer::Ready(2)));

        // Ready confirms Path was consumed. Fill without yielding to the collector.
        let record = Record {
            block: 0,
            symbol: 0,
            bytes: Bytes::from(vec![0; size as usize]),
        };
        for _ in 0..capacity {
            inbox.try_send(Input::Data(record.clone())).unwrap();
        }
        assert!(matches!(
            inbox.try_send(Input::Data(record)),
            Err(mpsc::error::TrySendError::Full(_))
        ));
    }
}

#[tokio::test(start_paused = true)]
async fn a_relay_keeps_a_partial_record_when_its_collector_finishes_on_another_tree() {
    let open = Opening {
        total: 8,
        ..coded()
    };
    let actor = Actor::new(2);
    let done = actor.register(open.key, open.total, sink()).await.unwrap();
    let mut other = open;
    other.header.path += 1;
    let (up, mut replies) = mpsc::channel(2);
    let inbox = actor.join(other, &up, SECOND).await.unwrap();
    assert_eq!(replies.recv().await, Some(Answer::Ready(2)));

    let ((mut read, mut write), relay) = pipe(1);
    let (branch, (mut child, mut answers)) = pipe(128);
    let next = std::future::ready(Ok(to(3, branch)));
    let node = tokio::spawn(transfer::forward(
        2,
        open,
        relay,
        next,
        Options::default(),
        Some(actor),
    ));
    Opening::read(&mut child, SECOND).await.unwrap();
    assert_eq!(
        Answer::read(&mut read, open).await.unwrap(),
        Answer::Ready(2)
    );
    Answer::Ready(3).write(&mut answers).await.unwrap();
    assert_eq!(
        Answer::read(&mut read, open).await.unwrap(),
        Answer::Ready(3)
    );
    data(u32::MAX, 0, b"\0\0\0\x02\0\0\0\x03")
        .write(&mut write)
        .await
        .unwrap();
    assert!(Record::read(&mut child, open).await.unwrap().includes(3));

    // The one-byte pipe forces the relay to read past the prefix before Done.
    let first = data(0, 0, b"abcd");
    let second = data(0, 1, b"efgh");
    write.write_all(&first.prefix()).await.unwrap();
    write.write_all(b"ab").await.unwrap();
    for record in [&first, &second] {
        inbox
            .send(transfer::actor::Input::Data(record.clone()))
            .await
            .unwrap();
    }
    done.await.unwrap().unwrap();
    assert_eq!(
        Answer::read(&mut read, open).await.unwrap(),
        Answer::Done(2)
    );
    write.write_all(b"cd").await.unwrap();
    second.write(&mut write).await.unwrap();
    assert_eq!(Record::read(&mut child, open).await.unwrap(), first);
    assert_eq!(Record::read(&mut child, open).await.unwrap(), second);
    Answer::Done(3).write(&mut answers).await.unwrap();
    assert_eq!(
        Answer::read(&mut read, open).await.unwrap(),
        Answer::Done(3)
    );
    write.shutdown().await.unwrap();
    node.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn with_several_trees_answers_before_the_first_record_keep_the_branch() {
    let open = coded();
    for receivers in [2, 400] {
        let last = receivers + 1;
        let (hop, (mut read, mut write)) = pipe(1 << 20);
        let (parent, mut answers) = mpsc::channel(2 * transfer::MAX_RECEIVERS + 16);
        let next = vec![(peer(2), hop)];
        let mut tree = transfer::Tree::new(open, next, Options::default(), Some(parent));
        Opening::read(&mut read, SECOND).await.unwrap();
        let missing = |node, round| Answer::Missing(node, round, vec![(0, 1)]);
        for stray in [missing(900, 1), Answer::Done(900)] {
            stray.write(&mut write).await.unwrap();
            tree.answer(|_| true).await.unwrap();
        }
        let mut early = vec![Answer::Ready(last)];
        early.extend((1..=4).map(|round| missing(last, round)));
        for node in 2..last {
            early.extend([Answer::Ready(node), missing(node, 1), Answer::Done(node)]);
        }
        for answer in early {
            answer.write(&mut write).await.unwrap();
            tree.answer(|_| true).await.unwrap();
            assert_eq!(answers.try_recv(), Ok(answer));
        }
        tree.start(open);
        let list = Record::read(&mut read, open).await.unwrap();
        assert!(list.includes(last) && !list.includes(2));
        // The first marker starts a new count for the answers that follow it.
        tree.send(data(u32::MAX, 1, b"")).await.unwrap();
        missing(last, 5).write(&mut write).await.unwrap();
        tree.answer(|_| true).await.unwrap();
        assert_eq!(answers.try_recv(), Ok(missing(last, 5)));
    }
}

#[tokio::test]
async fn a_receiver_done_before_the_list_is_never_reported_lost() {
    let open = coded();
    for quic in [false, true] {
        let opts = Options {
            quic,
            ..Default::default()
        };
        let (first, a) = hop(1, 2, quic).await;
        let (second, b) = hop(2, 3, quic).await;
        let (third, leaf) = hop(3, 4, quic).await;
        let mut up = link::connect(first, opts).await.unwrap();
        open.write(&mut up.1, SECOND).await.unwrap();
        for (node, socket, next) in [(2, a, to(3, second)), (3, b, to(4, third))] {
            tokio::spawn(async move {
                let (open, socket) = incoming(socket).await;
                let next = transfer::dial(next, opts);
                transfer::forward(node, open, socket, next, opts, None).await
            });
        }
        let (_, (_read, mut write)) = incoming(leaf).await;
        for answer in [Answer::Ready(4), Answer::Done(4)] {
            answer.write(&mut write).await.unwrap();
            write.flush().await.unwrap();
            assert_eq!(Answer::read(&mut up.0, open).await.unwrap(), answer);
        }
        // The source named the receiver before its last answer arrived.
        put(&mut up, data(u32::MAX, 0, b"\0\0\0\x04")).await;
        let end = timeout(3 * SECOND, Answer::read(&mut up.0, open)).await;
        assert!(end.unwrap().is_err());
    }
}

#[tokio::test]
async fn one_registration_joins_two_trees_and_answers_the_first_mark_on_both() {
    for quic in [false, true] {
        let open = coded();
        let actor = Actor::new(2);
        let (sink, mut bytes) = duplex(15);
        let done = actor.register(open.key, open.total, sink).await.unwrap();
        let mut streams = [
            attach(actor.clone(), open, 3, quic).await,
            attach(actor, open, 7, quic).await,
        ];
        admitted(&mut streams, open).await;
        put(&mut streams[0], data(1, 0, b"ijkl")).await;
        put(&mut streams[0], data(1, 0, b"ijkl")).await;
        put(&mut streams[0], data(u32::MAX, 1, b"")).await;
        for stream in &mut streams {
            assert_eq!(
                read_answer(stream, open).await,
                Answer::Missing(2, 1, vec![(0, 2), (1, 1)])
            );
        }
        put(&mut streams[1], data(u32::MAX, 1, b"")).await;
        put(&mut streams[1], data(1, 1, b"m\0\0\0")).await;
        put(&mut streams[0], data(0, 1, b"efgh")).await;
        put(&mut streams[1], data(0, 0, b"abcd")).await;
        for stream in &mut streams {
            assert_eq!(read_answer(stream, open).await, Answer::Done(2));
        }
        assert_eq!(done.await.unwrap().unwrap(), open.header.label);
        let mut result = vec![];
        bytes.read_to_end(&mut result).await.unwrap();
        assert_eq!(result, b"abcdefghijklm");
    }
}

#[tokio::test]
async fn a_conflicting_opening_cannot_replace_the_active_receiver() {
    let open = coded();
    let actor = Actor::new(2);
    let done = actor.register(open.key, open.total, sink()).await.unwrap();
    let mut first = attach(actor.clone(), open, 0, false).await;
    admitted(std::slice::from_mut(&mut first), open).await;
    for (i, bad) in [
        open,
        Opening { total: 15, ..open },
        Opening {
            block_size: 7,
            ..open
        },
        Opening { symbols: 3, ..open },
        Opening { trees: 3, ..open },
    ]
    .into_iter()
    .enumerate()
    {
        let mut other = attach(actor.clone(), bad, i as u32, false).await;
        assert!(
            timeout(SECOND, Answer::read(&mut other.0, bad))
                .await
                .unwrap()
                .is_err()
        );
    }
    put(&mut first, data(0, 0, b"abcd")).await;
    put(&mut first, data(0, 1, b"efgh")).await;
    put(&mut first, data(1, 0, b"ijkl")).await;
    put(&mut first, data(1, 1, b"m\0\0\0")).await;
    assert_eq!(read_answer(&mut first, open).await, Answer::Done(2));
    assert!(done.await.unwrap().is_ok());
}

#[tokio::test]
async fn a_late_opening_joins_the_current_round_after_a_missing_reply() {
    for quic in [false, true] {
        let open = coded();
        let actor = Actor::new(2);
        let done = actor.register(open.key, open.total, sink()).await.unwrap();
        let mut first = attach(actor.clone(), open, 0, quic).await;
        admitted(std::slice::from_mut(&mut first), open).await;
        put(&mut first, data(u32::MAX, 1, b"")).await;
        let missing = Answer::Missing(2, 1, vec![(0, 2), (1, 2)]);
        assert_eq!(read_answer(&mut first, open).await, missing);
        let mut late = attach(actor.clone(), open, 1, quic).await;
        admitted(std::slice::from_mut(&mut late), open).await;
        drop(first);
        put(&mut late, data(u32::MAX, 1, b"")).await;
        assert_eq!(read_answer(&mut late, open).await, missing);
        put(&mut late, data(0, 0, b"abcd")).await;
        put(&mut late, data(0, 1, b"efgh")).await;
        put(&mut late, data(1, 0, b"ijkl")).await;
        put(&mut late, data(1, 1, b"m\0\0\0")).await;
        assert_eq!(read_answer(&mut late, open).await, Answer::Done(2));
        assert!(done.await.unwrap().is_ok());
    }
}

#[tokio::test(start_paused = true)]
async fn a_tree_that_opens_after_the_only_joined_one_died_completes_the_transfer() {
    use transfer::actor::Input;

    let open = coded();
    let actor = Actor::new(2);
    let (sink, mut file) = duplex(13);
    let mut done = actor.register(open.key, open.total, sink).await.unwrap();
    let (up, mut answers) = mpsc::channel(4);
    let inbox = actor.join(open, &up, SECOND).await.unwrap();
    assert_eq!(answers.recv().await, Some(Answer::Ready(2)));
    let admitted = Input::Admitted(inbox.clone());
    inbox.send(admitted).await.unwrap();
    for record in [data(0, 0, b"abcd"), data(0, 1, b"efgh")] {
        inbox.send(Input::Data(record)).await.unwrap();
    }
    drop((inbox, up));
    // The paused clock moves only once the collector has seen its last path end.
    assert!(timeout(SECOND / 2, &mut done).await.is_err());

    let mut late = open;
    late.header.path += 1;
    let (up, mut answers) = mpsc::channel(4);
    let inbox = actor.join(late, &up, SECOND).await.unwrap();
    let ready = timeout(SECOND, answers.recv()).await.unwrap();
    assert_eq!(ready, Some(Answer::Ready(2)));
    for record in [data(1, 0, b"ijkl"), data(1, 1, b"m\0\0\0")] {
        inbox.send(Input::Data(record)).await.unwrap();
    }
    assert_eq!(answers.recv().await, Some(Answer::Done(2)));
    assert_eq!(done.await.unwrap().unwrap(), open.header.label);
    let mut result = vec![];
    file.read_to_end(&mut result).await.unwrap();
    assert_eq!(result, b"abcdefghijklm");
}

#[tokio::test(start_paused = true)]
async fn a_receiver_without_a_path_waits_only_for_trees_that_have_not_opened() {
    use transfer::actor::Input;

    let none = Duration::ZERO;
    for (joined, lived, wait) in [
        (1, none, SECOND),
        (1, SECOND / 4, SECOND * 3 / 4),
        (1, 2 * SECOND, none),
        (2, none, none),
    ] {
        let open = coded();
        let actor = Actor::new(2);
        let done = actor.register(open.key, open.total, sink()).await.unwrap();
        let (up, _answers) = mpsc::channel(4);
        let mut paths = vec![];
        for path in 0..joined {
            let mut open = open;
            open.header.path += path;
            paths.push(actor.join(open, &up, SECOND).await.unwrap());
        }
        let admitted = Input::Admitted(paths[0].clone());
        paths[0].send(admitted).await.unwrap();
        let record = Input::Data(data(0, 0, b"abcd"));
        paths[0].send(record).await.unwrap();
        tokio::time::sleep(lived).await;
        let start = Instant::now();
        drop(paths);
        assert!(done.await.is_err());
        // Timers have a resolution of a millisecond.
        let waited = start.elapsed();
        assert!(waited.abs_diff(wait) < SECOND / 100, "{waited:?}");
    }
}

#[tokio::test]
async fn a_singular_set_of_k_symbols_needs_one_more() {
    use crate::node::transfer::fec::{BlockParams, Decoder, Encoder};
    let params = BlockParams::new(2, 4);
    let encoder = Encoder::from_block(params, b"abcdefgh").unwrap();
    let decoder = Decoder::from_block(params);
    let singular = (2..4096)
        .find(|&id| {
            let known = decoder.source_symbol(0, b"abcd".to_vec());
            let repair = decoder.coded_symbol(id, encoder.coded_symbol(id).unwrap());
            decoder.decode(&[known, repair]).is_err()
        })
        .expect("a dependent repair");
    for quic in [false, true] {
        let open = Opening {
            total: 8,
            ..coded()
        };
        let actor = Actor::new(2);
        let (sink, mut bytes) = duplex(8);
        let done = actor.register(open.key, open.total, sink).await.unwrap();
        let mut stream = attach(actor, open, 0, quic).await;
        admitted(std::slice::from_mut(&mut stream), open).await;
        put(&mut stream, data(0, 0, b"abcd")).await;
        put(
            &mut stream,
            Record {
                block: 0,
                symbol: singular,
                bytes: encoder.coded_symbol(singular).unwrap().into(),
            },
        )
        .await;
        put(&mut stream, data(u32::MAX, 1, b"")).await;
        assert_eq!(
            read_answer(&mut stream, open).await,
            Answer::Missing(2, 1, vec![(0, 1)])
        );
        put(
            &mut stream,
            Record {
                block: 0,
                symbol: singular + 1,
                bytes: encoder.coded_symbol(singular + 1).unwrap().into(),
            },
        )
        .await;
        assert_eq!(read_answer(&mut stream, open).await, Answer::Done(2));
        assert!(done.await.unwrap().is_ok());
        let mut result = vec![];
        bytes.read_to_end(&mut result).await.unwrap();
        assert_eq!(result, b"abcdefgh");
    }
}

#[tokio::test]
async fn dropping_unadmitted_trees_restores_exactly_one_registration() {
    for quic in [false, true] {
        let mut open = coded();
        let actor = Actor::new(2);
        let done = actor.register(open.key, open.total, sink()).await.unwrap();
        let mut one = attach(actor.clone(), open, 0, quic).await;
        let mut two = attach(actor.clone(), open, 1, quic).await;
        assert_eq!(read_answer(&mut one, open).await, Answer::Ready(2));
        assert_eq!(read_answer(&mut two, open).await, Answer::Ready(2));
        drop((one, two));
        open.header.label += 1;
        let mut next = attach(actor.clone(), open, 1, quic).await;
        admitted(std::slice::from_mut(&mut next), open).await;
        put(&mut next, data(0, 0, b"abcd")).await;
        put(&mut next, data(0, 1, b"efgh")).await;
        put(&mut next, data(1, 0, b"ijkl")).await;
        put(&mut next, data(1, 1, b"m\0\0\0")).await;
        assert_eq!(read_answer(&mut next, open).await, Answer::Done(2));
        assert_eq!(done.await.unwrap().unwrap(), open.header.label);
    }
}

use crate::node::transfer::source::BlockSource;

#[tokio::test]
async fn disjoint_surviving_trees_repair_each_others_gaps() {
    for quic in [false, true] {
        let opts = Options {
            quic,
            ready: SECOND,
            queue_records: Some(1),
            ..Default::default()
        };
        let mut open = group_opening();
        open.symbols = 8;
        open.trees = 2;
        let src = Bytes::from_iter((0..open.total).map(|n| n.wrapping_mul(13) as u8));
        let mut routes = vec![];
        let mut receivers = JoinSet::new();
        for node in [2, 3] {
            let (link, accept) = hop(1, node, quic).await;
            open.header.path += 1;
            routes.push((open, to(node as u32, link)));
            receivers.spawn(async move {
                let (got, socket) = incoming(accept).await;
                let actor = Actor::new(node as u32);
                let (sink, mut bytes) = duplex(open.total as usize);
                let done = actor.register(got.key, 0, sink).await.unwrap();
                let read = tokio::spawn(actor.receive(got, socket, opts));
                assert_eq!(done.await.unwrap().unwrap(), open.header.label);
                let mut result = vec![];
                bytes.read_to_end(&mut result).await.unwrap();
                let _ = read.await.unwrap();
                result
            });
        }
        let data = BlockSource::new(src.clone(), open.total);
        let send = transfer::striped::send(
            routes,
            &[2, 3],
            opts,
            data,
            &[],
            None,
            std::future::pending::<()>(),
        );
        assert_eq!(
            timeout(8 * SECOND, send).await.unwrap().unwrap(),
            outcome(&[2, 3], &[])
        );
        for result in receivers.join_all().await {
            assert_eq!(result, src);
        }
    }
}

#[tokio::test]
async fn a_slow_tree_gets_the_round_marker_without_holding_up_repairs() {
    for quic in [false, true] {
        let opts = Options {
            quic,
            ready: 3 * SECOND,
            ..Default::default()
        };
        let open = coded();
        let (a, first) = hop(1, 2, quic).await;
        let (b, late) = hop(1, 3, quic).await;
        let mut second = open;
        second.header.path += 1;
        let routes = vec![(open, to(2, a)), (second, to(3, b))];
        let data = BlockSource::new(Bytes::from_static(b"abcdefghijklm"), open.total);
        let send = tokio::spawn(transfer::striped::send(
            routes,
            &[2],
            opts,
            data,
            &[],
            None,
            std::future::pending::<()>(),
        ));
        let (_, mut fast) = incoming(first).await;
        let (_, mut slow) = incoming(late).await;
        Answer::Ready(2).write(&mut fast.1).await.unwrap();
        fast.1.flush().await.unwrap();
        assert!(Record::read(&mut fast.0, open).await.unwrap().includes(2));
        for b in 0..2 {
            for s in 0..2 {
                let r = Record::read(&mut fast.0, open).await.unwrap();
                assert_eq!((r.block, r.symbol), (b, s));
            }
        }
        assert_eq!(Record::read(&mut fast.0, open).await.unwrap(), data_mark(1));
        Answer::Ready(2).write(&mut slow.1).await.unwrap();
        slow.1.flush().await.unwrap();
        assert!(Record::read(&mut slow.0, open).await.unwrap().includes(2));
        assert_eq!(Record::read(&mut slow.0, open).await.unwrap(), data_mark(1));
        for i in 1..=2 {
            Answer::Missing(2, i, vec![(0, 1)])
                .write(&mut fast.1)
                .await
                .unwrap();
            fast.1.flush().await.unwrap();
            let (x, y) = tokio::join!(
                Record::read(&mut fast.0, open),
                Record::read(&mut slow.0, open)
            );
            let (x, y) = (x.unwrap(), y.unwrap());
            let (repair, mark, tail) = if x.block == 0 {
                (x, y, &mut fast.0)
            } else {
                (y, x, &mut slow.0)
            };
            assert_eq!((repair.block, repair.symbol), (0, i + 1));
            assert_eq!(mark, data_mark(i + 1));
            assert_eq!(Record::read(tail, open).await.unwrap(), data_mark(i + 1));
        }
        Answer::Done(2).write(&mut slow.1).await.unwrap();
        slow.1.flush().await.unwrap();
        assert_eq!(send.await.unwrap().unwrap(), outcome(&[2], &[]));
    }
}

fn data_mark(symbol: u32) -> Record {
    data(u32::MAX, symbol, b"")
}

#[tokio::test]
async fn each_extra_queue_slot_on_a_stalled_tree_costs_one_more_repair() {
    for quic in [false, true] {
        for depth in [1, 4, 8] {
            timeout(5 * SECOND, repairs_behind_stalled_writer(quic, depth))
                .await
                .unwrap();
        }
    }
}

async fn repairs_behind_stalled_writer(quic: bool, depth: usize) {
    let opts = Options {
        quic,
        queue_records: Some(depth),
        ..Default::default()
    };
    let mut open = coded();
    open.symbols = 16;
    open.total = 1024;
    open.block_size = 1024;
    let (a, first) = hop(1, 2, quic).await;
    let (b, second) = hop(1, 3, quic).await;
    let (grants, mut pending) = mpsc::channel(1);
    let mut slow = peer(2);
    slow.rate = Some(grants);
    let mut other = open;
    other.header.path += 1;
    let routes = vec![(open, vec![(slow, a)]), (other, to(3, b))];
    let data = BlockSource::new(Bytes::from(vec![42; open.total as usize]), open.total);
    let mut send = Box::pin(transfer::striped::send(
        routes,
        &[2],
        opts,
        data,
        &[],
        None,
        std::future::pending::<()>(),
    ));
    let (_slow, mut fast, _grant) = tokio::select! {
        result = &mut send => panic!("sender ended before the first grant: {result:?}"),
        ready = async {
            let (_, mut slow) = incoming(first).await;
            let (_, fast) = incoming(second).await;
            Answer::Ready(2).write(&mut slow.1).await.unwrap();
            slow.1.flush().await.unwrap();
            (slow, fast, pending.recv().await.unwrap())
        } => ready,
    };
    // The writer owns the first symbol. Drive the sender until it fills the
    // slots just freed by the roster and that symbol before admitting tree two.
    assert!(futures_util::poll!(&mut send).is_pending());
    let send = tokio::spawn(send);
    Answer::Ready(2).write(&mut fast.1).await.unwrap();
    fast.1.flush().await.unwrap();
    assert!(Record::read(&mut fast.0, open).await.unwrap().includes(2));
    let missing = depth as u32 + 1;
    for symbol in missing..open.k() {
        let r = Record::read(&mut fast.0, open).await.unwrap();
        assert_eq!((r.block, r.symbol), (0, symbol));
    }
    assert_eq!(Record::read(&mut fast.0, open).await.unwrap(), data_mark(1));
    Answer::Missing(2, 1, vec![(0, missing)])
        .write(&mut fast.1)
        .await
        .unwrap();
    fast.1.flush().await.unwrap();
    for symbol in open.k()..open.k() + missing {
        let r = Record::read(&mut fast.0, open).await.unwrap();
        assert_eq!((r.block, r.symbol), (0, symbol));
    }
    assert_eq!(Record::read(&mut fast.0, open).await.unwrap(), data_mark(2));
    Answer::Done(2).write(&mut fast.1).await.unwrap();
    fast.1.flush().await.unwrap();
    assert_eq!(send.await.unwrap().unwrap(), outcome(&[2], &[]));
}
mod replies;
mod topologies;
mod writer;

#[tokio::test]
async fn losing_a_cloudcast_stripe_releases_the_failed_receivers_other_branches() {
    for quic in [false, true] {
        timeout(4 * SECOND, cloudcast_loss(quic)).await.unwrap();
    }
}

async fn cloudcast_loss(quic: bool) {
    let opts = Options {
        quic,
        queue_records: Some(1),
        ..Default::default()
    };
    let mut open = group_opening();
    open.trees = 2;
    open.total = 47;
    open.block_size = 4;
    let mut second = open;
    second.header.path += 1;
    let (a, in_a) = hop(1, 2, quic).await;
    let (b, in_b) = hop(1, 2, quic).await;
    let (c, in_c) = hop(1, 3, quic).await;
    let (d, in_d) = hop(1, 3, quic).await;
    let (grants, mut pending) = mpsc::channel(1);
    let mut slow = peer(3);
    slow.rate = Some(grants);
    let routes = vec![
        (open, vec![(peer(2), a), (slow, c)]),
        (second, vec![(peer(2), b), (peer(3), d)]),
    ];
    let payload = Bytes::from_iter(0..47u8);
    let data = BlockSource::new(payload.clone(), open.total);
    let send = tokio::spawn(transfer::striped::send(
        routes,
        &[2, 3],
        opts,
        data,
        &[0, 1],
        None,
        std::future::pending::<()>(),
    ));
    let mut paths = [
        incoming(in_a).await.1,
        incoming(in_b).await.1,
        incoming(in_c).await.1,
        incoming(in_d).await.1,
    ];
    for (path, node) in paths.iter_mut().zip([2, 2, 3, 3]) {
        Answer::Ready(node).write(&mut path.1).await.unwrap();
        path.1.flush().await.unwrap();
    }
    for (path, node) in paths.iter_mut().zip([2, 2, 3, 3]) {
        assert!(
            Record::read(&mut path.0, open)
                .await
                .unwrap()
                .includes(node)
        );
    }
    // Node 3 has stopped reading stripe 0 and just lost stripe 1.
    // Giving it more bandwidth must not be necessary for node 2.
    let (_, mut grant) = pending.recv().await.unwrap();
    assert_eq!(Record::read(&mut paths[3].0, open).await.unwrap().block, 1);
    Answer::Lost(3).write(&mut paths[3].1).await.unwrap();
    paths[3].1.flush().await.unwrap();
    grant.closed().await;
    let mut bytes = Vec::new();
    for block in 0..open.blocks() {
        let r = Record::read(&mut paths[block as usize % 2].0, open)
            .await
            .unwrap();
        assert_eq!((r.block, r.symbol), (block, 0));
        bytes.extend_from_slice(&r.bytes);
    }
    assert_eq!(bytes, payload);
    Answer::Done(2).write(&mut paths[0].1).await.unwrap();
    paths[0].1.flush().await.unwrap();
    assert_eq!(send.await.unwrap().unwrap(), outcome(&[2], &[3]));
}
