use super::*;

#[tokio::test(start_paused = true)]
async fn a_false_here_or_a_failed_write_ends_only_its_own_hop_at_once() {
    let mut open = group_opening();
    open.trees = 37;
    assert!(open.total > open.flight(link::FLIGHT));
    let opts = Options {
        quic: true,
        ..Default::default()
    };
    let (one, mut lies) = pipe(1 << 20);
    let (two, mut good) = pipe(1024);
    let (three, (_, _write)) = pipe(1024); // The third stops reading.
    let next = [(peer(2), one), (peer(3), two), (peer(4), three)];
    let mut tree = transfer::Tree::new(open, next.into(), opts, None);
    tree.ready.extend([(2, 0), (3, 1), (4, 2)]);
    tree.start(open);
    let lie = Answer::Here(2, open.total);
    lie.write(&mut lies.1).await.unwrap();
    let actor = Actor::new(3);
    let _done = actor.register(open.key, open.total, sink()).await.unwrap();
    let got = Opening::read(&mut good.0, SECOND).await.unwrap();
    tokio::spawn(actor.receive(got, good, opts));
    let start = Instant::now();
    for (block, bytes) in (0..).zip(synthetic(open)) {
        let mut record = data(block, 0, b"");
        record.bytes = bytes;
        tree.send(record).await.unwrap();
    }
    tree.finish().await.unwrap();
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(tree.done, BTreeSet::from([3]));
}

async fn narrow() -> (Socket, Socket) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let parent = TcpStream::connect(listener.local_addr().unwrap());
    let (parent, child) = (parent.await.unwrap(), listener.accept().await.unwrap().0);
    let (small, large) = (
        socket2::SockRef::from(&parent),
        socket2::SockRef::from(&child),
    );
    small.set_recv_buffer_size(1 << 15).unwrap();
    large.set_send_buffer_size(1 << 18).unwrap();
    link::arm(&child).unwrap();
    (link::tcp(parent), link::tcp(child))
}

/// The parent's small window keeps the final answer in the child's kernel,
/// behind a report that the parent has not read, while more repairs arrive.
#[tokio::test]
async fn a_leaf_and_a_relay_deliver_their_final_answer_while_repairs_still_arrive() {
    for relay in [false, true] {
        let mut open = coded();
        open.total = 8 << 14;
        let opts = Options::default();
        let (mut parent, child) = narrow().await;
        let actor = Actor::new(2);
        let done = actor.register(open.key, open.total, sink()).await.unwrap();
        let node = if relay {
            let (next, mut leaf) = pipe(1 << 18);
            let next = std::future::ready(Ok(to(2, next)));
            tokio::spawn(async move {
                let open = Opening::read(&mut leaf.0, SECOND).await.unwrap();
                actor.receive(open, leaf, opts).await
            });
            tokio::spawn(transfer::forward(3, open, child, next, opts, None))
        } else {
            tokio::spawn(actor.receive(open, child, opts))
        };
        admitted(std::slice::from_mut(&mut parent), open).await;
        put(&mut parent, data_mark(1)).await;
        for i in 0..2 * open.blocks() {
            put(&mut parent, data(i / 2, i % 2, b"abcd")).await;
        }
        done.await.unwrap().unwrap(); // Before any answer has been read.
        // More than the sockets hold, so the child reads them or is gone.
        let repair = [&data(0, 2, b"more").prefix()[..], b"more"].concat();
        let _ = parent.1.write_all(&repair.repeat(1 << 20)).await;
        let missing = Answer::Missing(2, 1, (0..open.blocks()).map(|b| (b, 2)).collect());
        assert_eq!(read_answer(&mut parent, open).await, missing);
        assert_eq!(read_answer(&mut parent, open).await, Answer::Done(2));
        parent.1.shutdown().await.unwrap();
        timeout(SECOND, node).await.unwrap().unwrap().unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_parent_that_never_ends_the_stream_holds_a_finished_receiver_only_until_silence() {
    let mut open = coded();
    open.total = 8;
    let actor = Actor::new(2);
    let done = actor.register(open.key, open.total, sink()).await.unwrap();
    let ((mut read, mut write), child) = pipe(128);
    let start = Instant::now();
    let node = tokio::spawn(actor.receive(open, child, Options::default()));
    for (block, symbol) in [(u32::MAX, 0), (0, 0), (0, 1), (0, 2)] {
        let record = data(block, symbol, b"\0\0\0\x02");
        record.write(&mut write).await.unwrap();
    }
    done.await.unwrap().unwrap();
    for answer in [Answer::Ready(2), Answer::Done(2)] {
        assert_eq!(Answer::read(&mut read, open).await.unwrap(), answer);
    }
    assert_eq!(start.elapsed(), Duration::ZERO);
    node.await.unwrap().unwrap();
    assert_eq!(start.elapsed(), Options::default().silence);
}

#[tokio::test]
async fn an_early_done_reaches_the_parent_after_its_child_closed_before_the_list() {
    let mut open = coded();
    open.total = 8 << 14;
    let (mut parent, child) = narrow().await;
    let (next, mut leaf) = pipe(1 << 18);
    let next = std::future::ready(Ok(to(2, next)));
    let node = transfer::forward(3, open, child, next, Options::default(), None);
    let node = tokio::spawn(node);
    let missing = || Answer::Missing(2, 1, (0..open.blocks()).map(|b| (b, 2)).collect());
    for answer in [Answer::Ready(2), missing(), Answer::Done(2)] {
        answer.write(&mut leaf.1).await.unwrap();
    }
    leaf.1.shutdown().await.unwrap();
    // The relay has given up the branch once its side of the pipe is closed.
    leaf.0.read_to_end(&mut vec![]).await.unwrap();
    let _ = parent
        .1
        .write_all(&data(u32::MAX, 0, b"\0\0\0\x02").prefix())
        .await;
    for answer in [Answer::Ready(2), missing(), Answer::Done(2)] {
        assert_eq!(read_answer(&mut parent, open).await, answer);
    }
    parent.1.shutdown().await.unwrap();
    timeout(SECOND, node).await.unwrap().unwrap().unwrap();
}

/// A stranger can name another receiver, or this node without a registration.
#[tokio::test(start_paused = true)]
async fn a_stream_without_a_final_answer_ends_at_once_and_frees_its_socket() {
    let open = coded();
    for names in [b"\0\0\0\x03", b"\0\0\0\x02"] {
        let ((mut read, mut write), child) = pipe(128);
        let start = Instant::now();
        let node = tokio::spawn(Actor::new(2).receive(open, child, Options::default()));
        for record in [data(u32::MAX, 0, names), data(0, 0, b"more")] {
            let _ = record.write(&mut write).await;
        }
        node.await.unwrap().unwrap();
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert!(write.write_u8(0).await.is_err());
        assert!(read.read_u8().await.is_err());
    }
}

#[tokio::test]
async fn a_burst_of_missing_answers_does_not_stop_a_relay_or_its_other_receiver() {
    let mut open = group_opening();
    open.symbols = 8;
    let opts = Options::default();
    let src = Bytes::from_iter((0..open.total).map(|n| (n % 251) as u8));
    let blocks = BlockSource::new(src.clone(), open.total);
    let (link, accept) = hop(1, 2, false).await;
    let (routes, stop) = (vec![(open, to(2, link))], std::future::pending::<()>());
    let send = transfer::striped::send(routes, &[3, 4], opts, blocks, &[], None, stop);
    let send = tokio::spawn(send);
    let (got, (read, mut up)) = incoming(accept).await;
    let (answers, mut held) = duplex(64);
    let (three, mut leaf) = pipe(1024);
    let (four, (mut input, mut hostile)) = pipe(1024);
    let next = std::future::ready(Ok(vec![(peer(3), three), (peer(4), four)]));
    tokio::spawn(transfer::forward(2, got, (read, answers), next, opts, None));
    let (actor, (sink, mut file)) = (Actor::new(3), duplex(1024));
    let done = actor.register(open.key, open.total, sink).await.unwrap();
    let got = Opening::read(&mut leaf.0, SECOND).await.unwrap();
    tokio::spawn(actor.receive(got, leaf, opts));
    Answer::Ready(4).write(&mut hostile).await.unwrap();
    // Pass on the two Ready answers and nothing else until the burst is over.
    let mut ready = (&mut held).take(26);
    tokio::io::copy(&mut ready, &mut up).await.unwrap();
    Opening::read(&mut input, SECOND).await.unwrap();
    assert!(Record::read(&mut input, open).await.unwrap().includes(4));
    for _ in 0..5000 {
        let missing = Answer::Missing(4, 1, vec![]);
        missing.write(&mut hostile).await.unwrap();
    }
    Answer::Lost(4).write(&mut hostile).await.unwrap();
    tokio::spawn(async move {
        tokio::io::copy(&mut held, &mut up).await.unwrap();
        up.shutdown().await
    });
    let mut bytes = vec![];
    file.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes, src);
    assert!(done.await.unwrap().is_ok());
    assert_eq!(send.await.unwrap().unwrap(), outcome(&[3], &[4]));
}

#[tokio::test(start_paused = true)]
async fn a_relay_passes_on_four_missing_answers_per_marker_while_there_is_room() {
    let (link, (_read, mut write)) = pipe(1024);
    let (parent, mut up) = mpsc::channel(24);
    let (to, tx) = (to(2, link), Some(parent.clone()));
    let mut tree = transfer::Tree::new(coded(), to, Options::default(), tx);
    tree.ready.insert(2, 0);
    tree.start(coded());
    for (used, passed) in [(0, 4), (0, 4), (7, 0)] {
        (0..used).for_each(|_| parent.try_send(Answer::Here(3, 0)).unwrap());
        for _ in 0..6 {
            let answer = Answer::Missing(2, 1, vec![]);
            answer.write(&mut write).await.unwrap();
            tree.answer(|_| true).await.unwrap();
        }
        assert_eq!(up.len(), used + passed);
        while up.try_recv().is_ok() {}
        tree.send(data_mark(1)).await.unwrap();
    }
}
