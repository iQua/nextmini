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

#[tokio::test]
async fn a_singular_set_of_k_symbols_needs_one_more() {
    use crate::node::session::fec::{BlockParams, Decoder, Encoder};
    let params = BlockParams::new(2, 4, 0);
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
