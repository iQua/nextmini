use std::collections::BTreeSet;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, duplex, sink};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};

use super::super::actor::Actor;
use super::super::{Options, Outcome, Peer, synthetic};
use super::{Answer, Opening, Record, SECOND, opening, peer};

type Pair = (DuplexStream, DuplexStream);
type Socket = (OwnedReadHalf, OwnedWriteHalf);

async fn source<R, W>(
    open: Opening,
    receivers: &[u32],
    next: Vec<(Peer, (R, W))>,
    opts: Options,
    data: impl Iterator<Item = bytes::Bytes>,
) -> io::Result<Outcome>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: link::Output,
{
    transfer::source(
        open,
        receivers,
        next,
        opts,
        data,
        std::future::pending::<()>(),
    )
    .await
}

fn pipe(cap: usize) -> (Pair, Pair) {
    let (down, read) = duplex(cap);
    let (up, answers) = duplex(cap);
    ((answers, down), (read, up))
}

async fn tcp() -> (Socket, Socket) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let (client, server) = tokio::join!(
        TcpStream::connect(listener.local_addr().unwrap()),
        listener.accept()
    );
    let (client, server) = (client.unwrap(), server.unwrap().0);
    client.set_nodelay(true).unwrap();
    server.set_nodelay(true).unwrap();
    (client.into_split(), server.into_split())
}

fn outcome(done: &[u32], lost: &[u32]) -> Outcome {
    Outcome {
        done: BTreeSet::from_iter(done.iter().copied()),
        lost: BTreeSet::from_iter(lost.iter().copied()),
    }
}

use crate::node::config::{test_identity, test_signer};
use crate::node::network::{flow_stream, quic};
use crate::node::transfer::{self, Link, link};
use tokio::task::JoinHandle;

impl link::Output for DuplexStream {}
impl link::Output for tokio::io::Sink {}
impl link::Output for OwnedWriteHalf {}
impl link::Output for tokio::io::BufWriter<DuplexStream> {}

impl Actor {
    pub(crate) async fn receive(
        self,
        open: Opening,
        socket: (impl AsyncRead + Unpin, impl link::Output),
        options: Options,
    ) -> io::Result<()> {
        let next = std::future::ready(Ok(Vec::<(Peer, link::Socket)>::new()));
        transfer::forward(self.node, open, socket, next, options, Some(self)).await
    }
}

async fn hop(from: usize, to: usize, quic: bool) -> (Link, JoinHandle<link::Socket>) {
    if !quic {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let link = Link::Tcp(listener.local_addr().unwrap().to_string());
        let accept = tokio::spawn(async move {
            let stream = listener.accept().await.unwrap().0;
            link::arm(&stream).unwrap();
            link::tcp(stream)
        });
        return (link, accept);
    }
    let ca = test_signer();
    let mut server = quic::test_server(&test_identity(&ca, to), None, transfer::limits().unwrap());
    let dial = flow_stream::dial_with(
        server.local_addr().unwrap().to_string(),
        transfer::WINDOW,
        transfer::STREAMS,
        to,
        Default::default(),
        Some(test_identity(&ca, from).into()),
    );
    let accept = tokio::spawn(async move {
        let mut conn = server.accept().await.unwrap();
        let stream = conn.accept_bidirectional_stream().await.unwrap().unwrap();
        link::quic(stream, None, tokio::runtime::Handle::current())
    });
    (Link::Quic(dial), accept)
}

// Use the same source, hop writers and receiver as controller flows, with a
// readable destination in place of the synthetic sink.
async fn transfer_bytes(quic: bool) {
    let opts = Options {
        quic,
        ..Default::default()
    };
    let open = opening((5 << 20) + 17, 8500);
    let (first, a) = hop(1, 3, quic).await;
    let (second, b) = hop(3, 4, quic).await;
    let (third, c) = hop(4, 2, quic).await;
    let forward = |id, incoming: JoinHandle<link::Socket>, next, link| async move {
        let mut socket = incoming.await.unwrap();
        let open = Opening::read(&mut socket.0, opts.handshake).await.unwrap();
        let dial = transfer::dial(vec![(peer(next), link)], opts);
        transfer::forward(id, open, socket, dial, opts, None)
            .await
            .unwrap();
    };
    let receiver = Actor::new(2);
    let (sink, mut file) = duplex(64 << 10);
    let done = receiver.register(open.key, open.total, sink).await.unwrap();
    let receive = async {
        let mut socket = c.await.unwrap();
        let last = Opening::read(&mut socket.0, opts.handshake).await.unwrap();
        assert_eq!(last.header.hops, open.header.hops - 2);
        receiver.receive(last, socket, opts).await.unwrap();
    };
    let mut data = Vec::new();
    let (result, (), (), (), count) = tokio::join!(
        transfer::send(open, vec![(peer(3), first)], opts),
        forward(3, a, 4, second),
        forward(4, b, 2, third),
        receive,
        file.read_to_end(&mut data),
    );
    assert_eq!(result.unwrap(), outcome(&[2], &[]));
    assert_eq!(done.await.unwrap().unwrap(), open.header.label);
    assert_eq!(count.unwrap() as u64, open.total);
    assert!(data.iter().all(|&byte| byte == 0xaa));
}

#[tokio::test]
async fn two_relays_deliver_every_synthetic_byte_over_tcp_and_quic() {
    for quic in [false, true] {
        timeout(15 * SECOND, transfer_bytes(quic)).await.unwrap();
    }
}

#[test]
fn quic_replies_run_on_the_incoming_connections_runtime() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let connection = runtime();
    let caller = runtime();
    connection.block_on(async {
        let opts = Options {
            quic: true,
            ..Default::default()
        };
        let (dial, accept) = hop(1, 2, true).await;
        let mut parent = link::connect(dial, opts).await.unwrap();
        opening(32, 32).write(&mut parent.1, SECOND).await.unwrap();
        let (open, (_read, write)) = incoming(accept).await;
        // Only the connection runtime is driven after the caller starts the writer.
        let up = {
            let _guard = caller.enter();
            transfer::Upstream::new(2, open, write, opts)
        };
        up.here().unwrap();
        let answer = timeout(SECOND, Answer::read(&mut parent.0, open))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(answer, Answer::Here(2, 0));
    });
}

#[tokio::test(start_paused = true)]
async fn a_quic_writer_waits_for_here_after_four_mib() {
    let opts = Options {
        quic: true,
        ..Default::default()
    };
    let open = opening(5 << 20, 1 << 20);
    let (link, (mut read, mut write)) = pipe(64 << 10);
    let task = tokio::spawn(source(open, &[2], to(2, link), opts, synthetic(open)));
    Opening::read(&mut read, SECOND).await.unwrap();
    Answer::Ready(2).write(&mut write).await.unwrap();
    for i in 0..4 {
        assert_eq!(Record::read(&mut read, open).await.unwrap().block, i);
    }
    assert!(timeout(SECOND, read.read_u8()).await.is_err());
    Answer::Here(2, 1 << 20).write(&mut write).await.unwrap();
    assert_eq!(Record::read(&mut read, open).await.unwrap().block, 4);
    Answer::Done(2).write(&mut write).await.unwrap();
    assert_eq!(task.await.unwrap().unwrap(), outcome(&[2], &[]));
}

#[tokio::test(start_paused = true)]
async fn a_full_pipe_stops_the_source_at_the_configured_depth() {
    let open = opening(600 * 1024, 1024);
    // Without a value, 64 records of this size may wait.
    for (input, depth) in [
        ("queue_records = 1", 1),
        ("queue_records = 4", 4),
        ("queue_records = 16", 16),
        ("queue_records = 256", 256),
        ("", 64),
    ] {
        let opts = Options::new(&crate::node::config::LocalConfig {
            lossless_runtime_config: toml::from_str(input).unwrap(),
            ..Default::default()
        });
        let (link, (mut read, mut write)) = pipe(256);
        let (tx, mut produced) = mpsc::unbounded_channel();
        let blocks = synthetic(open).inspect(move |b| tx.send(b.len()).unwrap());
        let sender = tokio::spawn(source(open, &[2], to(2, link), opts, blocks));
        assert_eq!(Opening::read(&mut read, SECOND).await.unwrap(), open);
        Answer::Ready(2).write(&mut write).await.unwrap();
        // The writer holds one full batch and the queue another one. The source is
        // trying to enqueue one more. With 256, the writer starts before the queue
        // is full, so its batch is smaller.
        let mut ahead = 0;
        while let Ok(size) = timeout(SECOND, produced.recv()).await {
            assert_eq!(size, Some(1024));
            ahead += 1;
        }
        let most = 2 * depth + 1;
        let least = if depth == 256 { depth + 2 } else { most };
        assert!((least..=most).contains(&ahead), "{depth}: {ahead}");
        for block in 0..open.blocks() {
            let record = Record::read(&mut read, open).await.unwrap();
            assert_eq!(record.block, block);
            assert_eq!(record.bytes.as_ref(), &[0xaa; 1024]);
        }
        Answer::Done(2).write(&mut write).await.unwrap();
        assert_eq!(sender.await.unwrap().unwrap(), outcome(&[2], &[]));
    }
}

#[test]
fn the_default_queue_depth_follows_the_wire_record_size() {
    let opts = Options::default();
    for (size, symbols, uncoded, coded) in [
        (1024, 32, 64, 64),
        (8192, 32, 64, 64),
        (8500, 32, 61, 64),
        (64 << 10, 32, 8, 64),
        (128 << 10, 16, 4, 64),
        ((128 << 10) + 1, 16, 3, 63),
        (256 << 10, 32, 2, 64),
        (4 << 20, 128, 2, 16),
    ] {
        let open = opening(1 << 30, size);
        let fec = Opening { symbols, ..open };
        assert_eq!(opts.depth(open), uncoded, "{size}");
        assert_eq!(opts.depth(fec), coded, "{size}");
        assert_eq!(opts.depth(Opening { trees: 2, ..open }), uncoded, "{size}");
        let set = Options {
            queue_records: Some(9),
            ..opts
        };
        assert_eq!(set.depth(open), 9);
        assert_eq!(set.depth(fec), 9);
        assert_eq!(set.depth(Opening { trees: 2, ..open }), 9);
    }
}

#[tokio::test(start_paused = true)]
async fn late_registration_keeps_the_same_opening_and_reports_its_number() {
    let open = opening(175, 32);
    let opts = Options::default();
    let actor = Actor::new(2);
    let (link, mut prev) = pipe(32);
    let sender = tokio::spawn(source(open, &[2], to(2, link), opts, synthetic(open)));
    let incoming = Opening::read(&mut prev.0, SECOND).await.unwrap();
    let receiver = tokio::spawn(actor.clone().receive(incoming, prev, opts));
    let (target, mut data) = duplex(256);
    // Model registration after the upstream silence limit, inside the grace period.
    tokio::time::sleep(12 * SECOND).await;
    let end = actor.register(open.key, open.total, target).await.unwrap();
    assert_eq!(sender.await.unwrap().unwrap(), outcome(&[2], &[]));
    assert_eq!(end.await.unwrap().unwrap(), open.header.label);
    receiver.await.unwrap().unwrap();
    let mut bytes = vec![];
    data.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes, vec![0xaa; 175]);
}

#[tokio::test(start_paused = true)]
async fn missing_registration_lasts_fifteen_seconds_and_releases_the_opening() {
    let open = opening(100, 20);
    let opts = Options::default();
    let actor = Actor::new(2);
    let (link, mut prev) = pipe(128);
    let start = Instant::now();
    let sender = tokio::spawn(source(open, &[2], to(2, link), opts, synthetic(open)));
    Opening::read(&mut prev.0, SECOND).await.unwrap();
    let receiver = tokio::spawn(actor.clone().receive(open, prev, opts));
    assert_eq!(sender.await.unwrap().unwrap(), outcome(&[], &[2]));
    assert_eq!(start.elapsed(), 15 * SECOND);
    assert!(receiver.await.unwrap().is_err());
    let end = actor.register(open.key, open.total, sink()).await.unwrap();
    let mut next = open;
    next.header.label += 1;
    let (link, mut prev) = pipe(256);
    let sender = tokio::spawn(source(next, &[2], to(2, link), opts, synthetic(next)));
    Opening::read(&mut prev.0, SECOND).await.unwrap();
    actor.receive(next, prev, opts).await.unwrap();
    assert_eq!(end.await.unwrap().unwrap(), next.header.label);
    assert_eq!(sender.await.unwrap().unwrap(), outcome(&[2], &[]));
}

#[tokio::test]
async fn pending_openings_are_bounded_and_closed_ones_release_their_places() {
    let actor = Actor::new(2);
    let mut pending = vec![];
    for key in 0..1024 {
        pending.push(actor.offer(key, 1).await.unwrap());
    }
    assert!(actor.offer(1024, 1).await.unwrap().await.is_err());
    drop(pending.pop());
    let last = actor.offer(1024, 1).await.unwrap();
    let _end = actor.register(1024, 1, sink()).await.unwrap();
    assert!(last.await.is_ok());
    for mut held in pending {
        assert!(matches!(
            held.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
    }
}

#[tokio::test(start_paused = true)]
async fn one_silent_hop_loses_every_receiver_it_reported_ready() {
    let open = opening(1 << 18, 1024);
    let (link, (mut read, mut write)) = pipe(128);
    let sender = tokio::spawn(source(
        open,
        &[8, 9],
        to(2, link),
        Options::default(),
        synthetic(open),
    ));
    Opening::read(&mut read, SECOND).await.unwrap();
    for node in [8, 9] {
        Answer::Ready(node).write(&mut write).await.unwrap();
    }
    let start = Instant::now();
    assert_eq!(sender.await.unwrap().unwrap(), outcome(&[], &[8, 9]));
    assert_eq!(start.elapsed(), 10 * SECOND);
    let mut bytes = vec![];
    read.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes.len(), 128);
}

fn to<T>(id: u32, link: T) -> Vec<(Peer, T)> {
    vec![(peer(id), link)]
}

async fn exchange<R, W>(from: Actor, open: Opening, peer: Peer, (link, mut prev): ((R, W), (R, W)))
where
    R: AsyncRead + Unpin + Send + 'static,
    W: link::Output,
{
    let opts = Options::default();
    let end = from.register(open.key, open.total, sink()).await.unwrap();
    let node = open.header.destination;
    let send = async {
        source(open, &[node], vec![(peer, link)], opts, synthetic(open))
            .await
            .unwrap()
    };
    let recv = async {
        let incoming = Opening::read(&mut prev.0, opts.handshake).await.unwrap();
        from.receive(incoming, prev, opts).await.unwrap();
    };
    let (result, ()) = tokio::join!(send, recv);
    assert_eq!(result, outcome(&[node], &[]));
    assert_eq!(end.await.unwrap().unwrap(), open.header.label);
}

/// Counts the reads that a stream needs while all of its bytes are there.
struct Reads<R>(R, mpsc::UnboundedSender<usize>);

impl<R: AsyncRead + Unpin> AsyncRead for Reads<R> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let before = buf.filled().len();
        let result = std::pin::Pin::new(&mut self.0).poll_read(cx, buf);
        if result.is_ready() {
            let _ = self.1.send(buf.filled().len() - before);
        }
        result
    }
}

#[tokio::test(start_paused = true)]
async fn one_read_takes_several_records_from_tcp_and_a_stopped_sink_stops_the_reads() {
    let open = opening(400 * 1024, 1024);
    let ((mut answers, mut write), child) = pipe(1 << 20);
    let (sink, mut file) = duplex(2048);
    let actor = Actor::new(2);
    let done = actor.register(open.key, open.total, sink).await.unwrap();
    let (count, mut reads) = mpsc::unbounded_channel();
    let child = (Reads(child.0, count), child.1);
    tokio::spawn(actor.receive(open, child, Options::default()));
    let ready = Answer::read(&mut answers, open).await.unwrap();
    assert_eq!(ready, Answer::Ready(2));
    let mut input = vec![];
    for (block, bytes) in (0..).zip(synthetic(open)) {
        let symbol = 0;
        let record = Record {
            block,
            symbol,
            bytes,
        };
        record.write(&mut input).await.unwrap();
    }
    write.write_all(&input).await.unwrap(); // All of it at once.
    tokio::time::sleep(SECOND).await;
    let mut taken = vec![];
    while let Ok(n) = reads.try_recv() {
        taken.push(n);
    }
    assert_eq!(taken, [transfer::READ_BUFFER]);
    let mut bytes = vec![0; open.total as usize];
    file.read_exact(&mut bytes).await.unwrap();
    assert!(bytes.iter().all(|byte| *byte == 0xaa));
    assert!(done.await.unwrap().is_ok());
    let reads = std::iter::from_fn(|| reads.try_recv().ok()).count();
    assert!(reads <= 410 * 1024 / transfer::READ_BUFFER + 2, "{reads}");
}

#[tokio::test(start_paused = true)]
async fn batches_ready_records_only_without_pacing_or_link_rate() {
    use nextmini_messages::TokenBucketSpec;
    use std::io::IoSlice;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    struct Writes(mpsc::UnboundedSender<Vec<usize>>);

    impl link::Output for Writes {}

    impl AsyncWrite for Writes {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            assert_eq!(buf.len(), 66);
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_write_vectored(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            slices: &[IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            let lengths = slices.iter().map(|s| s.len()).collect::<Vec<_>>();
            let total = lengths.iter().sum();
            self.0.send(lengths).unwrap();
            Poll::Ready(Ok(total))
        }

        fn is_write_vectored(&self) -> bool {
            true
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    let cases = [(true, false, 1), (false, true, 1), (false, false, 4)];
    for (quic, (paced, limited, records)) in [true, false]
        .into_iter()
        .flat_map(|quic| cases.map(|case| (quic, case)))
    {
        let open = opening(301, 100);
        let opts = Options {
            quic,
            ..Default::default()
        };
        let spec = TokenBucketSpec {
            rate: 1000,
            bucket_size: 1000,
        };
        let limiter = super::super::Limiter::new(spec.clone());
        let mut target = peer(2);
        target.pacing = paced.then_some(spec);
        target.rate = limited.then(|| limiter.grants.clone());
        let (send, mut writes) = mpsc::unbounded_channel();
        let (read, mut replies) = duplex(128);
        let sender = tokio::spawn(source(
            open,
            &[2],
            vec![(target, (read, Writes(send)))],
            opts,
            synthetic(open),
        ));
        Answer::Ready(2).write(&mut replies).await.unwrap();
        for expected in [12, 100, 12, 100, 12, 100, 12, 1].chunks(2 * records) {
            assert_eq!(writes.recv().await.unwrap(), expected);
        }
        Answer::Done(2).write(&mut replies).await.unwrap();
        assert!(sender.await.unwrap().unwrap().done.contains(&2));
    }
    for (paced, limited, records) in cases {
        let mut open = group_opening();
        open.total = 301;
        open.block_size = 100;
        let opts = Options {
            quic: false,
            ..Default::default()
        };
        let spec = TokenBucketSpec {
            rate: 1000,
            bucket_size: 1000,
        };
        let limiter = super::super::Limiter::new(spec.clone());
        let mut target = peer(2);
        target.pacing = paced.then_some(spec);
        target.rate = limited.then(|| limiter.grants.clone());
        let (send, mut writes) = mpsc::unbounded_channel();
        let (read, mut replies) = duplex(128);
        let mut tree = transfer::Tree::new(open, vec![(target, (read, Writes(send)))], opts, None);
        tree.ready.insert(2, 0);
        tree.start(open);
        assert_eq!(writes.recv().await.unwrap(), [12, 4]);
        for (block, bytes) in synthetic(open).enumerate() {
            tree.send(Record {
                block: block as u32,
                symbol: 0,
                bytes,
            })
            .await
            .unwrap();
        }
        for expected in [12, 100, 12, 100, 12, 100, 12, 1].chunks(2 * records) {
            assert_eq!(writes.recv().await.unwrap(), expected);
        }
        Answer::Done(2).write(&mut replies).await.unwrap();
        tree.finish().await.unwrap();
        assert!(tree.done.contains(&2));
    }
}

#[tokio::test(start_paused = true)]
async fn transfers_share_the_link_rate_and_report_each_payload_once() {
    use crate::node::controller::{
        interface::ControllerInterfaceHandle, reporter::ControllerReporterHandle,
    };
    use nextmini_messages::{DataplaneToController::Metrics, TokenBucketSpec};
    let (controller, mut reports) = ControllerInterfaceHandle::test_handle();
    let mut to = peer(2);
    let limit = super::super::Limiter::new(TokenBucketSpec {
        rate: 1000,
        bucket_size: 500,
    });
    to.rate = Some(limit.grants.clone());
    to.metrics = Some((1, ControllerReporterHandle::new(controller, 1)));
    let open = opening(1500, 750);
    let start = Instant::now();
    let send = |p| exchange(Actor::new(2), open, p, pipe(1024));
    tokio::join!(send(to.clone()), send(to));
    assert!((2500..2600).contains(&start.elapsed().as_millis()));
    assert!(!reports.is_empty(), "no metric before the final flush");
    let mut bytes = 0;
    while bytes < 3000 {
        let Metrics { metrics } = timeout(2 * SECOND, reports.recv()).await.unwrap().unwrap()
        else {
            panic!()
        };
        for m in metrics {
            assert_eq!(m.flow_id, (open.endpoints | 42).to_be_bytes());
            assert_eq!((m.local_node_id, m.remote_node_id), (1, 2));
            bytes += m.bytes;
        }
    }
    assert_eq!(bytes, 3000);
}

#[tokio::test]
async fn sixty_four_openings_each_way_can_progress_at_once_on_tcp_and_pipes() {
    for sockets in [false, true] {
        let nodes = [Actor::new(1), Actor::new(2)];
        let mut jobs = JoinSet::new();
        let start = tokio::sync::watch::channel(false);
        for key in 0..64 {
            for dst in [1, 2] {
                let mut open = opening(12345, 1024);
                open.header.source = 3 - dst;
                open.header.destination = dst;
                open.key = key;
                open.header.label = key * 2 + u64::from(dst);
                let actor = nodes[dst as usize - 1].clone();
                let mut ready = start.1.clone();
                let tcp_link = if sockets { Some(tcp().await) } else { None };
                jobs.spawn(async move {
                    ready.wait_for(|&v| v).await.unwrap();
                    if let Some(link) = tcp_link {
                        exchange(actor, open, peer(dst), link).await;
                    } else {
                        exchange(actor, open, peer(dst), pipe(73)).await;
                    }
                });
            }
        }
        start.0.send(true).unwrap();
        timeout(10 * SECOND, async {
            while let Some(result) = jobs.join_next().await {
                result.unwrap();
            }
        })
        .await
        .unwrap();
    }
}

const BLOCK: u32 = 65536;

async fn forward<R, W>(
    node: u32,
    mut prev: (R, W),
    next: Vec<(u32, (R, W))>,
    opts: Options,
) -> io::Result<()>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: link::Output,
{
    let open = Opening::read(&mut prev.0, opts.handshake).await?;
    let next = next
        .into_iter()
        .map(|(id, link)| (peer(id), link))
        .collect();
    transfer::forward(node, open, prev, std::future::ready(Ok(next)), opts, None).await
}

// Limit reads on B's incoming stream, leaving its own answer path untouched.
async fn pace(
    mut input: DuplexStream,
    mut output: DuplexStream,
    rate: u32,
    fast_start: bool,
) -> io::Result<()> {
    let start = Instant::now();
    let mut buf = [0; 8192];
    loop {
        let n = input.read(&mut buf).await?;
        if n == 0 {
            return Ok(());
        }
        let speed = if fast_start && start.elapsed() < 2 * SECOND {
            2 * BLOCK
        } else {
            rate
        };
        tokio::time::sleep(Duration::from_secs_f64(n as f64 / f64::from(speed))).await;
        output.write_all(&buf[..n]).await?;
    }
}

async fn two_relays(rate: u32, fast_start: bool, stuck: bool) {
    let opts = Options {
        queue_records: Some(1),
        ..Default::default()
    };
    let open = opening(u64::from(BLOCK) * 16 + 17, BLOCK);
    let (first, r1) = pipe(8192);
    let (second, r2) = pipe(8192);
    let (to_a, mut a) = pipe(8192);
    let (to_b, mut b) = pipe(8192);
    let first_relay = tokio::spawn(forward(3, r1, vec![(4, second)], opts));
    let last_relay = tokio::spawn(forward(4, r2, vec![(2, to_a), (5, to_b)], opts));
    let start = Instant::now();
    let sender = tokio::spawn(source(open, &[2, 5], to(3, first), opts, synthetic(open)));
    let (actor_a, actor_b) = (Actor::new(2), Actor::new(5));
    let end_a = actor_a
        .register(open.key, open.total, sink())
        .await
        .unwrap();
    let open_a = Opening::read(&mut a.0, SECOND).await.unwrap();
    let open_b = Opening::read(&mut b.0, SECOND).await.unwrap();
    let mut expected = open;
    assert!(expected.header.advance() && expected.header.advance());
    assert_eq!(open_a, expected);
    assert_eq!(open_b, expected);
    let recv_a = tokio::spawn(actor_a.receive(open_a, a, opts));
    // Two blocks fit in the file. A third write will never complete.
    let capacity = if stuck {
        2 * BLOCK as usize
    } else {
        open.total as usize
    };
    let (file, _held) = duplex(capacity);
    let end_b = actor_b.register(open.key, open.total, file).await.unwrap();
    let (writer, reader) = duplex(8192);
    let throttle = tokio::spawn(pace(b.0, writer, rate, fast_start));
    let recv_b = tokio::spawn(actor_b.receive(open_b, (reader, b.1), opts));

    let result = timeout(300 * SECOND, sender)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(start.elapsed() >= 12 * SECOND);
    assert_eq!(end_a.await.unwrap().unwrap(), open.header.label);
    recv_a.await.unwrap().unwrap();
    if stuck {
        assert_eq!(result, outcome(&[2], &[5]));
        assert!(start.elapsed() < 14 * SECOND);
        drop(end_b);
        assert!(recv_b.await.unwrap().is_err());
    } else {
        assert_eq!(result, outcome(&[2, 5], &[]));
        assert_eq!(end_b.await.unwrap().unwrap(), open.header.label);
        recv_b.await.unwrap().unwrap();
    }
    first_relay.await.unwrap().unwrap();
    last_relay.await.unwrap().unwrap();
    let _ = throttle.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn only_the_receiver_that_stops_using_records_after_two_seconds_is_lost() {
    two_relays(BLOCK, false, true).await;
}

#[tokio::test(start_paused = true)]
async fn a_receiver_reading_fifty_kilobytes_per_second_keeps_both_relays_alive() {
    two_relays(50_000, false, false).await;
}

#[tokio::test(start_paused = true)]
async fn five_kilobytes_per_second_keeps_working_while_a_queue_is_full_for_ten_seconds() {
    two_relays(5_000, false, false).await;
}

#[tokio::test(start_paused = true)]
async fn a_fast_receiver_can_slow_to_five_kilobytes_per_second() {
    two_relays(5_000, true, false).await;
}

#[tokio::test(start_paused = true)]
async fn the_opening_is_flushed_even_on_a_buffered_writer() {
    let open = opening(123, 16);
    let ((answers, write), mut prev) = pipe(512);
    let link = (answers, tokio::io::BufWriter::new(write));
    let opts = Options::default();
    let sender = tokio::spawn(source(open, &[2], to(2, link), opts, synthetic(open)));
    let actor = Actor::new(2);
    let end = actor.register(open.key, open.total, sink()).await.unwrap();
    let received = Opening::read(&mut prev.0, SECOND).await.unwrap();
    actor.receive(received, prev, opts).await.unwrap();
    assert_eq!(end.await.unwrap().unwrap(), open.header.label);
    assert_eq!(sender.await.unwrap().unwrap(), outcome(&[2], &[]));
}

#[tokio::test(start_paused = true)]
async fn a_sink_taking_one_record_in_small_writes_over_thirteen_seconds_is_alive() {
    let open = opening(u64::from(BLOCK), BLOCK);
    let (link, mut prev) = pipe(4096);
    let opts = Options::default();
    let actor = Actor::new(2);
    let (target, mut file) = duplex(5000);
    let end = actor.register(open.key, open.total, target).await.unwrap();
    let sender = tokio::spawn(source(open, &[2], to(2, link), opts, synthetic(open)));
    let incoming = Opening::read(&mut prev.0, SECOND).await.unwrap();
    let receiver = tokio::spawn(actor.receive(incoming, prev, opts));
    let mut data = [0; 5000];
    for _ in 0..13 {
        tokio::time::sleep(SECOND).await;
        file.read_exact(&mut data).await.unwrap();
        assert_eq!(data, [0xaa; 5000]);
    }
    assert_eq!(sender.await.unwrap().unwrap(), outcome(&[2], &[]));
    assert_eq!(end.await.unwrap().unwrap(), open.header.label);
    receiver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_late_ready_cannot_cut_off_a_receiver_on_the_same_hop() {
    let open = opening(100, 100);
    let opts = Options {
        ready: SECOND,
        ..Default::default()
    };
    let (link, (mut read, mut write)) = pipe(256);
    let sender = tokio::spawn(source(open, &[2, 5], to(3, link), opts, synthetic(open)));
    Opening::read(&mut read, SECOND).await.unwrap();
    Answer::Ready(2).write(&mut write).await.unwrap();
    Record::read(&mut read, open).await.unwrap();
    // The second admission was still in flight when the grace period ended.
    for reply in [Answer::Ready(5), Answer::Done(5), Answer::Done(2)] {
        reply.write(&mut write).await.unwrap();
    }
    assert_eq!(sender.await.unwrap().unwrap(), outcome(&[2], &[5]));
}

#[tokio::test]
async fn two_tcp_relays_keep_a_slow_sink_and_drop_only_the_hung_one() {
    let opts = Options {
        queue_records: Some(1),
        here: Duration::from_millis(50),
        silence: Duration::from_millis(750),
        ..Default::default()
    };
    let open = opening(16 << 20, BLOCK);
    let (first, r1) = tcp().await;
    let (second, r2) = tcp().await;
    let (to_a, mut a) = tcp().await;
    let (to_b, mut b) = tcp().await;
    for link in [&first, &second, &to_a, &to_b] {
        socket2::SockRef::from(link.1.as_ref())
            .set_send_buffer_size(BLOCK as usize)
            .unwrap();
    }
    let one = tokio::spawn(forward(3, r1, vec![(4, second)], opts));
    let two = tokio::spawn(forward(4, r2, vec![(2, to_a), (5, to_b)], opts));
    let (count, sent) = tokio::sync::watch::channel(0);
    let blocks = synthetic(open).inspect(move |b| count.send_modify(|n| *n += b.len()));
    let sender = tokio::spawn(source(open, &[2, 5], to(3, first), opts, blocks));
    let (actor_a, actor_b) = (Actor::new(2), Actor::new(5));
    let (slow, mut file) = duplex(4096);
    let (hung, mut blocked) = duplex(1);
    let end_a = actor_a.register(open.key, open.total, slow).await.unwrap();
    let end_b = actor_b.register(open.key, open.total, hung).await.unwrap();
    let open_a = Opening::read(&mut a.0, opts.handshake).await.unwrap();
    let open_b = Opening::read(&mut b.0, opts.handshake).await.unwrap();
    let recv_a = tokio::spawn(actor_a.receive(open_a, a, opts));
    let recv_b = tokio::spawn(actor_b.receive(open_b, b, opts));
    timeout(15 * SECOND, async {
        assert_eq!(blocked.read_u8().await.unwrap(), 0xaa);
        let mut rate = tokio::time::interval(opts.here);
        let mut data = [0; 4096];
        for _ in 0..32 {
            rate.tick().await;
            file.read_exact(&mut data).await.unwrap();
            assert_eq!(data, [0xaa; 4096]);
        }
        assert!((*sent.borrow() as u64) < open.total);
        let rest = tokio::io::copy(&mut file, &mut sink()).await.unwrap();
        assert_eq!(rest + 32 * 4096, open.total);
        assert_eq!(sender.await.unwrap().unwrap(), outcome(&[2], &[5]));
        assert_eq!(end_a.await.unwrap().unwrap(), open.header.label);
        drop(end_b);
        assert!(recv_b.await.unwrap().is_err());
        recv_a.await.unwrap().unwrap();
        one.await.unwrap().unwrap();
        two.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn two_unclaimed_openings_with_one_key_wait_in_arrival_order() {
    let actor = Actor::new(2);
    let a = actor.offer(7, 12).await.unwrap();
    let b = actor.offer(7, 12).await.unwrap();
    let _first = actor.register(7, 12, sink()).await.unwrap();
    assert!(timeout(SECOND, a).await.unwrap().is_ok());
    let _second = actor.register(7, 12, sink()).await.unwrap();
    assert!(timeout(SECOND, b).await.unwrap().is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_different_length_does_not_consume_either_side_of_a_match() {
    for register_first in [true, false] {
        let actor = Actor::new(2);
        let (a, _b) = if register_first {
            let b = actor.register(7, 11, sink()).await.unwrap();
            (actor.offer(7, 12).await.unwrap(), b)
        } else {
            let a = actor.offer(7, 12).await.unwrap();
            (a, actor.register(7, 11, sink()).await.unwrap())
        };
        let b = actor.offer(7, 11).await.unwrap();
        assert!(timeout(SECOND, b).await.unwrap().is_ok());
        let _a = actor.register(7, 12, sink()).await.unwrap();
        assert!(timeout(SECOND, a).await.unwrap().is_ok());
    }
}

#[tokio::test(start_paused = true)]
async fn a_registration_that_misses_admission_waits_for_the_next_transfer() {
    let actor = Actor::new(2);
    let mut open = opening(11, 11);
    let opts = Options::default();
    let (mut prev, socket) = pipe(128);
    let first = tokio::spawn(actor.clone().receive(open, socket, opts));
    let (target, mut bytes) = duplex(16);
    let end = actor.register(open.key, open.total, target).await.unwrap();
    assert_eq!(
        Answer::read(&mut prev.0, open).await.unwrap(),
        Answer::Ready(2)
    );
    // The source's grace period expired while Ready was in flight.
    drop(prev);
    assert!(first.await.unwrap().is_err());
    open.header.label += 1;
    let (link, mut socket) = pipe(128);
    let send = tokio::spawn(source(open, &[2], to(2, link), opts, synthetic(open)));
    Opening::read(&mut socket.0, SECOND).await.unwrap();
    let receive = tokio::spawn(actor.receive(open, socket, opts));
    assert_eq!(send.await.unwrap().unwrap(), outcome(&[2], &[]));
    receive.await.unwrap().unwrap();
    assert_eq!(end.await.unwrap().unwrap(), open.header.label);
    let mut content = vec![];
    bytes.read_to_end(&mut content).await.unwrap();
    assert_eq!(content, [0xaa; 11]);
}

fn group_opening() -> Opening {
    let mut open = opening(257 * 1024 + 3, 16384);
    open.header.destination = 17;
    open.header.path = nextmini_messages::FIRST_TREE_PATH as u32 + 17 * 256;
    open
}

async fn incoming(socket: JoinHandle<link::Socket>) -> (Opening, link::Socket) {
    let mut socket = socket.await.unwrap();
    let open = Opening::read(&mut socket.0, 5 * SECOND).await.unwrap();
    (open, socket)
}

#[tokio::test]
async fn a_receiving_relay_delivers_to_siblings_and_names_a_missing_member() {
    for quic in [false, true] {
        timeout(12 * SECOND, async {
            let open = group_opening();
            let opts = Options {
                quic,
                ready: SECOND,
                ..Default::default()
            };
            let (first, a) = hop(1, 2, quic).await;
            let (second, b) = hop(2, 3, quic).await;
            let (third, c) = hop(2, 4, quic).await;
            let mut tasks = JoinSet::new();
            let local = Actor::new(2);
            let (sink, mut file) = duplex(open.total as usize);
            let end = local.register(open.key, open.total, sink).await.unwrap();
            tasks.spawn(async move {
                let (open, socket) = incoming(a).await;
                let next = transfer::dial(vec![(peer(3), second), (peer(4), third)], opts);
                transfer::forward(2, open, socket, next, opts, Some(local))
                    .await
                    .unwrap();
                end.await.unwrap().unwrap()
            });
            for (node, socket) in [(3, b), (4, c)] {
                tasks.spawn(async move {
                    let (open, socket) = incoming(socket).await;
                    let actor = Actor::new(node);
                    let (sink, mut bytes) = duplex(open.total as usize);
                    let receive = tokio::spawn(actor.clone().receive(open, socket, opts));
                    let done = actor.register(open.key, open.total, sink).await.unwrap();
                    receive.await.unwrap().unwrap();
                    let mut data = vec![];
                    bytes.read_to_end(&mut data).await.unwrap();
                    assert_eq!(data, vec![0xaa; open.total as usize]);
                    done.await.unwrap().unwrap()
                });
            }
            let links = transfer::dial(vec![(peer(2), first)], opts).await.unwrap();
            let start = Instant::now();
            let result = source(open, &[2, 3, 4, 5], links, opts, synthetic(open))
                .await
                .unwrap();
            assert!(start.elapsed() >= opts.ready);
            assert_eq!(result, outcome(&[2, 3, 4], &[5]));
            assert_eq!(tasks.join_all().await, vec![open.header.label; 3]);
            let mut bytes = vec![];
            file.read_to_end(&mut bytes).await.unwrap();
            assert_eq!(bytes, vec![0xaa; open.total as usize]);
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn an_unselected_registration_on_a_shared_hop_is_kept_for_the_next_opening() {
    let mut open = group_opening();
    let actor = Actor::new(2);
    let (sink_a, mut file) = duplex(open.total as usize);
    let mut end = actor.register(open.key, open.total, sink_a).await.unwrap();
    let opts = Options::default();
    for receivers in [&[3u32][..], &[2, 3][..]] {
        let (first, r1) = pipe(4096);
        let (second, mut r2) = pipe(4096);
        let other = Actor::new(3);
        let at_three = other.register(open.key, open.total, sink()).await.unwrap();
        let here = actor.clone();
        let sender = source(open, receivers, to(2, first), opts, synthetic(open));
        let relay = async {
            let mut r1 = r1;
            Opening::read(&mut r1.0, SECOND).await.unwrap();
            let next = std::future::ready(Ok(to(3, second)));
            transfer::forward(2, open, r1, next, opts, Some(here))
                .await
                .unwrap();
        };
        let receiver = async {
            let open = Opening::read(&mut r2.0, SECOND).await.unwrap();
            other.receive(open, r2, opts).await.unwrap();
        };
        let (result, (), ()) = tokio::join!(sender, relay, receiver);
        assert_eq!(result.unwrap(), outcome(receivers, &[]));
        assert_eq!(at_three.await.unwrap().unwrap(), open.header.label);
        if receivers.len() == 1 {
            assert!(matches!(
                end.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ));
            open.header.label += 1;
        }
    }
    assert_eq!(end.await.unwrap().unwrap(), open.header.label);
    let mut bytes = vec![];
    file.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes, vec![0xaa; open.total as usize]);
}

#[tokio::test]
async fn a_group_admission_lists_only_bounded_distinct_nodes() {
    let open = group_opening();
    let record = |nodes: &[u32]| Record {
        block: u32::MAX,
        symbol: 0,
        bytes: nodes
            .iter()
            .flat_map(|node| node.to_be_bytes())
            .collect::<Vec<_>>()
            .into(),
    };
    let mut bytes = vec![];
    let valid = record(&[2, 5]);
    valid.write(&mut bytes).await.unwrap();
    assert_eq!(
        Record::read(&mut bytes.as_slice(), open).await.unwrap(),
        valid
    );
    for invalid in [
        record(&[]),
        record(&[2, 2]),
        record(&[3, 2]),
        record(&[u32::MAX]),
        record(&(0..1025).collect::<Vec<_>>()),
    ] {
        let mut bytes = vec![];
        invalid.write(&mut bytes).await.unwrap();
        assert_eq!(
            Record::read(&mut bytes.as_slice(), open)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }
}

#[tokio::test(start_paused = true)]
async fn cancelling_a_registration_releases_the_sink_during_admission_and_between_blocks() {
    for started in [false, true] {
        let open = opening(8, 4);
        let actor = Actor::new(2);
        let ((mut answers, mut data), socket) = pipe(128);
        let (sink, mut file) = duplex(32);
        let end = actor.register(open.key, open.total, sink).await.unwrap();
        let receive = tokio::spawn(actor.receive(open, socket, Options::default()));
        assert_eq!(
            Answer::read(&mut answers, open).await.unwrap(),
            Answer::Ready(2)
        );
        if started {
            Record {
                block: 0,
                symbol: 0,
                bytes: bytes::Bytes::from_static(b"abcd"),
            }
            .write(&mut data)
            .await
            .unwrap();
            let mut block = [0; 4];
            file.read_exact(&mut block).await.unwrap();
            assert_eq!(&block, b"abcd");
        }
        drop(end);
        assert!(timeout(SECOND, receive).await.unwrap().unwrap().is_err());
        assert_eq!(
            file.read_u8().await.unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_python_registration_learns_the_length_from_the_opening() {
    for early in [true, false] {
        let actor = Actor::new(2);
        let (offer, _end) = if early {
            let end = actor.register(7, 0, sink()).await.unwrap();
            (actor.offer(7, 17).await.unwrap(), end)
        } else {
            let offer = actor.offer(7, 17).await.unwrap();
            (offer, actor.register(7, 0, sink()).await.unwrap())
        };
        assert!(timeout(SECOND, offer).await.unwrap().is_ok());
    }
}

#[tokio::test(start_paused = true)]
async fn a_failed_ready_write_keeps_the_receiver_for_the_next_opening() {
    let actor = Actor::new(2);
    let open = opening(5, 4);
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    drop(rx);
    let mut end = actor.register(open.key, 0, sink()).await.unwrap();
    assert!(
        actor
            .admit(open, std::future::pending(), &tx, false)
            .await
            .is_err()
    );
    let next = actor.offer(open.key, open.total).await.unwrap();
    assert!(matches!(
        end.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    assert!(timeout(SECOND, next).await.unwrap().is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_registration_returned_after_the_deadline_keeps_its_place_in_line() {
    let actor = Actor::new(2);
    let open = opening(5, 4);
    let first = actor.register(open.key, 0, sink()).await.unwrap();
    let mut second = actor.register(open.key, 0, sink()).await.unwrap();
    let (tx, mut rx) = mpsc::channel(1);
    let missed = async {
        assert_eq!(rx.recv().await, Some(Answer::Ready(2)));
        Err(io::ErrorKind::UnexpectedEof.into())
    };
    assert!(actor.admit(open, missed, &tx, false).await.is_err());

    let next = actor.offer(open.key, open.total).await.unwrap();
    let reg = timeout(SECOND, next).await.unwrap().unwrap();
    reg.finish(open, Ok(&()));
    assert_eq!(
        timeout(SECOND, first).await.unwrap().unwrap().unwrap(),
        open.header.label
    );
    assert!(matches!(
        second.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
}

#[tokio::test(start_paused = true)]
async fn a_timeout_without_an_opening_releases_the_sink_immediately() {
    let actor = Actor::new(2);
    let (sink, mut reader) = duplex(8);
    let end = actor.register(123, 0, sink).await.unwrap();
    let queued = actor.offer(456, 5).await.unwrap();
    drop(end);
    actor.sweep().await;
    assert_eq!(
        timeout(SECOND, reader.read_u8())
            .await
            .unwrap()
            .unwrap_err()
            .kind(),
        io::ErrorKind::UnexpectedEof
    );
    drop(queued);
}

/// The server accepts two streams on one connection in QUIC mode, and two fresh TCP connections.
async fn two_streams(quic: bool) -> (Link, mpsc::Receiver<link::Socket>, JoinHandle<()>) {
    let (tx, rx) = mpsc::channel(2);
    if !quic {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dial = Link::Tcp(listener.local_addr().unwrap().to_string());
        let task = tokio::spawn(async move {
            for _ in 0..2 {
                let stream = listener.accept().await.unwrap().0;
                link::arm(&stream).unwrap();
                tx.send(link::tcp(stream)).await.unwrap();
            }
        });
        return (dial, rx, task);
    }
    let ca = test_signer();
    let mut server = quic::test_server(&test_identity(&ca, 2), None, transfer::limits().unwrap());
    let dial = flow_stream::dial_with(
        server.local_addr().unwrap().to_string(),
        transfer::WINDOW,
        transfer::STREAMS,
        2,
        Default::default(),
        Some(test_identity(&ca, 1).into()),
    );
    let task = tokio::spawn(async move {
        let mut conn = server.accept().await.unwrap();
        for _ in 0..2 {
            let stream = conn.accept_bidirectional_stream().await.unwrap().unwrap();
            tx.send(link::quic(stream, None, tokio::runtime::Handle::current()))
                .await
                .unwrap();
        }
    });
    (Link::Quic(dial), rx, task)
}

/// Passes one client's datagrams on, in order, after `delay` in each direction.
async fn delayed(server: SocketAddr, delay: Duration) -> SocketAddr {
    let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let (addr, out) = (socket.local_addr().unwrap(), socket.clone());
    let (queue, mut due) = mpsc::unbounded_channel::<(Instant, SocketAddr, Vec<u8>)>();
    tokio::spawn(async move {
        while let Some((at, to, bytes)) = due.recv().await {
            tokio::time::sleep_until(at).await;
            let _ = out.send_to(&bytes, to).await;
        }
    });
    tokio::spawn(async move {
        let (mut client, mut buf) = (server, vec![0; 65536]);
        while let Ok((n, from)) = socket.recv_from(&mut buf).await {
            let to = if from == server { client } else { server };
            if from != server {
                client = from;
            }
            let _ = queue.send((Instant::now() + delay, to, buf[..n].to_vec()));
        }
    });
    addr
}

#[tokio::test]
async fn a_long_path_carries_more_than_4_mib_before_the_first_report() {
    let ca = test_signer();
    let mut server = quic::test_server(&test_identity(&ca, 2), None, transfer::limits().unwrap());
    let path = delayed(server.local_addr().unwrap(), Duration::from_millis(25)).await;
    let dial = flow_stream::dial_with(
        path.to_string(),
        transfer::WINDOW,
        transfer::STREAMS,
        2,
        Default::default(),
        Some(test_identity(&ca, 1).into()),
    );
    let open = opening(6 << 20, 65536);
    let opts = Options {
        quic: true,
        ..Default::default()
    };
    let sender = tokio::spawn(transfer::send(
        open,
        vec![(peer(2), Link::Quic(dial))],
        opts,
    ));
    timeout(8 * SECOND, async {
        let mut conn = server.accept().await.unwrap();
        let mut stream = conn.accept_bidirectional_stream().await.unwrap().unwrap();
        let got = Opening::read(&mut stream, SECOND).await.unwrap();
        Answer::Ready(2).write(&mut stream).await.unwrap();
        for block in 0..got.blocks() {
            let record = Record::read(&mut stream, got).await.unwrap();
            assert_eq!(record.block, block);
        }
    })
    .await
    .expect("the sender waited for a report");
    sender.abort();
}

/// Sends two blocks of 4 MiB to one receiver, each tree over a delayed link of its own.
/// A rate is per link, and the link grants a tenth of it at a time.
async fn send_large_blocks(trees: u16, delay: Duration, rate: Option<usize>) {
    let opts = Options {
        quic: true,
        ..Default::default()
    };
    let ca = test_signer();
    let mut open = group_opening();
    (open.trees, open.block_size, open.total) = (trees, 4 << 20, 8 << 20);
    let actor = Actor::new(2);
    let done = actor.register(open.key, open.total, sink()).await.unwrap();
    let (mut routes, mut readers) = (vec![], JoinSet::new());
    for tree in 0..trees {
        let limits = transfer::limits().unwrap();
        let mut server = quic::test_server(&test_identity(&ca, 2), None, limits);
        let dial = flow_stream::dial_with(
            delayed(server.local_addr().unwrap(), delay)
                .await
                .to_string(),
            transfer::WINDOW,
            transfer::STREAMS,
            2,
            Default::default(),
            Some(test_identity(&ca, 1).into()),
        );
        let mut open = open;
        open.header.path += u32::from(tree);
        let mut to = peer(2);
        to.rate = rate.map(|rate| {
            let bucket_size = rate;
            let spec = nextmini_messages::TokenBucketSpec { rate, bucket_size };
            super::super::Limiter::new(spec).grants
        });
        routes.push((open, vec![(to, Link::Quic(dial))]));
        let actor = actor.clone();
        readers.spawn(async move {
            let mut conn = server.accept().await.unwrap();
            let stream = conn.accept_bidirectional_stream().await.unwrap().unwrap();
            let mut socket = link::quic(stream, None, tokio::runtime::Handle::current());
            let got = Opening::read(&mut socket.0, SECOND).await.unwrap();
            let _ = actor.receive(got, socket, opts).await;
            let _ = conn.accept_bidirectional_stream().await;
        });
    }
    let stripes = (0..trees).collect::<Vec<_>>();
    let never = std::future::pending::<()>();
    let bytes = bytes::Bytes::from(vec![7; open.total as usize]);
    let data = transfer::source::BlockSource::new(bytes, open.total);
    let send = transfer::striped::send(routes, &[2], opts, data, &stripes, None, never);
    let sent = timeout(20 * SECOND, send).await;
    let sent =
        sent.unwrap_or_else(|_| panic!("{trees} trees, {delay:?}, {rate:?}: stopped for good"));
    assert_eq!(sent.unwrap(), outcome(&[2], &[]));
    done.await.unwrap().unwrap();
}

async fn large_blocks_arrive(cases: &[(u16, u64, Option<usize>)]) {
    let mut sends = JoinSet::new();
    for &(trees, ms, rate) in cases {
        sends.spawn(send_large_blocks(trees, Duration::from_millis(ms), rate));
    }
    while let Some(sent) = sends.join_next().await {
        sent.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocks_larger_than_a_trees_share_cross_long_paths() {
    large_blocks_arrive(&[(3, 6, None), (4, 6, None), (8, 12, None), (17, 40, None)]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocks_larger_than_a_trees_share_cross_links_with_any_rate() {
    // With four trees the receiver counts 1 MiB at a time.
    let rates = [3_000_000, 7_000_000, 10_485_750, 15_000_000].map(Some);
    large_blocks_arrive(&rates.map(|rate| (4, 0, rate))).await;
    large_blocks_arrive(&[(3, 12, Some(7_000_000)), (17, 40, Some(7_000_000))]).await;
}

#[tokio::test]
async fn a_stuck_receiver_leaves_an_independent_transfer_running_on_the_same_link() {
    for quic in [false, true] {
        timeout(12 * SECOND, async {
            let opts = Options {
                quic,
                queue_records: Some(1),
                ..Default::default()
            };
            let (dial, mut sockets, accept) = two_streams(quic).await;
            let receiver = Actor::new(2);
            let first = opening(9 << 20, 65536);
            let (sink, mut stuck) = duplex(1);
            let cancelled = receiver.register(first.key, 0, sink).await.unwrap();
            let slow = tokio::spawn(transfer::send(first, vec![(peer(2), dial.clone())], opts));
            let mut socket = sockets.recv().await.unwrap();
            let open = Opening::read(&mut socket.0, SECOND).await.unwrap();
            let pending = tokio::spawn(receiver.clone().receive(open, socket, opts));
            assert_eq!(stuck.read_u8().await.unwrap(), 0xaa);

            let mut second = opening((5 << 20) + 7, 32768);
            second.key += 1;
            second.header.label += 1;
            let fast = tokio::spawn(transfer::send(second, vec![(peer(2), dial)], opts));
            let mut socket = sockets.recv().await.unwrap();
            let open = Opening::read(&mut socket.0, SECOND).await.unwrap();
            let receive = tokio::spawn(receiver.clone().receive(open, socket, opts));
            let (sink, mut file) = duplex(open.total as usize);
            let end = receiver.register(second.key, 0, sink).await.unwrap();
            assert_eq!(end.await.unwrap().unwrap(), second.header.label);
            assert_eq!(fast.await.unwrap().unwrap(), outcome(&[2], &[]));
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes).await.unwrap();
            assert_eq!(bytes, vec![0xaa; second.total as usize]);
            assert!(!slow.is_finished());
            drop(cancelled);
            assert!(pending.await.unwrap().is_err());
            assert_eq!(slow.await.unwrap().unwrap(), outcome(&[], &[2]));
            receive.await.unwrap().unwrap();
            accept.await.unwrap();
        })
        .await
        .unwrap();
    }
}

struct FullDisk;

impl AsyncWrite for FullDisk {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        _: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        std::task::Poll::Ready(Err(io::ErrorKind::StorageFull.into()))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}

#[tokio::test]
async fn a_receiving_relay_forwards_every_byte_after_its_disk_fills_or_its_reader_leaves() {
    for quic in [false, true] {
        for disk in [false, true] {
            timeout(10 * SECOND, async {
                let opts = Options {
                    quic,
                    ..Default::default()
                };
                let open = group_opening();
                let (first, a) = hop(1, 2, quic).await;
                let (second, b) = hop(2, 3, quic).await;
                let local = Actor::new(2);
                let (sink, mut read) = duplex(1);
                let failed = if disk {
                    local.register(open.key, 0, FullDisk).await.unwrap()
                } else {
                    local.register(open.key, 0, sink).await.unwrap()
                };
                let relay = tokio::spawn(async move {
                    let (open, socket) = incoming(a).await;
                    let next = transfer::dial(vec![(peer(3), second)], opts);
                    transfer::forward(2, open, socket, next, opts, Some(local)).await
                });
                let leaf = tokio::spawn(async move {
                    let (open, socket) = incoming(b).await;
                    let leaf = Actor::new(3);
                    let (sink, mut data) = duplex(open.total as usize);
                    let done = leaf.register(open.key, 0, sink).await.unwrap();
                    leaf.receive(open, socket, opts).await.unwrap();
                    assert_eq!(done.await.unwrap().unwrap(), open.header.label);
                    let mut bytes = vec![];
                    data.read_to_end(&mut bytes).await.unwrap();
                    assert_eq!(bytes, vec![0xaa; open.total as usize]);
                });
                let links = transfer::dial(vec![(peer(2), first)], opts).await.unwrap();
                let send = tokio::spawn(source(open, &[2, 3], links, opts, synthetic(open)));
                if disk {
                    assert_eq!(
                        failed.await.unwrap().unwrap_err().kind(),
                        io::ErrorKind::StorageFull
                    );
                } else {
                    assert_eq!(read.read_u8().await.unwrap(), 0xaa);
                    drop(failed);
                }
                assert_eq!(send.await.unwrap().unwrap(), outcome(&[3], &[2]));
                relay.await.unwrap().unwrap();
                leaf.await.unwrap();
            })
            .await
            .unwrap();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn cancelling_while_a_branch_is_still_waiting_keeps_confirmed_names() {
    let mut open = group_opening();
    open.total = 4;
    let (one, (mut r1, mut w1)) = pipe(128);
    let (two, (mut r2, mut w2)) = pipe(128);
    let (stop, cancelled) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(transfer::source(
        open,
        &[2, 3],
        vec![(peer(2), one), (peer(3), two)],
        Options::default(),
        synthetic(open),
        cancelled,
    ));
    for (node, rx, tx) in [(2, &mut r1, &mut w1), (3, &mut r2, &mut w2)] {
        Opening::read(rx, SECOND).await.unwrap();
        Answer::Ready(node).write(tx).await.unwrap();
    }
    assert!(Record::read(&mut r1, open).await.unwrap().includes(2));
    assert_eq!(
        Record::read(&mut r1, open).await.unwrap().bytes.as_ref(),
        &[0xaa; 4]
    );
    Answer::Done(2).write(&mut w1).await.unwrap();
    // FIN proves that the source processed the acknowledgement.
    assert_eq!(
        r1.read_u8().await.unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    stop.send(()).unwrap();
    assert_eq!(task.await.unwrap().unwrap(), outcome(&[2], &[3]));
}

#[tokio::test(start_paused = true)]
async fn even_one_large_cloudcast_stripe_obeys_its_quic_share() {
    let mut open = group_opening();
    open.total = 3 << 20;
    open.block_size = 2 << 20;
    open.trees = 4;
    let opts = Options {
        quic: true,
        ..Default::default()
    };
    let (link, (mut read, mut write)) = pipe(64 << 10);
    let mut tree = transfer::Tree::new(open, to(2, link), opts, None);
    tree.ready.insert(2, 0);
    tree.start(open);
    let send = Record {
        block: 0,
        symbol: 0,
        bytes: vec![0x5a; 2 << 20].into(),
    };
    tree.send(send).await.unwrap();
    Opening::read(&mut read, SECOND).await.unwrap();
    assert!(Record::read(&mut read, open).await.unwrap().includes(2));
    let mut buf = vec![0; 1 << 20];
    let mut prefix = [0; 12];
    read.read_exact(&mut prefix).await.unwrap();
    read.read_exact(&mut buf).await.unwrap();
    assert!(buf.iter().all(|b| *b == 0x5a));
    assert!(timeout(SECOND, read.read_u8()).await.is_err());
    Answer::Here(2, 1 << 20).write(&mut write).await.unwrap();
    buf.fill(0);
    read.read_exact(&mut buf).await.unwrap();
    assert!(buf.iter().all(|b| *b == 0x5a));
}

#[tokio::test(start_paused = true)]
async fn a_coded_writer_counts_tail_padding_and_repairs_beyond_the_object_length() {
    let mut open = group_opening();
    open.total = 1;
    open.block_size = 128 << 10;
    open.symbols = 16;
    open.trees = 37;
    for quic in [false, true] {
        let opts = Options {
            quic,
            ..Default::default()
        };
        let (link, (mut read, mut write)) = pipe(64 << 10);
        let mut tree = transfer::Tree::new(open, to(2, link), opts, None);
        tree.ready.insert(2, 0);
        tree.start(open);
        Opening::read(&mut read, SECOND).await.unwrap();
        assert!(Record::read(&mut read, open).await.unwrap().includes(2));
        for symbol in 0..20 {
            let r = Record {
                block: 0,
                symbol,
                bytes: vec![0; 8192].into(),
            };
            tree.send(r.clone()).await.unwrap();
            assert_eq!(
                timeout(SECOND, Record::read(&mut read, open))
                    .await
                    .unwrap()
                    .unwrap(),
                r
            );
            if symbol % 4 == 3 {
                Answer::Here(2, u64::from(symbol + 1) * 8192)
                    .write(&mut write)
                    .await
                    .unwrap();
            }
        }
    }
}

mod joined;

#[tokio::test]
async fn cancelling_a_receiving_relay_releases_its_sink_while_a_child_is_blocked() {
    for quic in [false, true] {
        timeout(10 * SECOND, async {
            let open = group_opening();
            let opts = Options {
                quic,
                queue_records: Some(1),
                ..Default::default()
            };
            let (first, incoming_link) = hop(1, 2, quic).await;
            let links = transfer::dial(to(2, first), opts).await.unwrap();
            let (branch, (mut read, mut write)) = pipe(128);
            let local = Actor::new(2);
            let (sink, mut file) = duplex(open.total as usize);
            let end = local.register(open.key, open.total, sink).await.unwrap();
            let relay = tokio::spawn(async move {
                let (open, socket) = incoming(incoming_link).await;
                let next = std::future::ready(Ok(to(3, branch)));
                transfer::forward(2, open, socket, next, opts, Some(local)).await
            });
            let send = tokio::spawn(source(open, &[2, 3], links, opts, synthetic(open)));
            Opening::read(&mut read, SECOND).await.unwrap();
            Answer::Ready(3).write(&mut write).await.unwrap();
            assert!(Record::read(&mut read, open).await.unwrap().includes(3));

            // The child writer holds one block, its queue holds the next, and
            // the relay has finished writing the third to its local sink.
            let mut prefix = vec![0; 3 * open.block_size as usize];
            file.read_exact(&mut prefix).await.unwrap();
            assert!(prefix.iter().all(|&b| b == 0xaa));
            drop(end);
            assert_eq!(
                timeout(SECOND, file.read(&mut prefix))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
            for block in 0..open.blocks() {
                let record = Record::read(&mut read, open).await.unwrap();
                assert_eq!(record.block, block);
                assert_eq!(record.bytes, vec![0xaa; open.block_len(block)]);
            }
            Answer::Done(3).write(&mut write).await.unwrap();
            assert_eq!(send.await.unwrap().unwrap(), outcome(&[3], &[2]));
            relay.await.unwrap().unwrap();
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn duplicate_and_unrequested_ready_answers_leave_the_requested_receiver_connected() {
    for quic in [false, true] {
        timeout(10 * SECOND, async {
            let mut open = group_opening();
            open.total = 5;
            let opts = Options {
                quic,
                ..Default::default()
            };
            let (first, socket) = hop(1, 2, quic).await;
            let links = transfer::dial(to(2, first), opts).await.unwrap();
            let send = tokio::spawn(source(open, &[2, 3], links, opts, synthetic(open)));
            let (_, (mut read, mut write)) = incoming(socket).await;
            for id in 4..4 + transfer::MAX_RECEIVERS as u32 {
                Answer::Ready(id).write(&mut write).await.unwrap();
            }
            for id in [2, 2, 3] {
                Answer::Ready(id).write(&mut write).await.unwrap();
            }
            write.flush().await.unwrap();
            let names = Record::read(&mut read, open).await.unwrap();
            assert!(names.includes(2) && names.includes(3) && !names.includes(4));
            assert_eq!(
                Record::read(&mut read, open).await.unwrap().bytes,
                vec![0xaa; 5]
            );
            for id in [2, 3] {
                Answer::Done(id).write(&mut write).await.unwrap();
            }
            write.flush().await.unwrap();
            assert_eq!(send.await.unwrap().unwrap(), outcome(&[2, 3], &[]));
        })
        .await
        .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_claimed_or_excess_ready_does_not_close_a_sibling() {
    let open = group_opening();
    let (one, (mut read1, mut write1)) = pipe(128);
    let (two, (mut read2, mut write2)) = pipe(128);
    let mut tree = transfer::Tree::new(
        open,
        vec![(peer(2), one), (peer(3), two)],
        Options::default(),
        None,
    );
    Opening::read(&mut read1, SECOND).await.unwrap();
    Opening::read(&mut read2, SECOND).await.unwrap();
    for id in 4..4 + transfer::MAX_RECEIVERS as u32 {
        Answer::Ready(id).write(&mut write1).await.unwrap();
        tree.answer(|_| true).await.unwrap();
    }
    for id in [4, 3] {
        Answer::Ready(id).write(&mut write2).await.unwrap();
        tree.answer(|_| true).await.unwrap();
    }
    Answer::Lost(4).write(&mut write1).await.unwrap();
    tree.answer(|_| true).await.unwrap();
    Answer::Ready(3).write(&mut write2).await.unwrap();
    // The disconnect of the first writer can race the second reply.
    while !tree.ready.contains_key(&3) {
        timeout(SECOND, tree.answer(|_| true))
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(tree.ready.get(&3), Some(&1));
}

#[tokio::test(start_paused = true)]
async fn repeated_answers_before_admission_reach_the_parent_once_and_leave_the_siblings() {
    for trees in [1, 2] {
        let mut open = group_opening();
        open.trees = trees;
        let (one, (_read, mut noisy)) = pipe(1 << 16);
        let (two, (mut list, mut honest)) = pipe(1 << 16);
        let next = vec![(peer(2), one), (peer(3), two)];
        let (parent, mut answers) = mpsc::channel(2 * transfer::MAX_RECEIVERS + 16);
        let mut tree = transfer::Tree::new(open, next, Options::default(), Some(parent));
        Opening::read(&mut list, SECOND).await.unwrap();
        Answer::Ready(3).write(&mut honest).await.unwrap();
        tree.answer(|_| true).await.unwrap();
        for _ in 0..1000 {
            for answer in [Answer::Ready(2), Answer::Lost(2)] {
                answer.write(&mut noisy).await.unwrap();
            }
        }
        // Take everything the noisy hop has sent before the next honest answer.
        while timeout(SECOND, tree.answer(|_| true)).await.is_ok() {}
        Answer::Ready(5).write(&mut honest).await.unwrap();
        timeout(SECOND, tree.answer(|_| true))
            .await
            .unwrap()
            .unwrap();
        for expected in [
            Answer::Ready(3),
            Answer::Ready(2),
            Answer::Lost(2),
            Answer::Ready(5),
        ] {
            assert_eq!(answers.try_recv(), Ok(expected));
        }
        assert!(answers.is_empty());
        tree.start(open);
        let list = Record::read(&mut list, open).await.unwrap();
        assert!(list.includes(3) && list.includes(5));
    }
}

#[tokio::test(start_paused = true)]
async fn a_receiver_that_comes_and_goes_does_not_cost_the_source_its_relay() {
    for trees in [1, 2] {
        let mut open = group_opening();
        open.trees = trees;
        let opts = Options::default();
        let (link, mut relay) = pipe(1 << 16);
        let mut source = transfer::Tree::new(open, to(2, link), opts, None);
        let got = Opening::read(&mut relay.0, SECOND).await.unwrap();
        let (three, mut honest) = pipe(1 << 16);
        let (four, (_read, mut noisy)) = pipe(1 << 16);
        let next = std::future::ready(Ok(vec![(peer(3), three), (peer(4), four)]));
        tokio::spawn(transfer::forward(2, got, relay, next, opts, None));
        for _ in 0..transfer::MAX_RECEIVERS / 2 {
            for answer in [Answer::Ready(4), Answer::Lost(4)] {
                // A single tree has dropped the noisy hop by now.
                let _ = answer.write(&mut noisy).await;
            }
        }
        while timeout(SECOND, source.answer(|_| true)).await.is_ok() {}
        Answer::Ready(3).write(&mut honest.1).await.unwrap();
        timeout(SECOND, source.answer(|_| true))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(source.ready.keys().copied().collect::<Vec<_>>(), [3]);
        source.start(open);
        Opening::read(&mut honest.0, SECOND).await.unwrap();
        let list = Record::read(&mut honest.0, open).await.unwrap();
        assert!(list.includes(3) && !list.includes(4));
    }
}

#[tokio::test(start_paused = true)]
async fn made_up_receivers_before_the_list_never_exceed_the_limit() {
    let mut open = group_opening();
    open.trees = 2;
    let (one, (_read1, mut write1)) = pipe(1024);
    let (two, (_read2, mut write2)) = pipe(1024);
    let next = vec![(peer(2), one), (peer(3), two)];
    let mut tree = transfer::Tree::new(open, next, Options::default(), None);
    for id in (4..704).chain([4]) {
        for (write, id) in [(&mut write1, id), (&mut write2, id + 1000)] {
            for answer in [Answer::Ready(id), Answer::Done(id)] {
                answer.write(write).await.unwrap();
                tree.answer(|_| true).await.unwrap();
            }
        }
    }
    assert_eq!(
        (tree.ready.len(), tree.done.len()),
        (0, transfer::MAX_RECEIVERS)
    );
}
