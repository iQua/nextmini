//! The entry's connection to a Tailscale relay (DERP), for clients without a direct way to it.
//! The relay passes on sealed packets by node key. It sees who talks to whom, but no content.
use std::future::poll_fn;
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;

use bytes::{Buf, BufMut, BytesMut};
use crypto_box::{PublicKey, SalsaBox, SecretKey};
use gotatun_packet::Packet;
use nextmini_messages::RelayServer;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant, sleep, sleep_until, timeout};
use tokio_rustls::rustls::{ClientConfig, RootCertStore, crypto::aws_lc_rs, pki_types::ServerName};
use tokio_rustls::{TlsConnector, client::TlsStream};
use tokio_util::{io::poll_read_buf, task::AbortOnDropHandle};
use tracing::{info, warn};

use super::disco::seal;
use super::framing::Drops;
use crate::node::controller::tls;

/// Packets that may wait for the relay, and as many for the WireGuard task.
const QUEUE: usize = 256;
/// Bytes that may wait for a relay that reads slowly, before packets stay in the queue.
const OUTPUT: usize = 64 * 1024;
const KEY: usize = 32;
/// No packet is longer, and no other frame that matters.
const MAX_FRAME: usize = KEY + 64 * 1024;
const LOGIN: Duration = Duration::from_secs(10);
/// A relay sends something at least every minute. Tailscale's client waits as long.
const SILENCE: Duration = Duration::from_secs(120);
const RETRY: Duration = Duration::from_secs(1);

const MAGIC: &[u8] = b"DERP\xf0\x9f\x94\x91";
const SERVER_KEY: u8 = 1;
const CLIENT_INFO: u8 = 2;
const SERVER_INFO: u8 = 3;
const SEND_PACKET: u8 = 4;
const RECEIVED_PACKET: u8 = 5;
const NOTE_PREFERRED: u8 = 7;
const PING: u8 = 0x12;
const PONG: u8 = 0x13;

/// Every relay here answers STUN on the usual port.
const STUN: u16 = 3478;

#[derive(Debug)]
pub(crate) enum Event {
    /// With the address where the same server answers STUN.
    Connected(SocketAddr),
    Disconnected,
    /// The relay names the sender by its node key. Nothing proves it.
    Packet([u8; KEY], Packet),
}

/// The end of the WireGuard task. The other task ends when this is dropped.
pub(crate) struct Relay {
    servers: Vec<RelayServer>,
    packets: mpsc::Sender<([u8; KEY], Packet)>,
    events: mpsc::Receiver<Event>,
    _task: AbortOnDropHandle<()>,
}

impl Relay {
    pub fn start(runtime: &Handle, servers: Vec<RelayServer>, secret: [u8; KEY]) -> Self {
        let (packets, queue) = mpsc::channel(QUEUE);
        let (sender, events) = mpsc::channel(QUEUE);
        let task = Connection {
            servers: servers.clone(),
            secret: secret.into(),
            queue,
            events: sender,
            drops: Drops::default(),
        };
        Self {
            servers,
            packets,
            events,
            _task: AbortOnDropHandle::new(runtime.spawn(task.run())),
        }
    }

    pub fn servers(&self) -> &[RelayServer] {
        &self.servers
    }

    /// Never waits, so a slow relay holds up nobody.
    pub fn send(&self, key: [u8; KEY], packet: Packet) -> Result<(), &'static str> {
        let sent = self.packets.try_send((key, packet));
        sent.map_err(|_| "the queue for the relay is full")
    }

    pub async fn recv(&mut self) -> Option<Event> {
        self.events.recv().await
    }

    pub fn try_recv(&mut self) -> Option<Event> {
        self.events.try_recv().ok()
    }
}

struct Connection {
    servers: Vec<RelayServer>,
    secret: SecretKey,
    queue: mpsc::Receiver<([u8; KEY], Packet)>,
    events: mpsc::Sender<Event>,
    drops: Drops,
}

impl Connection {
    async fn run(mut self) {
        let mut warned = false;
        loop {
            for server in self.servers.clone() {
                let login = timeout(LOGIN, self.login(&server)).await;
                let error = match login.unwrap_or_else(|_| Err("no answer in 10 s".into())) {
                    Ok((link, stun)) => {
                        info!(relay = server.name, "Connected to the relay");
                        warned = false;
                        // They waited for an older connection. Nobody needs them any more.
                        while self.queue.try_recv().is_ok() {}
                        if self.events.send(Event::Connected(stun)).await.is_err() {
                            return;
                        }
                        let error = self.carry(link).await;
                        if self.events.send(Event::Disconnected).await.is_err() {
                            return;
                        }
                        error.to_string()
                    }
                    Err(error) => error,
                };
                if !std::mem::replace(&mut warned, true) {
                    warn!(relay = server.name, %error, "No connection to the relay. Trying again");
                }
            }
            sleep(RETRY).await;
        }
    }

    async fn login(
        &self,
        server: &RelayServer,
    ) -> Result<(Link<TlsStream<TcpStream>>, SocketAddr), String> {
        let name = ServerName::try_from(server.name.clone()).map_err(|e| e.to_string())?;
        let connector = connector(server)?;
        let text = |e: io::Error| e.to_string();
        let address = (server.address.as_str(), server.port);
        let tcp = TcpStream::connect(address).await.map_err(text)?;
        let _ = tcp.set_nodelay(true);
        // A test relay can't have a fixed port.
        let port = if cfg!(test) { server.port } else { STUN };
        let stun = SocketAddr::new(tcp.peer_addr().map_err(text)?.ip(), port);
        let mut link = Link::new(connector.connect(name, tcp).await.map_err(text)?);
        // With this header the relay sends no HTTP answer and begins with its first frame.
        let request = format!(
            "GET /derp HTTP/1.1\r\nHost: {}\r\nConnection: Upgrade\r\nUpgrade: DERP\r\n\
             Derp-Fast-Start: 1\r\n\r\n",
            server.name
        );
        link.output.extend_from_slice(request.as_bytes());

        let greeting = link.expect(SERVER_KEY).await.map_err(text)?;
        let key = greeting.strip_prefix(MAGIC).and_then(|g| g.first_chunk());
        let key: [u8; KEY] = *key.ok_or("the server is not a relay")?;
        let shared = SalsaBox::new(&PublicKey::from(key), &self.secret);
        let own = self.secret.public_key();
        let info = seal(&shared, br#"{"version":2,"CanAckPings":true}"#);
        link.put(CLIENT_INFO, &[own.as_bytes(), &info]);
        // It comes only if the controller has admitted this node.
        let refused = |e| format!("the relay did not admit this node: {e}");
        link.expect(SERVER_INFO).await.map_err(refused)?;
        link.put(NOTE_PREFERRED, &[&[1]]);
        Ok((link, stun))
    }

    /// Returns when the connection has ended.
    async fn carry(&mut self, mut link: Link<impl AsyncRead + AsyncWrite + Unpin>) -> io::Error {
        let mut heard = Instant::now();
        loop {
            loop {
                match link.frame() {
                    Ok(Some((kind, body))) => self.receive(&mut link, kind, body),
                    Ok(None) => break,
                    Err(error) => return error,
                }
            }
            tokio::select! {
                result = link.exchange() => match result {
                    Ok(true) => heard = Instant::now(),
                    Ok(false) => {}
                    Err(error) => return error,
                },
                Some((key, packet)) = self.queue.recv(), if link.output.len() < OUTPUT => {
                    link.put(SEND_PACKET, &[&key, &packet]);
                    while link.output.len() < OUTPUT
                        && let Ok((key, packet)) = self.queue.try_recv()
                    {
                        link.put(SEND_PACKET, &[&key, &packet]);
                    }
                }
                _ = sleep_until(heard + SILENCE) => return ErrorKind::TimedOut.into(),
            }
        }
    }

    fn receive<S>(&mut self, link: &mut Link<S>, kind: u8, body: BytesMut) {
        match (kind, body.split_first_chunk()) {
            (RECEIVED_PACKET, Some((key, packet))) => {
                let event = Event::Packet(*key, Packet::copy_from(packet));
                if self.events.try_send(event).is_err() {
                    self.drops.record("too many packets from the relay", None);
                }
            }
            (PING, _) if link.output.len() < OUTPUT => link.put(PONG, &[&body]),
            _ => {} // Keepalives, clients that left, and types of newer relays.
        }
    }
}

/// How this node checks the relay's certificate. A pin decides alone.
fn connector(server: &RelayServer) -> Result<TlsConnector, String> {
    if let Some(pin) = server.pin {
        return tls::pinned(pin);
    }
    let roots = webpki_roots::TLS_SERVER_ROOTS.to_vec();
    let config = ClientConfig::builder_with_provider(aws_lc_rs::default_provider().into())
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_root_certificates(RootCertStore { roots })
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(config)))
}

/// A connection with the bytes that wait on both sides of it.
struct Link<S> {
    stream: S,
    input: BytesMut,
    output: BytesMut,
}

impl<S> Link<S> {
    fn new(stream: S) -> Self {
        Self {
            stream,
            input: BytesMut::new(),
            output: BytesMut::new(),
        }
    }

    fn put(&mut self, kind: u8, parts: &[&[u8]]) {
        let len: usize = parts.iter().map(|part| part.len()).sum();
        self.output.put_u8(kind);
        self.output.put_u32(len as u32);
        for part in parts {
            self.output.extend_from_slice(part);
        }
    }

    /// The next frame, if it has arrived in full.
    fn frame(&mut self) -> io::Result<Option<(u8, BytesMut)>> {
        let Some(&[kind, ref len @ ..]) = self.input.first_chunk::<5>() else {
            return Ok(None);
        };
        let len = u32::from_be_bytes(*len) as usize;
        if len > MAX_FRAME {
            let error = format!("the relay sent a frame of {len} bytes");
            return Err(io::Error::new(ErrorKind::InvalidData, error));
        }
        if self.input.len() < 5 + len {
            return Ok(None);
        }
        self.input.advance(5);
        Ok(Some((kind, self.input.split_to(len))))
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> Link<S> {
    /// Writes and reads what the connection takes and has. Returns after some progress, and
    /// whether anything was read. A relay that stops reading does not stop this node's reading.
    async fn exchange(&mut self) -> io::Result<bool> {
        self.input.reserve(16 * 1024);
        poll_fn(|cx| {
            let mut wrote = false;
            while !self.output.is_empty()
                && let Poll::Ready(n) = Pin::new(&mut self.stream).poll_write(cx, &self.output)?
            {
                if n == 0 {
                    return Poll::Ready(Err(ErrorKind::WriteZero.into()));
                }
                self.output.advance(n);
                wrote = true;
            }
            // TLS can hold back what it took. The next call goes on with it.
            let _ = Pin::new(&mut self.stream).poll_flush(cx)?;
            let read = poll_read_buf(Pin::new(&mut self.stream), cx, &mut self.input)?;
            match read {
                Poll::Ready(0) => Poll::Ready(Err(ErrorKind::UnexpectedEof.into())),
                Poll::Ready(_) => Poll::Ready(Ok(true)),
                Poll::Pending if wrote => Poll::Ready(Ok(false)),
                Poll::Pending => Poll::Pending,
            }
        })
        .await
    }

    async fn expect(&mut self, expected: u8) -> io::Result<BytesMut> {
        loop {
            match self.frame()? {
                Some((kind, body)) if kind == expected => return Ok(body),
                Some(_) => {}
                None => _ = self.exchange().await?,
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use sha2::{Digest, Sha256};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, UdpSocket};
    use tokio_rustls::rustls::{ServerConfig, pki_types::PrivatePkcs8KeyDer, version::TLS13};
    use tokio_rustls::{TlsAcceptor, server};

    use super::super::disco::open;
    use super::*;

    const SECRET: [u8; 32] = [7; 32];
    const PEER: [u8; 32] = [9; 32];

    /// A relay with one connection at a time.
    pub(crate) struct TestRelay {
        listener: TcpListener,
        acceptor: TlsAcceptor,
        /// STUN has the number of the TCP port. Nobody answers here by itself.
        pub stun: UdpSocket,
        pub server: RelayServer,
    }

    pub(crate) type Stream = server::TlsStream<TcpStream>;

    impl TestRelay {
        pub async fn new() -> Self {
            let signer = crate::node::config::test_signer();
            let key = PrivatePkcs8KeyDer::from(signer.key().serialize_der());
            let provider = aws_lc_rs::default_provider();
            let config = ServerConfig::builder_with_provider(provider.into())
                .with_protocol_versions(&[&TLS13])
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![signer.der().clone()], key.into())
                .unwrap();
            let (listener, stun) = loop {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                match UdpSocket::bind(listener.local_addr().unwrap()).await {
                    Ok(stun) => break (listener, stun),
                    // Somebody else has this number for UDP.
                    Err(error) => assert_eq!(error.kind(), ErrorKind::AddrInUse),
                }
            };
            let server = RelayServer {
                name: "relay.test".into(),
                address: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
                pin: Some(Sha256::digest(signer.der()).into()),
            };
            Self {
                listener,
                acceptor: TlsAcceptor::from(Arc::new(config)),
                stun,
                server,
            }
        }

        /// Takes one login, and returns the node key with the connection.
        pub async fn accept(&self) -> ([u8; 32], Stream) {
            let tcp = self.listener.accept().await.unwrap().0;
            let mut stream = self.acceptor.accept(tcp).await.unwrap();
            let mut request = vec![];
            while !request.ends_with(b"\r\n\r\n") {
                request.push(stream.read_u8().await.unwrap());
            }
            let request = String::from_utf8(request).unwrap();
            assert!(request.starts_with("GET /derp HTTP/1.1\r\nHost: relay.test\r\n"));
            assert!(request.contains("\r\nDerp-Fast-Start: 1\r\n"));

            let secret = SecretKey::from([3; 32]);
            let own = secret.public_key();
            send(&mut stream, SERVER_KEY, &[MAGIC, own.as_bytes()]).await;
            let (kind, info) = read(&mut stream).await;
            let (key, sealed) = info.split_first_chunk::<32>().unwrap();
            let shared = SalsaBox::new(&PublicKey::from(*key), &secret);
            let info = open(&shared, sealed).unwrap();
            assert_eq!(
                (kind, info[..13].as_ref()),
                (CLIENT_INFO, &b"{\"version\":2,"[..])
            );
            let answer = seal(&shared, b"{\"version\":2}");
            send(&mut stream, SERVER_INFO, &[&answer]).await;
            assert_eq!(read(&mut stream).await, (NOTE_PREFERRED, vec![1]));
            (*key, stream)
        }
    }

    pub(crate) async fn send(stream: &mut Stream, kind: u8, parts: &[&[u8]]) {
        let body = parts.concat();
        stream.write_u8(kind).await.unwrap();
        stream.write_u32(body.len() as u32).await.unwrap();
        stream.write_all(&body).await.unwrap();
        stream.flush().await.unwrap();
    }

    pub(crate) async fn read(stream: &mut Stream) -> (u8, Vec<u8>) {
        let kind = stream.read_u8().await.unwrap();
        let mut body = vec![0; stream.read_u32().await.unwrap() as usize];
        stream.read_exact(&mut body).await.unwrap();
        (kind, body)
    }

    fn start(servers: Vec<RelayServer>) -> Relay {
        Relay::start(&Handle::current(), servers, SECRET)
    }

    async fn connect() -> (TestRelay, Relay, Stream) {
        let server = TestRelay::new().await;
        let mut relay = start(vec![server.server.clone()]);
        let (key, stream) = server.accept().await;
        assert_eq!(key, *SecretKey::from(SECRET).public_key().as_bytes());
        assert!(matches!(relay.recv().await, Some(Event::Connected(_))));
        (server, relay, stream)
    }

    async fn packet(relay: &mut Relay) -> ([u8; 32], Vec<u8>) {
        match relay.recv().await {
            Some(Event::Packet(key, packet)) => (key, packet.to_vec()),
            event => panic!("{event:?}"),
        }
    }

    #[tokio::test]
    async fn packets_pass_both_ways_and_other_frames_do_not_disturb_them() {
        let (_server, mut relay, mut stream) = connect().await;
        relay.send(PEER, Packet::copy_from(&b"out"[..])).unwrap();
        let sent = [&PEER[..], b"out"].concat();
        assert_eq!(read(&mut stream).await, (SEND_PACKET, sent));

        // A keepalive, a client that left, an unknown type and a packet that is too short.
        for (kind, body) in [
            (6, &[][..]),
            (8, &[1; 33]),
            (0x77, &[1; 500]),
            (5, &[1; 31]),
        ] {
            send(&mut stream, kind, &[body]).await;
        }
        send(&mut stream, PING, &[b"12345678"]).await;
        assert_eq!(read(&mut stream).await, (PONG, b"12345678".to_vec()));
        let longest = vec![5; 64 * 1024];
        send(&mut stream, RECEIVED_PACKET, &[&PEER, &longest]).await;
        assert_eq!(packet(&mut relay).await, (PEER, longest));
    }

    #[tokio::test]
    async fn a_frame_that_is_too_long_ends_the_connection_and_old_packets_are_forgotten() {
        let (server, mut relay, mut stream) = connect().await;
        stream.write_u8(RECEIVED_PACKET).await.unwrap();
        stream.write_u32(MAX_FRAME as u32 + 1).await.unwrap();
        stream.flush().await.unwrap();
        let ended = timeout(Duration::from_secs(5), relay.recv()).await;
        assert!(matches!(ended, Ok(Some(Event::Disconnected))));
        relay.send(PEER, Packet::copy_from(&b"old"[..])).unwrap();
        let (_, mut stream) = server.accept().await;
        assert!(matches!(relay.recv().await, Some(Event::Connected(_))));
        relay.send(PEER, Packet::copy_from(&b"new"[..])).unwrap();
        let sent = [&PEER[..], b"new"].concat();
        assert_eq!(read(&mut stream).await, (SEND_PACKET, sent));
    }

    #[tokio::test]
    async fn a_server_with_another_certificate_gets_no_login_and_the_next_one_is_used() {
        let (wrong, right) = (TestRelay::new().await, TestRelay::new().await);
        // Without a pin, only public authorities count. Neither signed this one.
        let mut servers = vec![wrong.server.clone(), wrong.server.clone()];
        (servers[0].pin, servers[1].pin) = (right.server.pin, None);
        servers.push(right.server.clone());
        let mut relay = start(servers);
        let refused = async {
            for _ in 0..2 {
                let tcp = wrong.listener.accept().await.unwrap().0;
                assert!(wrong.acceptor.accept(tcp).await.is_err());
            }
        };
        tokio::join!(refused, right.accept());
        assert!(matches!(relay.recv().await, Some(Event::Connected(_))));
    }

    #[tokio::test]
    async fn a_relay_that_stops_reading_still_delivers_and_fills_only_its_queue() {
        let (_server, mut relay, mut stream) = connect().await;
        let data = Packet::copy_from(&[0; 1400][..]);
        // More than the sockets, the buffer and the queue hold together.
        let mut dropped = 0;
        for _ in 0..50_000 {
            dropped += usize::from(relay.send(PEER, data.clone()).is_err());
            tokio::task::yield_now().await;
        }
        assert!(dropped > 0);
        send(&mut stream, RECEIVED_PACKET, &[&PEER, b"in"]).await;
        assert_eq!(packet(&mut relay).await, (PEER, b"in".to_vec()));
    }

    #[tokio::test]
    async fn a_silent_relay_is_left_after_two_minutes() {
        let (_server, mut relay, _stream) = connect().await;
        tokio::time::pause();
        let start = Instant::now();
        assert!(matches!(relay.recv().await, Some(Event::Disconnected)));
        // It counts from the last frame, which was a little earlier.
        let silence = start.elapsed().as_secs_f64();
        assert!((119.0..121.0).contains(&silence), "{silence} s");
    }
}
