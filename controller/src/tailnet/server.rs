//! HTTP/1 handles discovery and the upgrade. Only authenticated Noise records carry HTTP/2.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::convert::Infallible;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use data_encoding::BASE64;
use futures_util::stream::unfold;
use http_body_util::{BodyExt, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::body::{Body, Frame, Incoming};
use hyper::header::{CONNECTION, CONTENT_TYPE, HeaderValue, RETRY_AFTER, UPGRADE};
use hyper::server::conn::{http1, http2};
use hyper::service::service_fn;
use hyper::upgrade::{OnUpgrade, Upgraded};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use nextmini_messages::RelayServer;
use sqlx::PgPool;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{AbortHandle, Id, JoinSet};
use tokio::time::{sleep, timeout};
use tokio_rustls::TlsAcceptor;
use tracing::{error, info, warn};

use super::TailnetConfig;
use super::address::user_id;
use super::entry::{Entry, Network};
use super::frame;
use super::keys::{MachineKey, NodeKey, ServerKey};
use super::messages::{
    DerpMap, KeyResponse, Login, MapRequest, RegisterRequest, RegisterResponse, User,
};
use super::noise::{Handshake, handshake};
use super::policy::Policy;
use super::state::{Answer, Operator, Tailnet};
use super::store;
use super::stream::NoiseStream;

const MAX_CONNECTIONS: usize = 600;
const MAX_UNREGISTERED: usize = 200;
const HEADERS: usize = 8 * 1024;
const BODY: usize = 64 * 1024;
const PROTOCOL: &str = "tailscale-control-protocol";
type Reply = Response<UnsyncBoxBody<Bytes, Infallible>>;
enum Action {
    Register(RegisterRequest),
    InvalidRegistration,
    Map(MapRequest),
}
type Call = (Action, oneshot::Sender<Reply>);
type Session = (NoiseStream<TokioIo<Upgraded>>, MachineKey, u16);

pub struct Server {
    listener: TcpListener,
    key: Arc<ServerKey>,
    tls: Option<TlsAcceptor>,
    relays: DerpMap,
    policy: Option<Policy>,
    key_days: Option<i32>,
    login_url: Option<String>,
}

struct Client {
    network: IpAddr,
    machine: Option<MachineKey>,
    task: AbortHandle,
}

struct Clients {
    open: Vec<Client>,
    tasks: JoinSet<()>,
    capacity: usize,
}

fn network(ip: IpAddr) -> IpAddr {
    match ip.to_canonical() {
        IpAddr::V6(ip) => IpAddr::V6(Ipv6Addr::from_bits(ip.to_bits() & (u128::MAX << 64))),
        v4 => v4,
    }
}

impl Clients {
    fn new(capacity: usize) -> Self {
        Self {
            open: Vec::new(),
            tasks: JoinSet::new(),
            capacity,
        }
    }

    fn unregistered(&self) -> impl Iterator<Item = (usize, &Client)> {
        self.open
            .iter()
            .enumerate()
            .filter(|(_, c)| c.machine.is_none())
    }

    fn displace(&mut self) -> bool {
        let mut counts = HashMap::<_, usize>::new();
        for (_, client) in self.unregistered() {
            *counts.entry(client.network).or_default() += 1;
        }
        // Arrival order makes min_by_key choose the oldest connection on a tie.
        let Some((i, _)) = self
            .unregistered()
            .min_by_key(|(_, c)| Reverse(counts[&c.network]))
        else {
            return false;
        };
        self.open.remove(i).task.abort();
        true
    }

    fn admit(&mut self, ip: IpAddr, connection: impl Future<Output = ()> + Send + 'static) {
        if (self.open.len() >= self.capacity || self.unregistered().count() >= MAX_UNREGISTERED)
            && !self.displace()
        {
            return;
        }
        self.open.push(Client {
            network: network(ip),
            machine: None,
            task: self.tasks.spawn(connection),
        });
    }

    fn set_registered(&mut self, id: Id, machine: MachineKey, registered: bool) {
        if let Some(client) = self.open.iter_mut().find(|c| c.task.id() == id) {
            client.machine = registered.then_some(machine);
            // Replacing a stream alone leaves buffered frames on the old connection.
            self.open.retain(|c| {
                if c.task.id() != id && c.machine == Some(machine) {
                    c.task.abort();
                    return false;
                }
                true
            });
            // Logout can fill the unregistered list without a new accept.
            if !registered && self.unregistered().count() > MAX_UNREGISTERED {
                self.displace();
            }
        }
    }
}

impl Server {
    pub async fn bind(config: &TailnetConfig, network: Option<&Network>) -> Result<Self> {
        let tls = config.tls()?;
        let relays = config.relays()?;
        let policy = config.policy(network)?;
        let key_days = config.node_key_days()?;
        let key = Arc::new(ServerKey::load_or_create(&config.key_file)?);
        let listener = TcpListener::bind(config.listen)
            .await
            .with_context(|| format!("Cannot bind tailnet.listen at {}", config.listen))?;
        Ok(Self {
            listener,
            key,
            tls,
            relays,
            policy,
            key_days,
            login_url: config.login_url(),
        })
    }

    /// The relay of the entry node.
    pub fn relay(&self) -> Vec<RelayServer> {
        self.relays
            .home()
            .map(|(_, servers)| servers)
            .unwrap_or_default()
    }

    pub async fn start(mut self, pool: PgPool, entry: Option<Entry>) -> Result<()> {
        if let Some(user) = entry.as_ref().and_then(|entry| entry.network.user.as_ref())
            && !store::has_user(&pool, user).await?
        {
            warn!(
                "Nobody can use the entry node yet. Run `controller tailnet-key --user {user:?}`"
            );
        }
        let state = Tailnet::start(
            pool.clone(),
            std::mem::take(&mut self.relays),
            self.policy.take(),
            self.key_days,
            entry,
        )
        .await?;
        info!(address = %self.listener.local_addr()?, "Listening for Tailscale clients");
        tokio::spawn(self.run(state, pool, MAX_CONNECTIONS));
        Ok(())
    }

    async fn run(self, state: Tailnet, pool: PgPool, capacity: usize) {
        let mut clients = Clients::new(capacity);
        let (changes, mut updates) = mpsc::channel(capacity);
        loop {
            tokio::select! {
                biased;
                Some((id, machine, registered)) = updates.recv() => clients.set_registered(id, machine, registered),
                Some(done) = clients.tasks.join_next_with_id() => {
                    let id = match done { Ok((id, ())) => id, Err(e) => e.id() };
                    clients.open.retain(|c| c.task.id() != id);
                }
                accepted = self.listener.accept() => {
                    let (socket, peer) = match accepted {
                        Ok(pair) => pair,
                        Err(e) => {
                            error!(error = %e, "Failed to accept tailnet connection");
                            sleep(Duration::from_secs(1)).await;
                            continue;
                        }
                    };
                    let (key, tls) = (self.key.clone(), self.tls.clone());
                    let (mut state, changes) = (state.clone(), changes.clone());
                    state.operator = self.login_url.as_ref().map(|prefix| Operator {
                        prefix: prefix.clone(), network: network(peer.ip()), pool: pool.clone(),
                    });
                    clients.admit(peer.ip(), async move {
                        if let Ok(Some(session)) = accept(socket, tls, &key, &state).await {
                            serve(session, state, changes).await;
                        }
                    });
                }
            }
        }
    }
}

async fn accept(
    socket: TcpStream,
    tls: Option<TlsAcceptor>,
    key: &ServerKey,
    state: &Tailnet,
) -> Result<Option<Session>> {
    timeout(Duration::from_secs(10), async {
        socket.set_nodelay(true)?;
        match tls {
            Some(tls) => upgrade(tls.accept(socket).await?, key, state).await,
            None => upgrade(socket, key, state).await,
        }
    })
    .await?
}

async fn upgrade(
    io: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    key: &ServerKey,
    state: &Tailnet,
) -> Result<Option<Session>> {
    let (tx, mut rx) = mpsc::channel(1);
    let service =
        service_fn(|req| async { Ok::<_, Infallible>(outer(req, key, &tx, state).await) });
    http1::Builder::new()
        .keep_alive(false)
        .max_header_size(HEADERS)
        .max_buf_size(HEADERS)
        .serve_connection(TokioIo::new(io), service)
        .with_upgrades()
        .await?;
    let Ok((upgrade, handshake)) = rx.try_recv() else {
        return Ok(None);
    };
    let mut io = TokioIo::new(upgrade.await?);
    io.write_all(&handshake.response).await?;
    io.flush().await?;
    let mut stream = NoiseStream::new(io, handshake.records);
    stream.authenticate().await?;
    Ok(Some((stream, handshake.machine, handshake.version)))
}

async fn login_page(pool: &PgPool, id: &str) -> Reply {
    let mut reply = match store::login_name(pool, id).await {
        Ok(Some(host)) => {
            let name = host
                .replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;")
                .replace('"', "&quot;")
                .replace('\'', "&#39;");
            let body = format!(
                "<!doctype html><title>Join the tailnet</title>\
                 <p>The machine says its name is <bdi>{name}</bdi>.</p>\
                 <p>Opening this page grants no access. As the operator, verify the requester \
                 and ID over a trusted channel. Replace NAME with the owner's name and run this command.</p>\
                 <pre>controller tailnet-approve {id} --user NAME</pre>"
            );
            response(StatusCode::OK, body)
        }
        Ok(None) => response(StatusCode::NOT_FOUND, ""),
        Err(_) => unavailable(),
    };
    let headers = reply.headers_mut();
    let policy = "default-src 'none'; frame-ancestors 'none'";
    for (name, value) in [
        ("content-type", "text/html; charset=utf-8"),
        ("cache-control", "no-store"),
        ("content-security-policy", policy),
        ("x-frame-options", "DENY"),
        ("x-content-type-options", "nosniff"),
        ("referrer-policy", "no-referrer"),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    reply
}

async fn outer(
    mut req: Request<Incoming>,
    key: &ServerKey,
    tx: &mpsc::Sender<(OnUpgrade, Handshake)>,
    state: &Tailnet,
) -> Reply {
    if req.method() == Method::POST && req.uri().path() == "/verify" {
        #[derive(serde::Deserialize)]
        struct Admission {
            #[serde(rename = "NodePublic")]
            node: NodeKey,
        }
        let body = match read_body(req.body_mut()).await {
            Ok(body) => body,
            Err(code) => return response(code, ""),
        };
        let allow = match serde_json::from_slice::<Admission>(&body) {
            Ok(request) => state.known(request.node, None).await,
            Err(_) => false,
        };
        return json(&serde_json::json!({"Allow":allow}));
    }
    if !req.body().is_end_stream() {
        return response(StatusCode::PAYLOAD_TOO_LARGE, "");
    }
    if req.method() == Method::GET
        && let Some(op) = &state.operator
        && let Some(id) = req.uri().path().strip_prefix("/login/")
    {
        return login_page(&op.pool, id).await;
    }
    match (req.method(), req.uri().path()) {
        (&Method::GET, "/key") => {
            return json(&KeyResponse {
                legacy_public_key: MachineKey::default(),
                public_key: key.public(),
            });
        }
        (&Method::POST, "/ts2021") => {}
        _ => return response(StatusCode::NOT_FOUND, ""),
    }
    let Some(init) = req
        .headers()
        .get("x-tailscale-handshake")
        .and_then(|h| BASE64.decode(h.as_bytes()).ok())
        .filter(|_| {
            req.headers()
                .get(UPGRADE)
                .is_some_and(|h| h.as_bytes().eq_ignore_ascii_case(PROTOCOL.as_bytes()))
        })
    else {
        return response(StatusCode::BAD_REQUEST, "Expected a Tailscale upgrade");
    };
    let handshake = match handshake(key, &init) {
        Ok(session) => session,
        Err(e) => return response(StatusCode::BAD_REQUEST, e.to_string()),
    };
    if tx.try_send((hyper::upgrade::on(req), handshake)).is_err() {
        return unavailable();
    }
    let mut reply = response(StatusCode::SWITCHING_PROTOCOLS, "");
    reply
        .headers_mut()
        .insert(CONNECTION, HeaderValue::from_static("upgrade"));
    reply
        .headers_mut()
        .insert(UPGRADE, HeaderValue::from_static(PROTOCOL));
    reply
}

async fn serve(
    (stream, machine, cap): Session,
    state: Tailnet,
    changes: mpsc::Sender<(Id, MachineKey, bool)>,
) {
    let (tx, mut calls) = mpsc::channel::<Call>(1);
    // Keep driving HTTP/2 while serializing registration attempts on this connection.
    let requests = async {
        let id = tokio::task::id();
        let mut registered = false;
        while let Some((req, mut reply)) = calls.recv().await {
            let interactive = matches!(&req, Action::Register(r) if state.operator.is_some()
                && r.auth.is_none() && Tailnet::is_logout(r) == Some(false));
            let joining =
                matches!(&req, Action::Register(r) if Tailnet::is_logout(r) == Some(false));
            if registered
                && interactive
                && matches!(&req, Action::Register(r) if r.followup.as_deref().is_some_and(|s| !s.is_empty()))
            {
                registered = false;
                let _ = changes.send((id, machine, false)).await;
            }
            // Returning clients can skip registration. Protect them immediately,
            // even if saving their first endpoint report has to wait for a row lock.
            if !registered && let Action::Map(map) = &req {
                if !state.known(map.node_key, Some(machine)).await {
                    let _ = reply.send(answer_for(Answer::NotFound, &state).await);
                    continue;
                }
                registered = true;
                let _ = changes.send((id, machine, true)).await;
            }
            let answer = tokio::select! {
                _ = reply.closed() => {
                    sleep(Duration::from_secs(1)).await;
                    continue;
                }
                answer = async {
                    match req {
                        Action::Register(req) => state.register(machine, cap, req).await,
                        Action::InvalidRegistration => Answer::Invalid,
                        Action::Map(req) => state.map(machine, cap, req).await,
                    }
                } => answer,
            };
            if joining && matches!(answer, Answer::Busy) {
                // Retry-After makes tailscale up exit on a transient registration failure.
                let _ = reply.send(response(StatusCode::SERVICE_UNAVAILABLE, ""));
                continue;
            }
            if matches!(answer, Answer::Registered(_) | Answer::LoggedOut)
                || (registered && matches!(answer, Answer::Link(_)))
            {
                registered = matches!(answer, Answer::Registered(_));
                let _ = changes.send((id, machine, registered)).await;
            }
            let _ = reply.send(answer_for(answer, &state).await);
        }
    };
    tokio::select! { _ = serve_http2(stream, tx) => {}, _ = requests => {} }
}

async fn serve_http2(stream: impl AsyncRead + AsyncWrite + Unpin, tx: mpsc::Sender<Call>) {
    let service = service_fn(move |req| {
        let tx = tx.clone();
        async move { Ok::<_, Infallible>(inner(req, tx).await) }
    });
    let _ = http2::Builder::new(TokioExecutor::new())
        .timer(TokioTimer::new())
        .keep_alive_interval(Duration::from_secs(30))
        .max_header_list_size(HEADERS as u32)
        .max_concurrent_streams(16)
        .serve_connection(TokioIo::new(stream), service)
        .await;
}

// Keep one bounded buffer even when a peer sends many very small frames.
async fn read_body(body: &mut Incoming) -> Result<Vec<u8>, StatusCode> {
    if body.size_hint().lower() > BODY as u64 {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    let mut bytes = Vec::new();
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame.map_err(|_| StatusCode::BAD_REQUEST)?.into_data() {
            if data.len() > BODY - bytes.len() {
                return Err(StatusCode::PAYLOAD_TOO_LARGE);
            }
            bytes.extend_from_slice(&data);
        }
    }
    Ok(bytes)
}

async fn inner(req: Request<Incoming>, tx: mpsc::Sender<Call>) -> Reply {
    let (head, mut body) = req.into_parts();
    let body = match read_body(&mut body).await {
        Ok(body) => body,
        Err(code) => return response(code, ""),
    };
    let req = match (&head.method, head.uri.path()) {
        (&Method::POST, "/machine/register") => match serde_json::from_slice(&body) {
            Ok(req) => Action::Register(req),
            Err(_) => Action::InvalidRegistration,
        },
        (&Method::POST, "/machine/map") => match serde_json::from_slice::<MapRequest>(&body) {
            Ok(req) if req.stream || req.omit_peers => Action::Map(req),
            Ok(_) => return response(StatusCode::NOT_IMPLEMENTED, ""),
            Err(_) => return response(StatusCode::BAD_REQUEST, "Invalid map request"),
        },
        _ => return response(StatusCode::NOT_IMPLEMENTED, ""),
    };
    let (reply, rx) = oneshot::channel();
    if tx.send((req, reply)).await.is_err() {
        return unavailable();
    }
    rx.await.unwrap_or_else(|_| unavailable())
}

async fn answer_for(answer: Answer, state: &Tailnet) -> Reply {
    if matches!(
        answer,
        Answer::Link(_)
            | Answer::Refused
            | Answer::MissingKey
            | Answer::Full
            | Answer::NotFound
            | Answer::Invalid
            | Answer::Failed
    ) {
        sleep(Duration::from_secs(1)).await;
    }
    match answer {
        Answer::Reported => response(StatusCode::OK, ""),
        Answer::Stream(stream) => {
            let frames = unfold((stream, state.clone()), |(mut stream, state)| async move {
                let map = stream.next(&state).await?;
                let json = serde_json::to_vec(&map).ok()?;
                let bytes = frame::encode(&json).ok()?;
                Some((Ok(Frame::data(Bytes::from(bytes))), (stream, state)))
            });
            Response::new(StreamBody::new(frames).boxed_unsync())
        }
        Answer::Registered(name) => {
            let id = user_id(&name);
            json(&RegisterResponse::Registered {
                user: User {
                    id,
                    display_name: name.clone(),
                },
                login: Login {
                    id,
                    provider: "local".into(),
                    login_name: name.clone(),
                    display_name: name,
                },
                machine_authorized: true,
            })
        }
        Answer::LoggedOut => json(&serde_json::json!({})),
        Answer::Expired => json(&serde_json::json!({"NodeKeyExpired": true})),
        Answer::Link(id) => match &state.operator {
            Some(op) => json(&serde_json::json!({"AuthURL": format!("{}{id}", op.prefix)})),
            None => unavailable(),
        },
        Answer::Refused => json(&RegisterResponse::Refused {
            error: "Invalid or expired auth key".into(),
        }),
        Answer::MissingKey => json(&RegisterResponse::Refused {
            error: "This server needs an auth key".into(),
        }),
        Answer::Full => json(&RegisterResponse::Refused {
            error: "The network has no number left for another machine. Remove one first".into(),
        }),
        Answer::Invalid => response(StatusCode::BAD_REQUEST, "Invalid registration"),
        Answer::NotFound => response(StatusCode::NOT_FOUND, ""),
        Answer::Failed => response(StatusCode::INTERNAL_SERVER_ERROR, "Registration failed"),
        Answer::Busy => unavailable(),
    }
}

fn response(status: StatusCode, body: impl Into<Bytes>) -> Reply {
    let mut response = Response::new(Full::new(body.into()).boxed_unsync());
    *response.status_mut() = status;
    response
}

fn json(value: &impl serde::Serialize) -> Reply {
    let Ok(bytes) = serde_json::to_vec(value) else {
        return response(StatusCode::INTERNAL_SERVER_ERROR, "");
    };
    let mut reply = response(StatusCode::OK, bytes);
    reply
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    reply
}

fn unavailable() -> Reply {
    let mut reply = response(StatusCode::SERVICE_UNAVAILABLE, "");
    reply
        .headers_mut()
        .insert(RETRY_AFTER, HeaderValue::from_static("1"));
    reply
}

#[cfg(test)]
mod handshake_tests {
    use super::*;
    use crate::tailnet::noise::tests::client_handshake;
    use tokio::io::AsyncReadExt;
    use tokio::time::Instant;

    fn empty_state() -> Tailnet {
        let pool = PgPool::connect_lazy_with(Default::default());
        Tailnet::spawn(pool, Default::default(), None).0
    }

    #[tokio::test(start_paused = true)]
    async fn missing_keys_wrong_machines_and_failures_wait_like_refused_keys() {
        let mut delays = Vec::new();
        for (answer, status) in [
            (Answer::MissingKey, StatusCode::OK),
            (Answer::NotFound, StatusCode::NOT_FOUND),
            (Answer::Refused, StatusCode::OK),
            (Answer::Invalid, StatusCode::BAD_REQUEST),
            (Answer::Failed, StatusCode::INTERNAL_SERVER_ERROR),
        ] {
            let start = Instant::now();
            let reply = answer_for(answer, &empty_state()).await;
            assert_eq!(reply.status(), status);
            delays.push(start.elapsed());
        }
        assert_eq!(delays, [Duration::from_secs(1); 5]);
        let start = Instant::now();
        let busy = answer_for(Answer::Busy, &empty_state()).await;
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(busy.headers()[RETRY_AFTER], "1");
    }

    #[tokio::test(start_paused = true)]
    async fn idle_http2_connections_must_answer_a_ping_after_thirty_seconds() -> Result<()> {
        let (mut client, server) = tokio::io::duplex(4096);
        let (tx, _calls) = mpsc::channel(1);
        let task = tokio::spawn(serve_http2(server, tx));
        // Send the client preface and empty SETTINGS. Leave the ping unanswered.
        client
            .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
            .await?;
        let start = Instant::now();
        timeout(Duration::from_secs(31), async {
            loop {
                let mut header = [0; 9];
                client.read_exact(&mut header).await?;
                let length = u32::from_be_bytes([0, header[0], header[1], header[2]]);
                if header[3] == 6 {
                    assert_eq!((length, header[4]), (8, 0));
                    return Ok::<_, std::io::Error>(());
                }
                client.read_exact(&mut vec![0; length as usize]).await?;
            }
        })
        .await??;
        assert_eq!(start.elapsed(), Duration::from_secs(30));
        timeout(Duration::from_secs(21), task).await??;
        Ok(())
    }

    #[tokio::test]
    async fn newcomers_replace_the_oldest_client_of_the_busiest_network() {
        for (first, second, quiet, newcomer) in [
            ("192.0.2.1", "192.0.2.1", "192.0.2.2", "192.0.2.3"),
            ("192.0.2.1", "::ffff:192.0.2.1", "192.0.2.2", "192.0.2.3"),
            (
                "2001:db8:1::1",
                "2001:db8:1::2",
                "2001:db8:1:1::1",
                "2001:db8:1:2::1",
            ),
        ] {
            for quiet_count in [0, 75] {
                let mut clients = Clients::new(MAX_CONNECTIONS);
                // The quiet network is older than either of the two other addresses.
                // Count them separately and the wrong client would be displaced.
                for i in 0..200 {
                    let ip = if i < quiet_count {
                        quiet
                    } else if i % 2 == 0 {
                        first
                    } else {
                        second
                    };
                    clients.admit(ip.parse().unwrap(), std::future::pending());
                }
                let oldest = clients.open[quiet_count].task.id();
                clients.admit(newcomer.parse().unwrap(), std::future::pending());
                assert_eq!(clients.open.len(), 200);
                assert_eq!(
                    clients.open.last().unwrap().network,
                    network(newcomer.parse().unwrap())
                );
                let ended = timeout(Duration::from_secs(2), clients.tasks.join_next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap_err();
                assert!(ended.is_cancelled());
                assert_eq!(ended.id(), oldest);
            }
        }
    }

    #[tokio::test]
    async fn six_hundred_registered_connections_leave_no_room_for_a_newcomer() {
        let ip = IpAddr::from([192, 0, 2, 1]);
        let mut clients = Clients::new(MAX_CONNECTIONS);
        for i in 0..600 {
            clients.admit(ip, std::future::pending());
            let id = clients.open[i].task.id();
            let mut machine = MachineKey::default();
            machine.0[..2].copy_from_slice(&(i as u16).to_le_bytes());
            clients.set_registered(id, machine, true);
        }
        clients.admit(ip, std::future::pending());
        assert_eq!(clients.open.len(), 600);
        assert!(clients.open.iter().all(|c| c.machine.is_some()));
    }

    #[tokio::test]
    async fn displacement_releases_the_unfinished_body_handler() -> Result<()> {
        let mut clients = Clients::new(1);
        let (io, server) = tokio::io::duplex(8192);
        let (tx, mut calls) = mpsc::channel(1);
        clients.admit("192.0.2.1".parse()?, serve_http2(server, tx));
        let (mut client, driver) = h2::client::handshake(io).await?;
        let driver = tokio::spawn(driver);
        let request = Request::post("https://local/machine/register").body(())?;
        let (response, mut body) = client.send_request(request, false)?;
        body.send_data(Bytes::from_static(b"{"), false)?;
        // A response on another stream confirms the server has processed the first headers.
        let request = Request::post("https://local/other").body(())?;
        let (other, _) = client.send_request(request, true)?;
        assert_eq!(other.await?.status(), StatusCode::NOT_IMPLEMENTED);
        // One sender belongs to the service, the other to the unfinished request.
        assert_eq!(calls.sender_strong_count(), 2);
        clients.admit("192.0.2.2".parse()?, std::future::pending());
        timeout(Duration::from_secs(2), async {
            assert!(response.await.is_err());
            assert!(calls.recv().await.is_none());
            let _ = driver.await.unwrap();
        })
        .await?;
        Ok(())
    }

    pub(super) fn upgrade_request(init: &[u8]) -> String {
        format!(
            "POST /ts2021 HTTP/1.1\r\nHost: local\r\nConnection: Upgrade\r\nUpgrade: tailscale-control-protocol\r\nX-Tailscale-Handshake: {}\r\n\r\n",
            BASE64.encode(init)
        )
    }

    #[tokio::test(start_paused = true)]
    async fn unfinished_relay_admission_shares_the_handshake_deadline() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut client = TcpStream::connect(listener.local_addr()?).await?;
        let (socket, _) = listener.accept().await?;
        client
            .write_all(b"POST /verify HTTP/1.1\r\nHost: local\r\nContent-Length: 12\r\n\r\n{")
            .await?;
        let start = Instant::now();
        assert!(
            accept(socket, None, &ServerKey::generate()?, &empty_state())
                .await
                .is_err()
        );
        assert_eq!(start.elapsed(), Duration::from_secs(10));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn silence_during_upgrade_and_noise_shares_one_deadline() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let key = ServerKey::generate()?;
        let state = empty_state();
        for initiate in [false, true] {
            let mut client = TcpStream::connect(listener.local_addr()?).await?;
            let (socket, _) = listener.accept().await?;
            let start = Instant::now();
            let session = accept(socket, None, &key, &state);
            tokio::pin!(session);
            assert!(futures_util::poll!(&mut session).is_pending());
            if initiate {
                // Time spent waiting for the upgrade must count against the first record.
                tokio::time::advance(Duration::from_secs(7)).await;
                let (init, _) = client_handshake(key.public(), 1);
                client.write_all(upgrade_request(&init).as_bytes()).await?;
            }
            assert!(session.await.is_err());
            assert_eq!(start.elapsed(), Duration::from_secs(10));
            let mut data = vec![];
            client.read_to_end(&mut data).await?;
            assert_eq!(data.starts_with(b"HTTP/1.1 101"), initiate);
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn silence_during_tls_and_a_cut_client_hello_are_bounded() -> anyhow::Result<()> {
        use tokio_rustls::rustls::{
            ServerConfig, crypto::aws_lc_rs, pki_types::PrivatePkcs8KeyDer,
        };

        let pair = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])?;
        let tls = ServerConfig::builder_with_provider(aws_lc_rs::default_provider().into())
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(
                vec![pair.cert.der().clone()],
                PrivatePkcs8KeyDer::from(pair.signing_key.serialize_der()).into(),
            )?;
        let tls = TlsAcceptor::from(Arc::new(tls));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let key = ServerKey::generate()?;
        let state = empty_state();
        let _silent = TcpStream::connect(listener.local_addr()?).await?;
        let (socket, _) = listener.accept().await?;
        let start = Instant::now();
        assert!(
            accept(socket, Some(tls.clone()), &key, &state)
                .await
                .is_err()
        );
        assert_eq!(start.elapsed(), Duration::from_secs(10));

        tokio::time::resume();
        let mut client = TcpStream::connect(listener.local_addr()?).await?;
        let (socket, _) = listener.accept().await?;
        client.write_all(&[22, 3, 1, 0]).await?;
        client.shutdown().await?;
        let cut = accept(socket, Some(tls), &key, &state);
        assert!(timeout(Duration::from_secs(2), cut).await?.is_err());
        Ok(())
    }
}

#[cfg(all(test, feature = "postgres-tests"))]
mod tests;
