//! HTTP/1 handles discovery and the upgrade. Only authenticated Noise records carry HTTP/2.

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use data_encoding::BASE64;
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Incoming};
use hyper::header::{CONNECTION, CONTENT_TYPE, HeaderValue, RETRY_AFTER, UPGRADE};
use hyper::server::conn::{http1, http2};
use hyper::service::service_fn;
use hyper::upgrade::{OnUpgrade, Upgraded};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use sqlx::PgPool;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{Id, JoinHandle, JoinSet};
use tokio::time::{sleep, timeout};
use tokio_rustls::TlsAcceptor;
use tracing::{error, info};

use super::TailnetConfig;
use super::address::user_id;
use super::keys::{MachineKey, ServerKey};
use super::messages::{KeyResponse, Login, RegisterRequest, RegisterResponse, User};
use super::noise::{Handshake, handshake};
use super::state::{Answer, Tailnet};
use super::stream::NoiseStream;

const HEADERS: usize = 8 * 1024;
const BODY: usize = 64 * 1024;
const PROTOCOL: &str = "tailscale-control-protocol";
type Reply = Response<Full<Bytes>>;
type Call = (RegisterRequest, oneshot::Sender<Reply>);
type Session = (NoiseStream<TokioIo<Upgraded>>, MachineKey, u16);

pub struct Server {
    listener: TcpListener,
    key: Arc<ServerKey>,
    tls: Option<TlsAcceptor>,
}

fn full(total: usize, unregistered: usize) -> bool {
    total >= 1000 || unregistered >= 100
}

impl Server {
    pub async fn bind(config: &TailnetConfig) -> Result<Self> {
        let tls = config.tls()?;
        let key = Arc::new(ServerKey::load_or_create(&config.key_file)?);
        let listener = TcpListener::bind(config.listen)
            .await
            .with_context(|| format!("Cannot bind tailnet.listen at {}", config.listen))?;
        Ok(Self { listener, key, tls })
    }

    pub async fn start(self, pool: PgPool) -> Result<()> {
        let state = Tailnet::start(pool).await?;
        info!(address = %self.listener.local_addr()?, "Listening for Tailscale clients");
        tokio::spawn(self.run(state));
        Ok(())
    }

    async fn run(self, state: Tailnet) {
        let mut connections = JoinSet::new();
        let mut refusing = VecDeque::<JoinHandle<()>>::new();
        let mut clients = HashMap::<Id, (IpAddr, bool)>::new();
        let (changes, mut updates) = mpsc::channel(1000);
        loop {
            tokio::select! {
                biased;
                Some((id, registered)) = updates.recv() => {
                    if let Some(client) = clients.get_mut(&id) {
                        client.1 = registered;
                    }
                }
                Some(done) = connections.join_next_with_id() => {
                    let id = match done { Ok((id, ())) => id, Err(e) => e.id() };
                    clients.remove(&id);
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
                    let ip = peer.ip().to_canonical();
                    let pending = clients.values().filter(|c| **c == (ip, false)).count();
                    let (key, tls) = (self.key.clone(), self.tls.clone());
                    if full(clients.len(), pending) {
                        // A 503 still requires TLS and HTTP. Retire the oldest refusal
                        // instead of stalling the listener on clients that stay silent.
                        if refusing.len() == 100 && let Some(oldest) = refusing.pop_front() {
                            oldest.abort();
                        }
                        refusing.push_back(tokio::spawn(async move {
                            let _ = accept(socket, tls, &key, true).await;
                        }));
                        continue;
                    }
                    let (state, changes) = (state.clone(), changes.clone());
                    let handle = connections.spawn(async move {
                        if let Ok(Some(session)) = accept(socket, tls, &key, false).await {
                            serve(session, state, changes).await;
                        }
                    });
                    clients.insert(handle.id(), (ip, false));
                }
            }
        }
    }
}

async fn accept(
    socket: TcpStream,
    tls: Option<TlsAcceptor>,
    key: &ServerKey,
    busy: bool,
) -> Result<Option<Session>> {
    timeout(Duration::from_secs(10), async {
        socket.set_nodelay(true)?;
        match tls {
            Some(tls) => upgrade(tls.accept(socket).await?, key, busy).await,
            None => upgrade(socket, key, busy).await,
        }
    })
    .await?
}

async fn upgrade(
    io: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    key: &ServerKey,
    busy: bool,
) -> Result<Option<Session>> {
    let (tx, mut rx) = mpsc::channel(1);
    let service = service_fn(|req| {
        let reply = if busy {
            unavailable()
        } else {
            outer(req, key, &tx)
        };
        std::future::ready(Ok::<_, Infallible>(reply))
    });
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

fn outer(
    req: Request<Incoming>,
    key: &ServerKey,
    tx: &mpsc::Sender<(OnUpgrade, Handshake)>,
) -> Reply {
    if !req.body().is_end_stream() {
        return response(StatusCode::PAYLOAD_TOO_LARGE, "");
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

async fn serve((stream, machine, cap): Session, state: Tailnet, changes: mpsc::Sender<(Id, bool)>) {
    let (tx, mut calls) = mpsc::channel::<Call>(1);
    // Keep driving HTTP/2 while serializing registration attempts on this connection.
    let registrations = async {
        while let Some((req, mut reply)) = calls.recv().await {
            let answer = tokio::select! {
                _ = reply.closed() => continue,
                answer = state.register(machine, cap, req) => answer,
            };
            if matches!(answer, Answer::Registered(_) | Answer::LoggedOut) {
                let registered = matches!(answer, Answer::Registered(_));
                let _ = changes.send((tokio::task::id(), registered)).await;
            }
            let _ = reply.send(registration(answer).await);
        }
    };
    tokio::select! { _ = serve_http2(stream, tx) => {}, _ = registrations => {} }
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
    match (&head.method, head.uri.path()) {
        (&Method::POST, "/machine/register") => {}
        (&Method::POST, "/machine/map") => {
            return response(
                StatusCode::NOT_IMPLEMENTED,
                "Peer maps are not available yet",
            );
        }
        _ => return response(StatusCode::NOT_IMPLEMENTED, ""),
    }
    let Ok(req) = serde_json::from_slice(&body) else {
        return response(StatusCode::BAD_REQUEST, "Invalid registration");
    };
    let (reply, rx) = oneshot::channel();
    if tx.send((req, reply)).await.is_err() {
        return unavailable();
    }
    rx.await.unwrap_or_else(|_| unavailable())
}

async fn registration(answer: Answer) -> Reply {
    if matches!(
        answer,
        Answer::Refused | Answer::MissingKey | Answer::NotFound
    ) {
        sleep(Duration::from_secs(1)).await;
    }
    match answer {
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
        Answer::Refused => json(&RegisterResponse::Refused {
            error: "Invalid or expired auth key".into(),
        }),
        Answer::MissingKey => json(&RegisterResponse::Refused {
            error: "This server needs an auth key".into(),
        }),
        Answer::Invalid => response(StatusCode::BAD_REQUEST, "Invalid registration"),
        Answer::NotFound => response(StatusCode::NOT_FOUND, ""),
        Answer::Failed => response(StatusCode::INTERNAL_SERVER_ERROR, "Registration failed"),
        Answer::Busy => unavailable(),
    }
}

fn response(status: StatusCode, body: impl Into<Bytes>) -> Reply {
    let mut response = Response::new(Full::new(body.into()));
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

    #[tokio::test(start_paused = true)]
    async fn missing_keys_and_wrong_machines_wait_like_refused_keys() {
        let mut delays = Vec::new();
        for (answer, status) in [
            (Answer::MissingKey, StatusCode::OK),
            (Answer::NotFound, StatusCode::NOT_FOUND),
            (Answer::Refused, StatusCode::OK),
        ] {
            let start = Instant::now();
            let reply = registration(answer).await;
            assert_eq!(reply.status(), status);
            delays.push(start.elapsed());
        }
        assert_eq!(delays, [Duration::from_secs(1); 3]);
        let start = Instant::now();
        let busy = registration(Answer::Busy).await;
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

    pub(super) fn upgrade_request(init: &[u8]) -> String {
        format!(
            "POST /ts2021 HTTP/1.1\r\nHost: local\r\nConnection: Upgrade\r\nUpgrade: tailscale-control-protocol\r\nX-Tailscale-Handshake: {}\r\n\r\n",
            BASE64.encode(init)
        )
    }

    #[tokio::test(start_paused = true)]
    async fn silence_during_upgrade_and_noise_shares_one_deadline() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let key = ServerKey::generate()?;
        for initiate in [false, true] {
            let mut client = TcpStream::connect(listener.local_addr()?).await?;
            let (socket, _) = listener.accept().await?;
            let start = Instant::now();
            let session = accept(socket, None, &key, false);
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
        let _silent = TcpStream::connect(listener.local_addr()?).await?;
        let (socket, _) = listener.accept().await?;
        let start = Instant::now();
        assert!(
            accept(socket, Some(tls.clone()), &key, false)
                .await
                .is_err()
        );
        assert_eq!(start.elapsed(), Duration::from_secs(10));

        tokio::time::resume();
        let mut client = TcpStream::connect(listener.local_addr()?).await?;
        let (socket, _) = listener.accept().await?;
        client.write_all(&[22, 3, 1, 0]).await?;
        client.shutdown().await?;
        let cut = accept(socket, Some(tls), &key, false);
        assert!(timeout(Duration::from_secs(2), cut).await?.is_err());
        Ok(())
    }
}

#[cfg(all(test, feature = "postgres-tests"))]
mod tests;
