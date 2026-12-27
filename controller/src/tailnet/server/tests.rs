use super::*;
use crate::tailnet::{
    keys::NodeKey,
    noise::tests::client_handshake,
    store::{self, KeyOptions},
};
use h2::client::SendRequest;
use serde_json::{Value, json};
use std::net::SocketAddr;
use tokio::io::AsyncReadExt;
use tokio::time::Instant;

async fn listen(pool: &PgPool) -> (SocketAddr, MachineKey) {
    store::create_tables(pool).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let key = Arc::new(ServerKey::generate().unwrap());
    let public = key.public();
    let state = Tailnet::start(pool.clone()).await.unwrap();
    tokio::spawn(
        Server {
            listener,
            tls: None,
            key,
        }
        .run(state),
    );
    (addr, public)
}

async fn outer(addr: SocketAddr, request: &str) -> String {
    let mut socket = TcpStream::connect(addr).await.unwrap();
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    // Closing with unread input after a 431 can reset the socket after the reply.
    if let Err(e) = socket.read_to_end(&mut response).await {
        assert_eq!(e.kind(), std::io::ErrorKind::ConnectionReset);
        assert!(response.starts_with(b"HTTP/1.1 431"));
    }
    String::from_utf8(response).unwrap()
}

const GET_KEY: &str = "GET /key?v=148 HTTP/1.1\r\nHost: local\r\n\r\n";

async fn client((addr, server): (SocketAddr, MachineKey), n: u8) -> SendRequest<Bytes> {
    let (io, records) = upgrade_client(addr, server, n).await;
    io.set_nodelay(true).unwrap();
    let (client, conn) = h2::client::handshake(NoiseStream::new(io, records))
        .await
        .unwrap();
    tokio::spawn(conn);
    client
}

fn upgrade_request(init: &[u8]) -> String {
    format!(
        "POST /ts2021 HTTP/1.1\r\nHost: local\r\nConnection: Upgrade\r\nUpgrade: tailscale-control-protocol\r\nX-Tailscale-Handshake: {}\r\n\r\n",
        BASE64.encode(init)
    )
}

async fn upgrade_client(
    addr: SocketAddr,
    server: MachineKey,
    n: u8,
) -> (TcpStream, crate::tailnet::record::Records) {
    let (init, finish) = client_handshake(server, n);
    let mut io = TcpStream::connect(addr).await.unwrap();
    io.write_all(upgrade_request(&init).as_bytes())
        .await
        .unwrap();
    let mut headers = vec![];
    while !headers.ends_with(b"\r\n\r\n") {
        headers.push(io.read_u8().await.unwrap());
        assert!(headers.len() <= 8192);
    }
    let headers = std::str::from_utf8(&headers).unwrap().to_ascii_lowercase();
    assert!(
        headers.starts_with("http/1.1 101")
            && headers.contains("upgrade: tailscale-control-protocol")
    );
    let mut response = [0; 51];
    io.read_exact(&mut response).await.unwrap();
    (io, finish(&response))
}

async fn post(client: &SendRequest<Bytes>, path: &str, body: Vec<u8>) -> (StatusCode, Vec<u8>) {
    let request = Request::post(format!("https://local{path}"))
        .body(())
        .unwrap();
    let (answer, mut tx) = client
        .clone()
        .ready()
        .await
        .unwrap()
        .send_request(request, false)
        .unwrap();
    tx.send_data(body.into(), true).unwrap();
    let mut answer = answer.await.unwrap();
    let mut response = Vec::new();
    while let Some(data) = answer.body_mut().data().await {
        response.extend_from_slice(&data.unwrap());
    }
    (answer.status(), response)
}

fn request(n: u8, key: &str) -> Value {
    json!({"NodeKey":NodeKey([n;32]), "Auth":{"AuthKey":key}, "Hostinfo":{"Hostname":"box"}})
}

async fn register(client: &SendRequest<Bytes>, request: Value, code: StatusCode) -> Value {
    let (status, response) = post(
        client,
        "/machine/register",
        serde_json::to_vec(&request).unwrap(),
    )
    .await;
    assert_eq!(status, code);
    if status == StatusCode::OK {
        serde_json::from_slice(&response).unwrap()
    } else {
        Value::Null
    }
}

#[sqlx::test]
async fn stock_paths_register_reconnect_rotate_and_log_out(pool: PgPool) -> anyhow::Result<()> {
    let endpoint = listen(&pool).await;
    let (addr, public) = endpoint;
    let keys = outer(addr, GET_KEY).await;
    assert!(keys.starts_with("HTTP/1.1 200"));
    let body: Value = serde_json::from_str(keys.split_once("\r\n\r\n").unwrap().1)?;
    assert!(body["publicKey"] == public.to_string());
    assert!(body["legacyPublicKey"] == MachineKey::default().to_string());
    assert!(
        outer(addr, &GET_KEY.replace("/key", "/machine/register"))
            .await
            .starts_with("HTTP/1.1 404")
    );
    let a = client(endpoint, 1).await;
    let key = store::create_key(&pool, KeyOptions::new("alice"))
        .await?
        .into_string();
    let ok = StatusCode::OK;
    let response = register(&a, request(1, &key), ok).await;
    assert_eq!(response["MachineAuthorized"], true);
    assert_eq!(
        response["User"]["ID"],
        crate::tailnet::address::user_id("alice")
    );
    assert_eq!(response["Login"]["LoginName"], "alice");
    assert_eq!(a.current_max_send_streams(), 16);
    let (code, body) = post(&a, "/machine/map", b"{}".to_vec()).await;
    assert_eq!(code, StatusCode::NOT_IMPLEMENTED);
    assert!(String::from_utf8(body)?.contains("map"));
    assert_eq!(
        post(&a, "/key", vec![]).await.0,
        StatusCode::NOT_IMPLEMENTED
    );
    drop(a);
    let a = client(endpoint, 1).await;
    assert_eq!(register(&a, request(1, &key), ok).await, response);
    let b = client(endpoint, 55).await;
    register(&b, request(1, &key), StatusCode::NOT_FOUND).await;
    let rotate = json!({"NodeKey":NodeKey([2;32]), "OldNodeKey": NodeKey([1;32])});
    assert_eq!(register(&a, rotate, ok).await, response);
    let logout = json!({"NodeKey":NodeKey([2;32]),"Expiry":"1969-12-31T19:02:03-05:00"});
    register(&b, logout.clone(), StatusCode::NOT_FOUND).await;
    assert_eq!(store::load_nodes(&pool).await?.len(), 1);
    register(&a, logout, ok).await;
    assert!(store::load_nodes(&pool).await?.is_empty());
    Ok(())
}

#[sqlx::test]
async fn one_grant_wins_and_all_bad_keys_get_the_same_delayed_error(
    pool: PgPool,
) -> anyhow::Result<()> {
    let endpoint = listen(&pool).await;
    let (a, b) = tokio::join!(client(endpoint, 1), client(endpoint, 55));
    let key = store::create_key(&pool, KeyOptions::new("alice"))
        .await?
        .into_string();
    let ok = StatusCode::OK;
    let start = Instant::now();
    let (a1, b1) = tokio::join!(
        register(&a, request(1, &key), ok),
        register(&b, request(2, &key), ok)
    );
    assert!(start.elapsed() >= Duration::from_secs(1));
    assert_ne!(
        a1["MachineAuthorized"] == true,
        b1["MachineAuthorized"] == true
    );
    assert_eq!(store::load_nodes(&pool).await?.len(), 1);
    let refused = if a1["Error"].is_string() { a1 } else { b1 };
    assert!(refused["Error"].as_str().unwrap().contains("auth key"));
    let mut expired = KeyOptions::new("alice");
    expired.lifetime = Duration::ZERO;
    let expired = store::create_key(&pool, expired).await?.into_string();
    let start = Instant::now();
    let (x, y) = tokio::join!(
        register(&a, request(3, "wrong"), ok),
        register(&a, request(4, &expired), ok)
    );
    assert!(start.elapsed() >= Duration::from_secs(2));
    assert_eq!(x, refused);
    assert_eq!(y, refused);
    let missing = register(&a, json!({"NodeKey":NodeKey([8;32])}), ok).await;
    assert_eq!(missing["Error"], "This server needs an auth key");
    Ok(())
}

#[sqlx::test]
async fn discovery_rejects_oversized_http1_bodies(pool: PgPool) {
    let (addr, _) = listen(&pool).await;
    let request = "GET /key HTTP/1.1\r\nHost: local\r\nContent-Length: 1048577\r\n\r\n";
    assert!(outer(addr, request).await.starts_with("HTTP/1.1 413"));
    let chunked = format!(
        "GET /key HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\n\r\n100001\r\n{}\r\n0\r\n\r\n",
        "a".repeat(1024 * 1024 + 1)
    );
    assert!(outer(addr, &chunked).await.starts_with("HTTP/1.1 413"));
}

#[sqlx::test]
async fn handshake_and_http_limits_leave_the_listener_usable(pool: PgPool) -> anyhow::Result<()> {
    let endpoint = listen(&pool).await;
    let (addr, server) = endpoint;
    let mut init = [0; 101];
    init[..5].copy_from_slice(&[0, 147, 1, 0, 96]);
    let version = outer(addr, &upgrade_request(&init)).await;
    assert!(version.contains("148"));
    assert!(
        outer(addr, &upgrade_request(&[0; 96]))
            .await
            .starts_with("HTTP/1.1 400")
    );
    let huge = format!(
        "GET /key HTTP/1.1\r\nHost: local\r\nX: {}\r\n\r\n",
        "a".repeat(8192)
    );
    assert!(outer(addr, &huge).await.starts_with("HTTP/1.1 431"));
    let a = client(endpoint, 1).await;
    let req = Request::post("https://local/machine/register")
        .header("x", "a".repeat(8192))
        .body(())?;
    let (response, _) = a.clone().ready().await?.send_request(req, true)?;
    assert_eq!(
        response.await?.status(),
        StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE
    );
    let path = "/machine/register";
    assert_eq!(
        post(&a, path, vec![0; 1024 * 1024 + 1]).await.0,
        StatusCode::PAYLOAD_TOO_LARGE
    );
    assert_eq!(
        post(&a, path, vec![0; 1024 * 1024]).await.0,
        StatusCode::BAD_REQUEST
    );
    let mut invalid = request(1, "invalid");
    invalid["Hostinfo"]["Hostname"] = Value::String("x".repeat(256));
    register(&a, invalid, StatusCode::BAD_REQUEST).await;
    let key = store::create_key(&pool, KeyOptions::new("alice"))
        .await?
        .into_string();
    for prefix in [
        b"" as &[u8],
        b"POST /ts2021 HTTP/1.1\r\n",
        b"GET /key HTTP/1.1\r\n",
    ] {
        let mut cut = TcpStream::connect(addr).await?;
        cut.write_all(prefix).await?;
    }
    let (init, _) = client_handshake(server, 1);
    let mut cut = TcpStream::connect(addr).await?;
    cut.write_all(upgrade_request(&init).as_bytes()).await?;
    drop(cut);
    for prefix in [b"" as &[u8], &[4, 0], &[4, 0, 19, 1, 2], &[4, 0, 0]] {
        let (mut cut, _) = upgrade_client(addr, server, 1).await;
        cut.write_all(prefix).await?;
    }
    let (mut io, mut records) = upgrade_client(addr, server, 1).await;
    let mut wire = Vec::new();
    records.encode(b"PRI * HTTP/2.", &mut wire)?;
    io.write_all(&wire).await?;
    drop(io);
    let partial = client(endpoint, 1).await;
    let req = Request::post("https://local/machine/register").body(())?;
    let (response, mut body) = partial.clone().ready().await?.send_request(req, false)?;
    body.send_data(serde_json::to_vec(&request(1, &key))?.into(), false)?;
    // Confirm that the incomplete request hasn't stopped the other streams.
    assert_eq!(
        post(&partial, "/other", b"{}".to_vec()).await.0,
        StatusCode::NOT_IMPLEMENTED
    );
    drop((partial, response, body));
    assert!(store::load_nodes(&pool).await?.is_empty());
    assert_eq!(
        register(&a, request(2, &key), StatusCode::OK).await["MachineAuthorized"],
        true
    );
    store::drop_tables(&pool).await?;
    let (status, text) = post(&a, path, serde_json::to_vec(&request(3, &key))?).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let text = String::from_utf8(text)?;
    assert!(!text.contains(&key) && !text.contains("tailnet_nodes"));
    Ok(())
}

#[sqlx::test]
async fn only_unregistered_connections_count_against_the_address(
    pool: PgPool,
) -> anyhow::Result<()> {
    let endpoint = listen(&pool).await;
    let a = client(endpoint, 1).await;
    let mut open = Vec::new();
    for _ in 1..100 {
        open.push(TcpStream::connect(endpoint.0).await?);
    }
    let busy = outer(endpoint.0, GET_KEY).await.to_ascii_lowercase();
    assert!(busy.starts_with("http/1.1 503") && busy.contains("retry-after:"));
    // Silent clients waiting to be refused must not stall the listener.
    for _ in 0..100 {
        open.push(TcpStream::connect(endpoint.0).await?);
    }
    let reply = timeout(Duration::from_secs(2), outer(endpoint.0, GET_KEY)).await?;
    assert!(reply.starts_with("HTTP/1.1 503"));
    let key = store::create_key(&pool, KeyOptions::new("alice"))
        .await?
        .into_string();
    register(&a, request(1, &key), StatusCode::OK).await;
    let reply = timeout(Duration::from_secs(2), outer(endpoint.0, GET_KEY)).await?;
    assert!(reply.starts_with("HTTP/1.1 200"));
    let logout = json!({"NodeKey":NodeKey([1;32]),"Expiry":"1970-01-01T00:02:03Z"});
    register(&a, logout, StatusCode::OK).await;
    assert!(outer(endpoint.0, GET_KEY).await.starts_with("HTTP/1.1 503"));
    assert!(!full(999, 99) && full(1000, 0) && full(0, 100));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn silence_during_upgrade_or_first_record_has_a_single_ten_second_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let key = ServerKey::generate().unwrap();
    let addr = listener.local_addr().unwrap();
    for initiate in [false, true] {
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (socket, _) = listener.accept().await.unwrap();
        if initiate {
            let (init, _) = client_handshake(key.public(), 1);
            client
                .write_all(upgrade_request(&init).as_bytes())
                .await
                .unwrap();
            socket.readable().await.unwrap();
        }
        let start = Instant::now();
        assert!(accept(socket, None, &key, false).await.is_err());
        assert_eq!(start.elapsed(), Duration::from_secs(10));
        let mut data = vec![];
        client.read_to_end(&mut data).await.unwrap();
        assert_eq!(data.starts_with(b"HTTP/1.1 101"), initiate);
    }
}
