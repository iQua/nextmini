use super::handshake_tests::upgrade_request;
use super::*;
use crate::tailnet::noise::tests::client_handshake;
use crate::tailnet::{
    frame,
    keys::{DiscoKey, NodeKey},
    store::{self, KeyOptions, wait_for_blocked_query},
};
use h2::{RecvStream, client::SendRequest};
use serde_json::{Value, json};
use std::net::SocketAddr;
use tokio::io::AsyncReadExt;
use tokio::time::Instant;

async fn listen(pool: &PgPool) -> (SocketAddr, MachineKey) {
    listen_with_capacity(pool, MAX_CONNECTIONS).await
}

async fn listen_with_capacity(pool: &PgPool, capacity: usize) -> (SocketAddr, MachineKey) {
    listen_with_login(pool, capacity, None).await
}

async fn listen_with_login(
    pool: &PgPool,
    capacity: usize,
    login: Option<&str>,
) -> (SocketAddr, MachineKey) {
    store::create_tables(pool).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let key = Arc::new(ServerKey::generate().unwrap());
    let public = key.public();
    let state = Tailnet::start(pool.clone(), Default::default(), None, None, None)
        .await
        .unwrap();
    tokio::spawn(
        Server {
            listener,
            tls: None,
            key,
            relays: Default::default(),
            policy: None,
            key_days: None,
            login_url: login.map(str::to_owned),
        }
        .run(state, pool.clone(), capacity),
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

async fn send(client: &SendRequest<Bytes>, path: &str, body: Vec<u8>) -> Response<RecvStream> {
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
    answer.await.unwrap()
}

async fn post(client: &SendRequest<Bytes>, path: &str, body: Vec<u8>) -> (StatusCode, Vec<u8>) {
    let mut answer = send(client, path, body).await;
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

const MAP: &str = "/machine/map";

async fn join(
    pool: &PgPool,
    endpoint: (SocketAddr, MachineKey),
    n: u8,
    user: &str,
) -> SendRequest<Bytes> {
    let key = store::create_key(pool, KeyOptions::new(user))
        .await
        .unwrap()
        .into_string();
    let c = client(endpoint, n).await;
    assert_eq!(
        register(&c, request(n, &key), StatusCode::OK).await["MachineAuthorized"],
        true
    );
    c
}

async fn maps(client: &SendRequest<Bytes>, n: u8) -> RecvStream {
    let request =
        json!({"NodeKey": NodeKey([n; 32]), "Stream":true, "KeepAlive":true, "Compress":"zstd"});
    let answer = send(client, MAP, serde_json::to_vec(&request).unwrap()).await;
    assert_eq!(answer.status(), StatusCode::OK);
    answer.into_body()
}

// Reassemble a map frame across DATA fragments. These test maps fit in one raw block.
async fn read_map(body: &mut RecvStream) -> Value {
    let mut wire = Vec::new();
    while wire.len() < 4
        || wire.len() < 4 + u32::from_le_bytes(wire[..4].try_into().unwrap()) as usize
    {
        let chunk = body.data().await.unwrap().unwrap();
        body.flow_control().release_capacity(chunk.len()).unwrap();
        wire.extend_from_slice(&chunk);
    }
    let data = &wire[16..];
    assert!(wire == frame::encode(data).unwrap());
    serde_json::from_slice(data).unwrap()
}

async fn report(c: &SendRequest<Bytes>, relay: i64) {
    let endpoints: Vec<_> = (1..=64).map(|port| format!("192.0.2.2:{port}")).collect();
    let req = json!({
        "NodeKey":NodeKey([2;32]), "DiscoKey":DiscoKey([3;32]), "OmitPeers":true,
        "Endpoints": endpoints, "Hostinfo":{"Hostname":"travel", "OS":"linux",
        "NetInfo":{"PreferredDERP":relay}, "BackendLogID":"private"}
    });
    let (status, body) = post(c, MAP, serde_json::to_vec(&req).unwrap()).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.is_empty());
}

// The client accepts headers but grants no DATA credit until the test resumes it.
async fn stalled(
    endpoint: (SocketAddr, MachineKey),
    n: u8,
) -> (SendRequest<Bytes>, RecvStream, oneshot::Sender<()>) {
    let (io, records) = upgrade_client(endpoint.0, endpoint.1, n).await;
    io.set_nodelay(true).unwrap();
    let (c, mut conn) = h2::client::Builder::new()
        .initial_window_size(0)
        .handshake(NoiseStream::new(io, records))
        .await
        .unwrap();
    let (resume, ready) = oneshot::channel();
    tokio::spawn(async move {
        tokio::select! {
            _ = &mut conn => return,
            result = ready => if result.is_err() { return; }
        }
        conn.set_initial_window_size(65535).unwrap();
        let _ = conn.await;
    });
    let stream = maps(&c, n).await;
    (c, stream, resume)
}

#[sqlx::test]
async fn a_stalled_reader_catches_up_in_one_answer_while_others_keep_receiving_changes(
    pool: PgPool,
) -> Result<()> {
    let endpoint = listen(&pool).await;
    let a = join(&pool, endpoint, 1, "alice").await;
    let b = join(&pool, endpoint, 2, "alice").await;
    let c = join(&pool, endpoint, 3, "alice").await;
    let mut fast = maps(&c, 3).await;
    read_map(&mut fast).await;
    drop(a);
    let (_a, mut slow, resume) = stalled(endpoint, 1).await;
    assert_eq!(read_map(&mut fast).await["PeersChanged"][0]["ID"], 1);
    for relay in 1..=8 {
        report(&b, relay).await;
        assert_eq!(
            read_map(&mut fast).await["PeersChanged"][0]["HomeDERP"],
            relay
        );
    }
    assert_eq!(slow.flow_control().used_capacity(), 0);
    resume.send(()).unwrap();
    read_map(&mut slow).await;
    let latest = read_map(&mut slow).await;
    assert_eq!(latest["PeersChanged"].as_array().unwrap().len(), 1);
    assert_eq!(latest["PeersChanged"][0]["HomeDERP"], 8);

    // Keep both reports in one batch even if a socket or PostgreSQL takes time.
    let (resume, wait) = oneshot::channel::<()>();
    let hold = tokio::task::spawn_blocking(move || wait.blocking_recv());
    tokio::time::pause();
    report(&b, 9).await;
    report(&b, 10).await;
    tokio::time::resume();
    resume.send(()).unwrap();
    hold.await??;
    for stream in [&mut fast, &mut slow] {
        assert_eq!(read_map(stream).await["PeersChanged"][0]["HomeDERP"], 10);
    }
    Ok(())
}

#[sqlx::test]
async fn a_returning_machine_replaces_its_unread_streams_and_leaves_room_for_peers(
    pool: PgPool,
) -> Result<()> {
    let endpoint = listen_with_capacity(&pool, 4).await;
    drop(join(&pool, endpoint, 1, "alice").await);
    let mut connections = Vec::new();
    for _ in 0..4 {
        let (c, first, resume) = stalled(endpoint, 1).await;
        let mut streams = vec![first];
        for _ in 1..16 {
            streams.push(maps(&c, 1).await);
        }
        connections.push((c, streams, resume));
    }
    // Each driver drops its resume receiver when the listener closes its socket.
    let ((_, _, newest), older) = connections.split_last_mut().unwrap();
    for (_, _, resume) in older {
        timeout(Duration::from_secs(2), resume.closed()).await?;
    }
    let b = join(&pool, endpoint, 2, "alice").await;
    let mut updates = maps(&b, 2).await;
    assert_eq!(read_map(&mut updates).await["Peers"][0]["Online"], true);
    let _c = join(&pool, endpoint, 3, "alice").await;
    assert_eq!(read_map(&mut updates).await["PeersChanged"][0]["ID"], 3);
    assert!(!newest.is_closed());
    Ok(())
}

#[sqlx::test]
async fn registration_and_logout_release_previous_connections(pool: PgPool) -> Result<()> {
    let endpoint = listen_with_capacity(&pool, 2).await;
    drop(join(&pool, endpoint, 1, "alice").await);
    let (_old, _stream, mut closed) = stalled(endpoint, 1).await;
    let a = client(endpoint, 1).await;
    assert_eq!(
        register(&a, request(1, ""), StatusCode::OK).await["MachineAuthorized"],
        true
    );
    timeout(Duration::from_secs(2), closed.closed()).await?;

    // A logout can arrive on a fresh connection that has never asked for a map.
    let fresh = client(endpoint, 1).await;
    let logout = json!({"NodeKey":NodeKey([1;32]), "Expiry":"1970-01-01T00:00:01Z"});
    register(&fresh, logout, StatusCode::OK).await;
    let b = join(&pool, endpoint, 2, "bob").await;
    let _c = join(&pool, endpoint, 3, "carol").await;
    assert!(a.ready().await.is_err());
    assert_eq!(
        post(&b, "/other", vec![]).await.0,
        StatusCode::NOT_IMPLEMENTED
    );
    Ok(())
}

#[sqlx::test]
async fn two_hundred_fifty_known_clients_can_return_directly_to_map_from_one_address(
    pool: PgPool,
) -> Result<()> {
    let original = listen(&pool).await;
    let mut options = KeyOptions::new("alice");
    options.reusable = true;
    let key = store::create_key(&pool, options).await?.into_string();
    for n in 1..=250 {
        let c = client(original, n).await;
        let mut req = request(n, &key);
        req["Hostinfo"]["Hostname"] = json!(format!("box{n}"));
        assert_eq!(
            register(&c, req, StatusCode::OK).await["MachineAuthorized"],
            true
        );
    }
    let restarted = listen(&pool).await;
    let mut open = Vec::new();
    for n in 1..=250 {
        open.push(stalled(restarted, n).await);
    }
    // A response on each original connection proves none was displaced at 201.
    for (c, stream, _) in &open {
        assert_eq!(
            post(c, "/other", vec![]).await.0,
            StatusCode::NOT_IMPLEMENTED
        );
        assert!(!stream.is_end_stream());
    }
    Ok(())
}

#[sqlx::test]
async fn the_first_returning_machine_gets_a_complete_map_with_stored_peers(
    pool: PgPool,
) -> Result<()> {
    let endpoint = listen(&pool).await;
    let a = join(&pool, endpoint, 1, "alice").await;
    let b = join(&pool, endpoint, 2, "alice").await;
    drop(join(&pool, endpoint, 3, "bob").await);
    report(&b, 999).await;
    drop((a, b));

    let a = client(listen(&pool).await, 1).await;
    let first = read_map(&mut maps(&a, 1).await).await;
    let peer = &first["Peers"][0];
    assert_eq!(first["Peers"].as_array().unwrap().len(), 1);
    let profiles = first["UserProfiles"].as_array().unwrap();
    assert_eq!(profiles.len(), 1);
    for (node, stored) in [&first["Node"], peer]
        .into_iter()
        .zip(store::load_nodes(&pool).await?)
    {
        let user = user_id(&stored.user_name);
        let (v4, v6) = stored.addresses;
        assert_eq!(node["ID"], stored.id);
        assert!(!node["StableID"].as_str().unwrap().is_empty());
        assert_eq!(node["Name"], format!("{}.tailnet.internal.", stored.name));
        assert_eq!(node["User"], user);
        assert!(node["Key"] == stored.node_key.to_string());
        assert!(node["Machine"] == stored.machine_key.to_string());
        assert_eq!(
            node["Addresses"],
            json!([format!("{v4}/32"), format!("{v6}/128")])
        );
        assert_eq!(node["Cap"], 148);
        assert_eq!(node["MachineAuthorized"], true);
        assert_eq!(
            time::OffsetDateTime::parse(
                node["Created"].as_str().unwrap(),
                &time::format_description::well_known::Rfc3339
            )?,
            stored.created_at
        );
        assert!(profiles.iter().any(|p| p["ID"] == user
            && p["LoginName"] == stored.user_name
            && p["DisplayName"] == stored.user_name));
    }
    assert_eq!(peer["Online"], false);
    assert_eq!(peer["HomeDERP"], 999);
    assert_eq!(peer["Hostinfo"]["OS"], "linux");
    assert!(peer["Hostinfo"].get("BackendLogID").is_none());
    assert!(peer["DiscoKey"] == DiscoKey([3; 32]).to_string());
    assert_eq!(peer["Endpoints"].as_array().unwrap().len(), 64);
    assert_eq!(peer["Endpoints"][63], "192.0.2.2:64");
    assert_eq!(first["Domain"], "tailnet.internal");
    assert_eq!(first["DERPMap"]["Regions"], json!({}));
    assert_eq!(first["Debug"]["DisableLogTail"], true);
    let mut routes = json!({"0.e.1.a.c.5.1.1.a.7.d.f.ip6.arpa":[]});
    for i in 64..128 {
        routes[format!("{i}.100.in-addr.arpa")] = json!([]);
    }
    assert_eq!(
        first["DNSConfig"],
        json!({"Domains":["tailnet.internal"], "Proxied":true, "Routes":routes})
    );
    assert_eq!(
        first["PacketFilters"]["base"],
        json!([{
            "SrcIPs":["*"], "DstPorts":[{"IP":"*", "Ports":{"First":0, "Last":65535}}]
        }])
    );
    Ok(())
}

#[sqlx::test]
async fn replacing_a_stream_preserves_online_status_until_the_last_stream_closes(
    pool: PgPool,
) -> Result<()> {
    let endpoint = listen(&pool).await;
    let a = join(&pool, endpoint, 1, "alice").await;
    let mut changes = maps(&a, 1).await;
    read_map(&mut changes).await;
    let b = join(&pool, endpoint, 2, "alice").await;
    let added = read_map(&mut changes).await;
    assert_eq!(added["PeersChanged"][0]["ID"], 2);
    assert_eq!(added["PeersChanged"][0]["Online"], false);
    assert!(
        added["UserProfiles"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["ID"] == user_id("alice"))
    );
    let mut old = maps(&b, 2).await;
    read_map(&mut old).await;
    assert_eq!(
        read_map(&mut changes).await["PeersChanged"][0]["Online"],
        true
    );
    let mut new = maps(&b, 2).await;
    read_map(&mut new).await;
    while let Some(data) = timeout(Duration::from_secs(5), old.data()).await? {
        assert!(data?.is_empty());
    }
    report(&b, 999).await;
    let changed = read_map(&mut changes).await;
    let peer = &changed["PeersChanged"][0];
    assert_eq!(peer["Online"], true);
    assert_eq!(peer["Name"], "travel.tailnet.internal.");
    assert_eq!(peer["HomeDERP"], 999);
    assert_eq!(peer["Endpoints"].as_array().unwrap().len(), 64);
    let own = timeout(Duration::from_secs(5), read_map(&mut new)).await?;
    assert_eq!(own["Node"]["Name"], peer["Name"]);
    assert!(own.get("PeersRemoved").is_none());
    drop(new);
    assert_eq!(
        read_map(&mut changes).await["PeersChanged"][0]["Online"],
        false
    );
    let logout = json!({"NodeKey":NodeKey([2;32]), "Expiry":"1970-01-01T00:00:01Z"});
    register(&b, logout, StatusCode::OK).await;
    let removed = read_map(&mut changes).await;
    assert_eq!(removed["PeersRemoved"], json!([2]));
    assert!(removed.get("Peers").is_none());
    Ok(())
}

#[sqlx::test]
async fn maps_delay_and_refuse_foreign_and_unknown_node_keys(pool: PgPool) {
    let endpoint = listen(&pool).await;
    let _owner = join(&pool, endpoint, 1, "alice").await;
    let other = client(endpoint, 2).await;
    for n in [1, 3] {
        for stream in [true, false] {
            let req = json!({"NodeKey":NodeKey([n; 32]), "Stream":stream, "OmitPeers":!stream});
            let start = Instant::now();
            let answer = send(&other, MAP, serde_json::to_vec(&req).unwrap()).await;
            assert_eq!(answer.status(), StatusCode::NOT_FOUND);
            assert!(start.elapsed() >= Duration::from_secs(1));
        }
    }
}

#[sqlx::test]
async fn an_idle_map_stream_sends_a_framed_keep_alive(pool: PgPool) -> Result<()> {
    let c = join(&pool, listen(&pool).await, 1, "alice").await;
    let start = Instant::now();
    let mut stream = maps(&c, 1).await;
    read_map(&mut stream).await;
    tokio::time::pause();
    let answer = timeout(Duration::from_secs(59), read_map(&mut stream)).await?;
    assert!((50..=58).contains(&start.elapsed().as_secs()));
    assert!(answer == json!({"KeepAlive":true}));
    tokio::time::resume();
    Ok(())
}

async fn verify(addr: SocketAddr, body: String, allow: bool) {
    let req = format!(
        "POST /verify HTTP/1.1\r\nHost: local\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let answer = outer(addr, &req).await;
    assert!(answer.starts_with("HTTP/1.1 200"));
    let reply: Value = serde_json::from_str(answer.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert!(reply == json!({"Allow":allow}));
}

#[sqlx::test]
async fn relay_admission_only_confirms_current_node_keys(pool: PgPool) {
    let endpoint = listen(&pool).await;
    let c = join(&pool, endpoint, 1, "alice").await;
    let node = |n| json!({"NodePublic": NodeKey([n; 32]), "Source":"192.0.2.1"}).to_string();
    verify(endpoint.0, node(1), true).await;
    let oversized = "POST /verify HTTP/1.1\r\nHost: local\r\nContent-Length: 65537\r\n\r\n";
    assert!(
        outer(endpoint.0, oversized)
            .await
            .starts_with("HTTP/1.1 413")
    );
    for wrong in [
        node(2),
        "{}".into(),
        "{".into(),
        r#"{"NodePublic":"bad"}"#.into(),
    ] {
        verify(endpoint.0, wrong, false).await;
    }
    let logout = json!({"NodeKey":NodeKey([1;32]), "Expiry":"1970-01-01T00:00:01Z"});
    register(&c, logout, StatusCode::OK).await;
    verify(endpoint.0, node(1), false).await;
}

#[sqlx::test]
async fn removal_during_a_pending_report_ends_the_stream_and_revokes_admission(
    pool: PgPool,
) -> Result<()> {
    let endpoint = listen(&pool).await;
    let a = join(&pool, endpoint, 1, "alice").await;
    let b = join(&pool, endpoint, 2, "alice").await;
    let mut stream = maps(&b, 2).await;
    let old = read_map(&mut stream).await;
    let mut observer = maps(&a, 1).await;
    assert_eq!(read_map(&mut observer).await["Peers"][0]["Online"], true);
    read_map(&mut stream).await;

    let mut tx = pool.begin().await?;
    assert!(store::remove_by_name(&mut *tx, "box-1").await?);
    let body = json!({"NodeKey":NodeKey([2;32]), "OmitPeers":true, "Endpoints":["192.0.2.2:1234"]});
    let saving = post(&b, MAP, serde_json::to_vec(&body)?);
    tokio::pin!(saving);
    tokio::select! {
        result = wait_for_blocked_query(&mut tx) => result?,
        _ = &mut saving => panic!("the report did not wait for removal"),
    }
    tx.commit().await?;
    assert_eq!(saving.await.0, StatusCode::NOT_FOUND);
    let removed = timeout(Duration::from_secs(5), read_map(&mut observer)).await?;
    assert_eq!(removed["PeersRemoved"], json!([2]));
    while let Some(chunk) = timeout(Duration::from_secs(5), stream.data()).await? {
        assert!(chunk?.is_empty());
    }
    let req = json!({"NodeKey":NodeKey([2;32]), "Stream":true});
    assert_eq!(
        send(&b, MAP, serde_json::to_vec(&req)?).await.status(),
        StatusCode::NOT_FOUND
    );
    verify(
        endpoint.0,
        json!({"NodePublic":NodeKey([2;32])}).to_string(),
        false,
    )
    .await;

    let key = store::create_key(&pool, KeyOptions::new("alice"))
        .await?
        .into_string();
    assert_eq!(
        register(&b, request(3, &key), StatusCode::OK).await["MachineAuthorized"],
        true
    );
    let new = read_map(&mut maps(&b, 3).await).await;
    assert_eq!(new["Node"]["Name"], old["Node"]["Name"]);
    assert_ne!(new["Node"]["Addresses"], old["Node"]["Addresses"]);
    Ok(())
}

#[sqlx::test]
async fn losing_the_listener_reloads_missed_offline_removals(pool: PgPool) -> Result<()> {
    let endpoint = listen(&pool).await;
    let a = join(&pool, endpoint, 1, "alice").await;
    drop(join(&pool, endpoint, 2, "alice").await);
    let mut observer = maps(&a, 1).await;
    assert_eq!(read_map(&mut observer).await["Peers"][0]["Online"], false);
    sqlx::query("DELETE FROM tailnet_nodes WHERE id=2")
        .execute(&pool)
        .await?;
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
         WHERE datname=current_database() AND query LIKE 'LISTEN%tailnet_removed%'"
        )
        .fetch_one(&pool)
        .await?
    );
    let removed = timeout(Duration::from_secs(5), read_map(&mut observer)).await?;
    assert_eq!(removed["PeersRemoved"], json!([2]));
    Ok(())
}

#[sqlx::test]
async fn only_an_unchanged_identity_can_restart_without_postgres(pool: PgPool) -> Result<()> {
    let endpoint = listen(&pool).await;
    drop(join(&pool, endpoint, 1, "alice").await);
    pool.close().await;
    let c = client(endpoint, 1).await;
    let answer = register(&c, request(1, "spent"), StatusCode::OK).await;
    assert_eq!(answer["Login"]["LoginName"], "alice");
    assert_eq!(read_map(&mut maps(&c, 1).await).await["Node"]["ID"], 1);
    let mut invalid = request(1, "");
    invalid["Hostinfo"]["OS"] = json!("x".repeat(65));
    register(&c, invalid, StatusCode::BAD_REQUEST).await;
    let mut renamed = request(1, "");
    renamed["Hostinfo"]["Hostname"] = json!("different");
    let mut rotated = request(2, "");
    rotated["OldNodeKey"] = json!(NodeKey([1; 32]));
    let mut logout = request(1, "");
    logout["Expiry"] = json!("1970-01-01T00:00:01Z");
    for change in [renamed, rotated, logout] {
        register(&c, change, StatusCode::INTERNAL_SERVER_ERROR).await;
    }
    let other = client(endpoint, 2).await;
    for n in [1, 2] {
        register(&other, request(n, ""), StatusCode::INTERNAL_SERVER_ERROR).await;
    }
    Ok(())
}

#[sqlx::test]
async fn a_restarting_client_can_advertise_a_new_endpoint_while_postgres_is_away(
    pool: PgPool,
) -> Result<()> {
    let endpoint = listen(&pool).await;
    let a = join(&pool, endpoint, 1, "alice").await;
    let b = join(&pool, endpoint, 2, "alice").await;
    let mut observer = maps(&a, 1).await;
    read_map(&mut observer).await;
    pool.close().await;
    let report = json!({"NodeKey":NodeKey([2;32]), "DiscoKey":DiscoKey([3;32]),
                        "OmitPeers":true, "Endpoints":["192.0.2.2:1234"]});
    // Even the repeat needs a retry until PostgreSQL can save it.
    for _ in 0..2 {
        let answer = send(&b, MAP, serde_json::to_vec(&report)?).await;
        assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
    let map = timeout(Duration::from_secs(5), read_map(&mut observer)).await?;
    let peer = &map["PeersChanged"][0];
    assert_eq!(peer["Endpoints"][0], "192.0.2.2:1234");
    assert!(peer["DiscoKey"] == report["DiscoKey"]);
    Ok(())
}

#[sqlx::test]
async fn a_pending_reload_serves_maps_and_relay_admission_but_refuses_writes(
    pool: PgPool,
) -> Result<()> {
    let db = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2) // One listener and one connection for writes and reloads.
        .connect_with((*pool.connect_options()).clone())
        .await?;
    let endpoint = listen(&db).await;
    let a = join(&pool, endpoint, 1, "alice").await;
    let b = join(&pool, endpoint, 2, "alice").await;
    let mut changes = maps(&a, 1).await;
    assert_eq!(read_map(&mut changes).await["Peers"][0]["Online"], false);

    sqlx::raw_sql(
        "CREATE FUNCTION reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'commit failed'; END $$;
         CREATE CONSTRAINT TRIGGER reject AFTER UPDATE ON tailnet_nodes
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_commit()",
    )
    .execute(&pool)
    .await?;
    let mut lock = pool.begin().await?;
    sqlx::query("LOCK TABLE tailnet_nodes IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await?;
    let update = serde_json::to_vec(&json!({
        "NodeKey":NodeKey([2;32]), "OmitPeers":true, "Endpoints":["192.0.2.2:1234"]
    }))?;
    let failed = send(&b, MAP, update.clone());
    tokio::pin!(failed);
    tokio::select! {
        result = wait_for_blocked_query(&mut lock) => result?,
        _ = &mut failed => panic!("report did not reach PostgreSQL"),
    }
    // Queue for the registry's only connection before letting COMMIT fail.
    let (reserved, released) = tokio::join!(biased; db.acquire(), lock.rollback());
    released?;
    let reserved = reserved?;
    assert_eq!(failed.await.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let (returning, _stream) = timeout(Duration::from_secs(5), async {
        verify(
            endpoint.0,
            json!({"NodePublic":NodeKey([2;32])}).to_string(),
            true,
        )
        .await;
        let c = client(endpoint, 2).await;
        let mut stream = maps(&c, 2).await;
        let first = read_map(&mut stream).await;
        assert_eq!(first["Node"]["ID"], 2);
        assert!(first["Node"].get("Endpoints").is_none());
        assert_eq!(first["Peers"].as_array().unwrap().len(), 1);
        assert_eq!(first["Peers"][0]["ID"], 1);
        assert_eq!(first["Peers"][0]["Online"], true);
        assert_eq!(
            read_map(&mut changes).await["PeersChanged"][0]["Online"],
            true
        );
        let busy = send(&c, MAP, update.clone()).await;
        assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(busy.headers()[RETRY_AFTER], "1");
        let same = json!({"NodeKey":NodeKey([2;32]), "OmitPeers":true});
        assert_eq!(
            post(&c, MAP, same.to_string().into()).await.0,
            StatusCode::OK
        );
        (c, stream)
    })
    .await?;

    sqlx::raw_sql(
        "DROP TRIGGER reject ON tailnet_nodes; UPDATE tailnet_nodes SET name='restored' WHERE id=2",
    )
    .execute(&pool)
    .await?;
    drop(reserved);
    let refreshed = timeout(Duration::from_secs(5), read_map(&mut changes)).await?;
    assert_eq!(
        refreshed["PeersChanged"][0]["Name"],
        "restored.tailnet.internal."
    );
    assert_eq!(post(&returning, MAP, update).await.0, StatusCode::OK);
    let changed = timeout(Duration::from_secs(5), read_map(&mut changes)).await?;
    assert_eq!(changed["PeersChanged"][0]["Endpoints"][0], "192.0.2.2:1234");
    db.close().await;
    Ok(())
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
    assert_eq!(
        post(&a, MAP, b"{}".to_vec()).await.0,
        StatusCode::BAD_REQUEST
    );
    let unsupported = serde_json::to_vec(&json!({"NodeKey": NodeKey([1; 32])}))?;
    assert_eq!(
        post(&a, MAP, unsupported).await.0,
        StatusCode::NOT_IMPLEMENTED
    );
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
async fn four_blocked_logins_leave_room_for_renewal(pool: PgPool) -> Result<()> {
    // The default test pool has only five connections, including the listener.
    let db = PgPool::connect_with((*pool.connect_options()).clone()).await?;
    let endpoint = listen_with_login(&db, MAX_CONNECTIONS, Some("https://local/login/")).await;
    let owner = join(&pool, endpoint, 1, "alice").await;
    let mut lock = pool.begin().await?;
    sqlx::query("LOCK TABLE tailnet_logins IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await?;
    let rotate = |n| json!({"NodeKey":NodeKey([n;32]), "OldNodeKey":NodeKey([1;32])});
    let mut attempts = JoinSet::new();
    for n in 2..=6 {
        let c = client(endpoint, n).await;
        let body = serde_json::to_vec(&rotate(n))?;
        attempts.spawn(async move { send(&c, "/machine/register", body).await });
    }
    let busy = timeout(Duration::from_secs(5), attempts.join_next())
        .await?
        .unwrap()?;
    assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!busy.headers().contains_key(RETRY_AFTER));
    let renewed = register(&owner, rotate(7), StatusCode::OK).await;
    assert_eq!(renewed["Login"]["LoginName"], "alice");
    lock.rollback().await?;
    for reply in attempts.join_all().await {
        assert_eq!(reply.status(), StatusCode::OK);
    }
    db.close().await;
    Ok(())
}

#[sqlx::test]
async fn a_busy_controller_lets_tailscale_up_retry_a_join_key(pool: PgPool) -> Result<()> {
    let endpoint = listen(&pool).await;
    let key = store::create_key(&pool, KeyOptions::new("alice"))
        .await?
        .into_string();
    let first = client(endpoint, 1).await;
    let mut lock = pool.begin().await?;
    sqlx::query("LOCK TABLE tailnet_nodes IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await?;
    let body = serde_json::to_vec(&request(1, &key))?;
    let saving = send(&first, "/machine/register", body.clone());
    tokio::pin!(saving);
    tokio::select! {
        result = wait_for_blocked_query(&mut lock) => result?,
        _ = &mut saving => panic!("the registration did not reach PostgreSQL"),
    }
    // The blocked save keeps this machine busy for every other connection.
    let second = client(endpoint, 1).await;
    let busy = send(&second, "/machine/register", body).await;
    assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!busy.headers().contains_key(RETRY_AFTER));
    let logout = json!({"NodeKey":NodeKey([1;32]),"Expiry":"1970-01-01T00:00:00Z"});
    let busy = send(&second, "/machine/register", serde_json::to_vec(&logout)?).await;
    assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(busy.headers()[RETRY_AFTER], "1");
    lock.rollback().await?;
    assert_eq!(saving.await.status(), StatusCode::OK);
    Ok(())
}

#[sqlx::test]
async fn approval_binds_both_keys_and_retries_without_another_node(pool: PgPool) -> Result<()> {
    let endpoint = listen_with_login(&pool, MAX_CONNECTIONS, Some("https://local/login/")).await;
    let (a, b) = tokio::join!(client(endpoint, 1), client(endpoint, 2));
    let ok = StatusCode::OK;
    let bad = register(&a, request(1, "wrong"), ok).await;
    assert_eq!(bad["Error"], "Invalid or expired auth key");
    let mut req = json!({"NodeKey":NodeKey([1;32]), "Hostinfo":{"Hostname":"<a>&\"'"}});
    let start = Instant::now();
    let stale = register(&a, req.clone(), ok).await;
    assert!(start.elapsed() >= Duration::from_secs(1));
    let link = register(&a, req.clone(), ok).await;
    req["Followup"] = stale["AuthURL"].clone();
    register(&a, req.clone(), StatusCode::NOT_FOUND).await;
    let url = link["AuthURL"].as_str().context("missing login link")?;
    let id = url
        .strip_prefix("https://local/login/")
        .context("wrong origin")?;
    let get = format!("GET /login/{id} HTTP/1.1\r\nHost: local\r\n\r\n");
    let page = outer(endpoint.0, &get).await;
    for expected in [
        "&lt;a&gt;&amp;&quot;&#39;",
        "cache-control: no-store",
        "x-content-type-options: nosniff",
        "default-src 'none'",
        "frame-ancestors 'none'",
    ] {
        assert!(page.contains(expected), "missing {expected}");
    }
    use sha2::{Digest, Sha256};
    let (hash, row, fresh): (Vec<u8>, String, bool) = sqlx::query_as(
        "SELECT id_hash, row_to_json(l)::text,
         expires_at BETWEEN now() + interval '4 min' AND now() + interval '5 min'
         FROM tailnet_logins l",
    )
    .fetch_one(&pool)
    .await?;
    assert!(fresh && !row.contains(id) && hash == Sha256::digest(id).as_slice());
    assert!(store::approve(&pool, id, " ").await.is_err());
    assert!(store::approve(&pool, id, "alice").await?.is_some());
    assert!(store::approve(&pool, id, "bob").await?.is_none());
    assert!(outer(endpoint.0, &get).await.starts_with("HTTP/1.1 404"));
    req["Followup"] = url.into();
    let other = json!({"NodeKey":NodeKey([2;32]), "Followup":url});
    tokio::join!(
        register(&b, req.clone(), StatusCode::NOT_FOUND),
        register(&a, other, StatusCode::NOT_FOUND)
    );
    // The first INSERT fails. Rolling it back must also restore the approval.
    sqlx::query("ALTER TABLE tailnet_nodes ADD CHECK (id <> 1)")
        .execute(&pool)
        .await?;
    register(&a, req.clone(), StatusCode::INTERNAL_SERVER_ERROR).await;
    assert!(store::load_nodes(&pool).await?.is_empty());
    let first = register(&a, req.clone(), ok).await;
    assert_eq!(first["Login"]["LoginName"], "alice");
    let retry = client(endpoint, 1).await;
    assert_eq!(register(&retry, req, ok).await, first);
    assert_eq!(store::load_nodes(&pool).await?.len(), 1);
    Ok(())
}

#[sqlx::test]
async fn an_expired_key_loses_its_stream_and_relay_until_approved_for_its_owner(
    pool: PgPool,
) -> Result<()> {
    let endpoint = listen_with_login(&pool, MAX_CONNECTIONS, Some("https://local/login/")).await;
    let a = join(&pool, endpoint, 1, "alice").await;
    let b = join(&pool, endpoint, 2, "alice").await;
    let mut stream = maps(&b, 2).await;
    let old = read_map(&mut stream).await;
    sqlx::raw_sql(
        "UPDATE tailnet_nodes SET key_expires_at = now() WHERE id = 2;
         SELECT pg_notify('tailnet_removed', '')",
    )
    .execute(&pool)
    .await?;
    while let Some(chunk) = timeout(Duration::from_secs(5), stream.data()).await? {
        chunk?;
    }
    let relay = json!({"NodePublic":NodeKey([2;32])}).to_string();
    verify(endpoint.0, relay, false).await;
    let map = serde_json::to_vec(&json!({"NodeKey":NodeKey([2;32]), "Stream":true}))?;
    assert_eq!(post(&b, MAP, map).await.0, StatusCode::NOT_FOUND);

    let ok = StatusCode::OK;
    let expired = json!({"NodeKey":NodeKey([2;32])});
    let reply = register(&b, expired.clone(), ok).await;
    assert_eq!(reply, json!({"NodeKeyExpired":true}));
    register(&a, expired, StatusCode::NOT_FOUND).await;
    let mut req = json!({"NodeKey":NodeKey([3;32]), "OldNodeKey":NodeKey([2;32])});
    let mut reply = register(&b, req.clone(), ok).await;
    for user in ["bob", "alice"] {
        let link = reply["AuthURL"].as_str().context("missing link")?;
        let id = link.rsplit('/').next().unwrap();
        assert!(store::approve(&pool, id, user).await?.is_some());
        req["Followup"] = link.into();
        let next = register(&b, req.clone(), ok).await;
        assert_ne!(next["AuthURL"], reply["AuthURL"]);
        reply = next;
    }
    assert_eq!(reply["Login"]["LoginName"], "alice");
    let new = read_map(&mut maps(&b, 3).await).await;
    for field in ["ID", "Name", "Addresses"] {
        assert_eq!(new["Node"][field], old["Node"][field]);
    }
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
async fn a_returning_client_is_protected_while_its_first_short_report_is_saving(
    pool: PgPool,
) -> Result<()> {
    drop(join(&pool, listen(&pool).await, 2, "alice").await);
    let endpoint = listen_with_capacity(&pool, 1).await;
    let returning = client(endpoint, 2).await;
    let mut lock = pool.begin().await?;
    sqlx::query("LOCK TABLE tailnet_nodes IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await?;
    let saving = report(&returning, 999);
    tokio::pin!(saving);
    tokio::select! {
        result = wait_for_blocked_query(&mut lock) => result?,
        _ = &mut saving => panic!("the report did not reach PostgreSQL"),
    }
    let mut extra = TcpStream::connect(endpoint.0).await?;
    assert_eq!(
        timeout(Duration::from_secs(2), extra.read(&mut [0])).await??,
        0
    );
    lock.rollback().await?;
    saving.await;
    Ok(())
}

#[sqlx::test]
async fn cancelling_a_busy_registration_delays_the_next_on_that_connection(
    pool: PgPool,
) -> anyhow::Result<()> {
    let mut client = client(listen(&pool).await, 1).await;
    let mut lock = pool.begin().await?;
    sqlx::query("LOCK TABLE tailnet_nodes IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await?;
    let req = Request::post("https://local/machine/register").body(())?;
    let (_pending, mut body) = client.send_request(req, false)?;
    let join = json!({"NodeKey":NodeKey([1;32])});
    body.send_data(serde_json::to_vec(&join)?.into(), true)?;
    wait_for_blocked_query(&mut lock).await?;

    // The first write still holds the machine busy, so the next reply has no delay of its own.
    let start = std::time::Instant::now();
    body.send_reset(h2::Reason::CANCEL);
    register(&client, join, StatusCode::SERVICE_UNAVAILABLE).await;
    assert!(start.elapsed() >= Duration::from_secs(1));
    lock.rollback().await?;
    Ok(())
}

// Block either the INSERT or the COMMIT, and close the TCP connection while
// PostgreSQL is still processing it. No scheduler timing decides the outcome.
async fn cut(pool: PgPool, during_commit: bool) -> anyhow::Result<()> {
    store::create_tables(&pool).await?;
    let key = store::create_key(&pool, KeyOptions::new("alice"))
        .await?
        .into_string();
    sqlx::raw_sql(
        r#"
        CREATE FUNCTION wait_for_cut() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_advisory_xact_lock(42); RETURN NEW; END $$;
    "#,
    )
    .execute(&pool)
    .await?;
    let trigger = if during_commit {
        "CREATE CONSTRAINT TRIGGER hold AFTER INSERT ON tailnet_nodes DEFERRABLE INITIALLY DEFERRED
         FOR EACH ROW EXECUTE FUNCTION wait_for_cut()"
    } else {
        "CREATE TRIGGER hold AFTER INSERT ON tailnet_nodes
         FOR EACH ROW EXECUTE FUNCTION wait_for_cut()"
    };
    sqlx::raw_sql(trigger).execute(&pool).await?;
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(42)")
        .execute(&mut *tx)
        .await?;
    let (actor, task) = Tailnet::spawn(pool.clone(), Default::default(), None);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let server = ServerKey::generate()?;
    let endpoint = (listener.local_addr()?, server.public());
    let state = actor.clone();
    let connection = tokio::spawn(async move {
        let (io, _) = listener.accept().await.unwrap();
        let session = accept(io, None, &server, &state).await.unwrap().unwrap();
        serve(session, state, mpsc::channel(1).0).await;
    });
    let (io, records) = upgrade_client(endpoint.0, endpoint.1, 1).await;
    let (mut client_tx, driver) = h2::client::handshake(NoiseStream::new(io, records)).await?;
    let driver = tokio::spawn(driver);
    let req = Request::post("https://local/machine/register").body(())?;
    let (_pending, mut body) = client_tx.send_request(req, false)?;
    body.send_data(serde_json::to_vec(&request(1, &key))?.into(), true)?;
    timeout(Duration::from_secs(5), async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM pg_locks
             WHERE locktype='advisory' AND NOT granted AND objid=42
               AND database = (SELECT oid FROM pg_database WHERE datname=current_database()))",
        )
        .fetch_one(&pool)
        .await?
        {}
        Ok::<_, sqlx::Error>(())
    })
    .await??;
    let other = serde_json::from_value(request(9, "wrong"))?;
    assert!(matches!(
        actor.register(MachineKey([9; 32]), 148, other).await,
        Answer::Refused
    ));
    driver.abort();
    assert!(driver.await.is_err());
    timeout(Duration::from_secs(5), connection).await??;
    drop(actor);
    tx.commit().await?;
    let nodes = task.await?;
    assert_eq!(nodes.len(), usize::from(during_commit));
    let rows = store::load_nodes(&pool).await?;
    assert_eq!(rows.len(), nodes.len());
    for row in rows {
        assert_eq!(nodes[&row.id].node_key, row.node_key);
        assert_eq!(nodes[&row.id].machine_key, row.machine_key);
    }
    let client = client(listen(&pool).await, 1).await;
    let retry = register(&client, request(2, &key), StatusCode::OK).await;
    if during_commit {
        assert_eq!(retry["Error"], "Invalid or expired auth key");
    } else {
        assert_eq!(retry["MachineAuthorized"], true);
    }
    Ok(())
}

#[sqlx::test]
async fn disconnect_before_commit_preserves_the_grant(pool: PgPool) -> anyhow::Result<()> {
    cut(pool, false).await
}

#[sqlx::test]
async fn disconnect_during_commit_preserves_the_node_and_spends_the_grant(
    pool: PgPool,
) -> anyhow::Result<()> {
    cut(pool, true).await
}

#[sqlx::test]
async fn discovery_and_upgrade_refuse_http1_bodies_without_reading_them(pool: PgPool) {
    let (addr, server) = listen(&pool).await;
    let (init, _) = client_handshake(server, 1);
    for request in [GET_KEY.to_owned(), upgrade_request(&init)] {
        for header in ["Content-Length: 1", "Transfer-Encoding: chunked"] {
            // Do not send the body. The headers alone must produce a refusal.
            let request = request.replace("\r\n\r\n", &format!("\r\n{header}\r\n\r\n"));
            let reply = timeout(Duration::from_secs(2), outer(addr, &request))
                .await
                .unwrap();
            assert!(reply.starts_with("HTTP/1.1 413"));
        }
    }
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
        post(&a, path, vec![0; 64 * 1024 + 1]).await.0,
        StatusCode::PAYLOAD_TOO_LARGE
    );
    let start = Instant::now();
    assert_eq!(
        post(&a, path, vec![0; 64 * 1024]).await.0,
        StatusCode::BAD_REQUEST
    );
    assert!(start.elapsed() >= Duration::from_secs(1));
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
async fn newcomers_displace_silent_clients_and_leave_registered_clients_alone(
    pool: PgPool,
) -> anyhow::Result<()> {
    let endpoint = listen(&pool).await;
    let key = store::create_key(&pool, KeyOptions::new("alice"))
        .await?
        .into_string();
    let a = client(endpoint, 1).await;
    let joined = register(&a, request(1, &key), StatusCode::OK).await;
    assert_eq!(joined["MachineAuthorized"], true);

    // This connection finishes Noise but leaves a registration body open.
    let mut partial = client(endpoint, 2).await;
    let req = Request::post("https://local/machine/register").body(())?;
    let (response, mut body) = partial.send_request(req, false)?;
    body.send_data(Bytes::from_static(b"{"), false)?;
    assert_eq!(
        post(&partial, "/other", vec![]).await.0,
        StatusCode::NOT_IMPLEMENTED
    );

    let mut open = Vec::new();
    for _ in 1..200 {
        open.push(TcpStream::connect(endpoint.0).await?);
    }
    let reply = timeout(Duration::from_secs(2), outer(endpoint.0, GET_KEY)).await?;
    assert!(reply.starts_with("HTTP/1.1 200"));
    assert!(timeout(Duration::from_secs(2), response).await?.is_err());
    assert!(partial.ready().await.is_err());
    assert_eq!(register(&a, request(1, &key), StatusCode::OK).await, joined);

    // A response from the 200th pending client proves it was accepted before logout.
    let key = store::create_key(&pool, KeyOptions::new("alice"))
        .await?
        .into_string();
    let b = client(endpoint, 3).await;
    assert_eq!(register(&b, request(3, &key), StatusCode::OK).await, joined);
    let last = client(endpoint, 4).await;
    assert_eq!(
        post(&last, "/other", vec![]).await.0,
        StatusCode::NOT_IMPLEMENTED
    );
    assert_eq!(
        open[0].try_read(&mut [0]).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let logout = json!({"NodeKey":NodeKey([3;32]),"Expiry":"1970-01-01T00:02:03Z"});
    register(&b, logout, StatusCode::OK).await;
    assert_eq!(
        timeout(Duration::from_secs(2), open[0].read(&mut [0])).await??,
        0
    );
    assert!(outer(endpoint.0, GET_KEY).await.starts_with("HTTP/1.1 200"));
    Ok(())
}

#[sqlx::test]
async fn only_registered_clients_at_capacity_close_the_newcomer_and_keep_listening(
    pool: PgPool,
) -> anyhow::Result<()> {
    let endpoint = listen_with_capacity(&pool, 2).await;
    let key = store::create_key(&pool, KeyOptions::new("alice"))
        .await?
        .into_string();
    let a = client(endpoint, 1).await;
    let joined = register(&a, request(1, &key), StatusCode::OK).await;
    let b = client(endpoint, 2).await;
    let second = store::create_key(&pool, KeyOptions::new("alice"))
        .await?
        .into_string();
    assert_eq!(
        register(&b, request(2, &second), StatusCode::OK).await,
        joined
    );
    let mut extra = TcpStream::connect(endpoint.0).await?;
    assert_eq!(
        timeout(Duration::from_secs(2), extra.read(&mut [0])).await??,
        0
    );
    assert_eq!(register(&a, request(1, &key), StatusCode::OK).await, joined);
    let logout = json!({"NodeKey":NodeKey([2;32]),"Expiry":"1970-01-01T00:02:03Z"});
    register(&b, logout, StatusCode::OK).await;
    assert!(outer(endpoint.0, GET_KEY).await.starts_with("HTTP/1.1 200"));
    assert_eq!(register(&a, request(1, &key), StatusCode::OK).await, joined);
    Ok(())
}
