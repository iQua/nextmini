mod addr;
mod config;
mod db;
mod db_sync;
mod models;
mod nodes;
mod route_ser;
mod routing;
mod signer;
mod tailnet_key;
mod topology;
mod utils;

use std::collections::{BTreeMap, HashSet};
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use sqlx::{Pool, Postgres};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpSocket;
use tokio::net::TcpStream;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_rustls::server::TlsStream;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::protocol::{
    CloseFrame, Role, WebSocketConfig, frame::coding::CloseCode,
};
use tokio_tungstenite::{accept_async_with_config, tungstenite::Message};
use tokio_util::either::Either;
use tracing::{debug, error, info, warn};

use anyhow::{Context, Result as AnyResult};
use controller::tailnet;
use nextmini_messages::{
    ControllerToDataplane, DataplaneToController, GroupCall, GroupDirectoryEntry, GroupRouteTree,
    MAX_WIRE_ID,
};

use crate::addr::normalize_private_network_name;
use crate::config::{Config, get_config};
use crate::db::{
    DbEvent, add_group_member, create_group, init_db, load_group_directory, load_group_members,
    remove_group_member, reports, setup_notifications,
};
use crate::db_sync::spawn_db_sync;
use crate::models::{DbFlow, DbFlowRoute, DbGroupRoute, Group, Node};
use crate::nodes::{Nodes, Session, encode};
use crate::signer::{Point, Signer};
use crate::utils::{
    StartupResponseParams, build_flows_for_node, build_group_routes_for_node_multitree,
    build_startup_response, canonicalize_group_route_trees,
};

type Socket = WebSocketStream<Either<TcpStream, TlsStream<TcpStream>>>;
const FRAME_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct ConnectionContext {
    db_pool: Arc<Pool<Postgres>>,
    config: Arc<Config>,
    nodes: Nodes,
    signer: Option<Arc<Signer>>,
    events: mpsc::Sender<DbEvent>,
}

impl ConnectionContext {
    fn new(
        db_pool: Arc<Pool<Postgres>>,
        config: Config,
        signer: Option<Signer>,
        clients: Option<tailnet::entry::Clients>,
    ) -> Self {
        let nodes = Nodes::start(db_pool.clone(), &config, clients);
        let (events, receiver) = mpsc::channel(256);
        let config = Arc::new(config);
        spawn_db_sync(db_pool.clone(), nodes.clone(), receiver, config.clone());
        Self {
            db_pool,
            config,
            signer: signer.map(Arc::new),
            nodes,
            events,
        }
    }
}

fn reset_requested(args: &[std::ffi::OsString], env: Option<&str>) -> AnyResult<bool> {
    match args {
        [] => Ok(matches!(env, Some("1" | "true" | "yes"))),
        [flag] if flag == "--reset-db" => Ok(true),
        _ => anyhow::bail!(
            "Usage: controller [--reset-db] | controller invite | controller tailnet-key --user NAME [--ephemeral] [--reusable] [--expires 1h] | controller tailnet-approve ID --user NAME | controller tailnet-nodes [--remove NAME | --no-expiry NAME]"
        ),
    }
}

#[tokio::main]
async fn main() -> AnyResult<()> {
    let args = std::env::args_os().skip(1).collect::<Vec<_>>();
    if matches!(args.as_slice(), [arg] if arg == "invite") {
        anyhow::ensure!(
            get_config("config.toml")?.require_invite,
            "Set require_invite = true in config.toml first"
        );
        return Signer::print_invite();
    }
    if args.first().is_some_and(|arg| arg == "tailnet-key") {
        return tailnet_key::issue(&args).await;
    }
    if args.first().is_some_and(|arg| arg == "tailnet-approve") {
        return tailnet_key::approve(&args).await;
    }
    if args.first().is_some_and(|arg| arg == "tailnet-nodes") {
        return tailnet_key::nodes(&args).await;
    }
    tracing_subscriber::fmt().init();
    // `docker stop` sends SIGTERM. A container's first process ignores it, and Ctrl+C, unless it
    // listens for them.
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        result = run(args) => return result,
        _ = interrupt.recv() => {}
        _ = terminate.recv() => {}
    }
    info!("Received a stop signal, stopping the controller");
    Ok(())
}

async fn run(args: Vec<std::ffi::OsString>) -> AnyResult<()> {
    let reset = reset_requested(&args, std::env::var("CONTROLLER_RESET_DB").ok().as_deref())?;
    let config = get_config("config.toml")?;
    // Check both listeners and the server identity before a requested database reset.
    let (signer, tls) = if config.require_invite {
        let signer = Signer::load_or_create()?;
        let tls = signer.acceptor()?;
        (Some(signer), Some(tls))
    } else if config.uses_quic() {
        (Some(Signer::load_or_create()?), None)
    } else {
        (None, None)
    };
    let tailnet_server = match &config.tailnet {
        Some(settings) => {
            Some(tailnet::server::Server::bind(settings, config.entry().as_ref()).await?)
        }
        None => None,
    };
    let expected_node_count = config.topology.n_nodes.unwrap_or(1024);

    let listen_backlog = expected_node_count.saturating_mul(2).clamp(1024, 131_072) as u32;
    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], config.port));
    let listener = match TcpSocket::new_v4().and_then(|socket| {
        let _ = socket.set_reuseaddr(true);
        socket.bind(addr)?;
        socket.listen(listen_backlog)
    }) {
        Ok(listener) => listener,
        Err(e) => anyhow::bail!("Failed to bind controller port {}: {e}", config.port),
    };
    let db_pool = Arc::new(init_db(&config, reset).await?);
    let relay = tailnet_server.as_ref().map(|server| server.relay());
    let channels = |network| tailnet::entry::channels(network, relay.unwrap_or_default());
    let (clients, entry) = config.entry().map(channels).unzip();
    if let Some(server) = tailnet_server {
        server.start(db_pool.as_ref().clone(), entry).await?;
    }
    info!(
        "The controller is now listening on port {} (backlog requested: {}).",
        config.port, listen_backlog
    );

    let context = ConnectionContext::new(db_pool.clone(), config, signer, clients);
    setup_notifications(&db_pool, context.events.clone()).await;
    // Read after LISTEN, on the same queue as later changes.
    context.events.send(DbEvent::ExitsChanged).await?;

    loop {
        let (stream, _) = match listener.accept().await {
            Ok(result) => result,
            Err(e) => {
                error!(
                    "Failed to accept an incoming connection: {}. \
                     This can happen when the process hits the file descriptor limit (ulimit -n). \
                     Retrying in 1s.",
                    e
                );
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        let peer = match stream.peer_addr() {
            Ok(p) => p,
            Err(e) => {
                error!("Missing peer address on accepted stream: {}. Skipping.", e);
                continue;
            }
        };

        info!("New connection from {}.", peer);

        let context = context.clone();
        let tls = tls.clone();
        tokio::spawn(async move {
            let result: AnyResult<()> = async {
                let socket = timeout(FRAME_TIMEOUT, accept(stream, tls)).await??;
                handle_connection(socket, context).await
            }
            .await;
            if let Err(error) = result {
                warn!(%peer, %error, "Control connection ended");
            }
        });
    }
}

async fn accept(stream: TcpStream, tls: Option<tokio_rustls::TlsAcceptor>) -> AnyResult<Socket> {
    const STARTUP_LIMIT: usize = 4096;
    let stream = match tls {
        Some(tls) => Either::Right(tls.accept(stream).await?),
        None => Either::Left(stream),
    };
    let config = WebSocketConfig::default()
        .read_buffer_size(STARTUP_LIMIT)
        .max_frame_size(Some(STARTUP_LIMIT))
        .max_message_size(Some(STARTUP_LIMIT));
    Ok(accept_async_with_config(stream, Some(config)).await?)
}

async fn refuse(mut socket: Socket, deadline: Instant, reason: String) -> AnyResult<()> {
    let refusal = CloseFrame {
        code: CloseCode::Policy,
        reason: reason.into(),
    };
    timeout_at(deadline, socket.send(Message::Close(Some(refusal)))).await??;
    Ok(())
}

async fn handle_connection(mut socket: Socket, context: ConnectionContext) -> AnyResult<()> {
    let frame = timeout(FRAME_TIMEOUT, socket.next()).await?.transpose()?;
    let deadline = Instant::now() + FRAME_TIMEOUT;
    let request = match frame {
        Some(Message::Binary(data)) => rmp_serde::from_slice(&data).ok(),
        _ => None,
    };
    let unreadable = "cannot read StartUp, use the same version for the controller and all nodes";
    let Some(DataplaneToController::StartUp {
        node_id,
        private_network_name,
        private_network_addr,
        public_network_addr,
        tls_key,
        invite,
        node_key,
        reads_refusals,
        allow_exit,
    }) = request
    else {
        return refuse(socket, deadline, unreadable.into()).await;
    };
    if context.config.require_invite
        && !context
            .signer
            .as_ref()
            .zip(invite.as_ref())
            .is_some_and(|(s, proof)| s.accepts(proof))
    {
        return refuse(socket, deadline, "registration refused".into()).await;
    }
    let Some(node_id) = node_id else {
        return refuse(socket, deadline, unreadable.into()).await;
    };
    if node_id == 0 {
        // A node that was given no number and could not derive one from its address sends 0.
        let reason = "node IDs start at 1, set node_id on this node".into();
        return refuse(socket, deadline, reason).await;
    }
    if node_id > MAX_WIRE_ID {
        let reason = format!("node ID {node_id} exceeds {MAX_WIRE_ID}");
        return refuse(socket, deadline, reason).await;
    }
    let Some(point) = Point::parse(&tls_key) else {
        let reason = "Expected an uncompressed P-256 public key".into();
        return refuse(socket, deadline, reason).await;
    };
    let node_key = match node_key.as_deref().map(nodes::parse_node_key) {
        Some(None) => {
            let reason = "Expected node_key as a usable X25519 key in lowercase hex".into();
            return refuse(socket, deadline, reason).await;
        }
        key => key.flatten(),
    };
    let node = Node {
        id: i32::try_from(node_id)?,
        private_network_name: normalize_private_network_name(&private_network_name),
        private_network_addr,
        public_network_addr,
        node_key,
        allow_exit,
    };
    let mut session = match timeout_at(deadline, context.nodes.join(node)).await?? {
        Ok(session) => session,
        Err(reason) => return refuse(socket, deadline, reason).await,
    };

    // Nodes wait for our StartUp before sending reports, so no report is buffered
    // in the registration decoder. Restore the normal limits on the same stream.
    let mut socket = Socket::from_raw_socket(socket.into_inner(), Role::Server, None).await;
    let result = serve(
        &mut socket,
        &context,
        &mut session,
        deadline,
        point,
        reads_refusals,
    )
    .await;
    context.nodes.leave(session.key).await;
    info!("Connection closed for node {node_id}.");
    result
}

async fn serve(
    socket: &mut Socket,
    context: &ConnectionContext,
    session: &mut Session,
    mut deadline: Instant,
    point: Point<'_>,
    reads_refusals: bool,
) -> AnyResult<()> {
    let quic = context
        .signer
        .as_ref()
        .filter(|_| context.config.uses_quic())
        .map(|s| s.sign(session.key.id, &point))
        .transpose()?;
    timeout_at(deadline, send_initial_state(socket, context, session, quic)).await??;
    while let Some(frame) = next_frame(socket, &mut session.queue, deadline).await? {
        // Only inbound frames extend the deadline. A pong confirms all earlier
        // reports, so finish handling each one before polling for another frame.
        deadline = Instant::now() + FRAME_TIMEOUT;
        match frame {
            Message::Close(_) => break,
            Message::Binary(data) => {
                let message = match rmp_serde::from_slice(&data) {
                    Ok(message) => message,
                    Err(error) => {
                        warn!(node_id = session.key.id, %error, "Invalid dataplane message");
                        continue;
                    }
                };
                timeout_at(
                    deadline,
                    handle_report(socket, context, &session.key, reads_refusals, message),
                )
                .await??;
            }
            _ => {}
        }
    }
    Ok(())
}

async fn send_initial_state(
    socket: &mut Socket,
    context: &ConnectionContext,
    session: &mut Session,
    quic: Option<nextmini_messages::QuicCertificates>,
) -> AnyResult<()> {
    let config = context.config.as_ref();
    let node_id = session.key.id;
    let node_spec = config
        .nodes
        .iter()
        .find(|node| node.node_id == node_id)
        .cloned();
    let tailnet = config.tailnet.as_ref();
    let response = build_startup_response(StartupResponseParams {
        node_id,
        net_mask: config.net_mask,
        virtual_base_addr: config.base_addr,
        user_space_base_addr: config.user_space_base_addr,
        external_base_addr: config.external_base_addr,
        max_server_port: config.max_server_port,
        protocol: config.protocol.clone(),
        scheduler_type: config.scheduler_type,
        node_spec,
        quic,
        transfer_port: config.transfer_port,
        wireguard_encryption: config.wireguard_encryption.unwrap_or(true),
        entry: tailnet.and_then(|tailnet| tailnet.entry),
        entry_port: tailnet
            .filter(|tailnet| tailnet.entry == Some(node_id))
            .and_then(|tailnet| tailnet.entry_port)
            .map(Into::into),
    });
    // Registration precedes these writes. Concurrent updates stay queued until
    // the node has received StartUp and its initial state, in that order.
    socket.send(encode(&response)?).await?;
    let peers = std::mem::take(&mut session.peers);
    for message in node_state(context, node_id, peers, session.topology_ready).await? {
        if session.queue.is_closed() {
            return Ok(());
        }
        socket.send(encode(&message)?).await?;
    }

    Ok(())
}

/// Keep the receive deadline across queued writes, even if the peer stops reading.
async fn next_frame<S: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut WebSocketStream<S>,
    queue: &mut mpsc::Receiver<Message>,
    deadline: Instant,
) -> AnyResult<Option<Message>> {
    timeout_at(deadline, async {
        while !queue.is_closed() {
            tokio::select! {
                queued = queue.recv() => {
                    let Some(message) = queued else { break; };
                    socket.send(message).await?;
                }
                frame = socket.next() => return Ok(frame.transpose()?),
            }
        }
        Ok(None)
    })
    .await?
}

fn log_insert(node_id: usize, report: &str, received: usize, result: sqlx::Result<u64>) {
    match result {
        Ok(inserted) if report == "Metrics" => {
            debug!(node_id, report, received, inserted, "Processed report")
        }
        Ok(inserted) => info!(node_id, report, received, inserted, "Processed report"),
        Err(error) => error!(node_id, report, received, %error, "Failed to store report"),
    }
}

fn log_update<T: std::fmt::Debug>(
    node_id: usize,
    report: &str,
    rows: &[T],
    result: sqlx::Result<Vec<i64>>,
) {
    let received = rows.len();
    match result {
        Ok(missing) => {
            info!(
                node_id,
                report,
                received,
                missing = missing.len(),
                "Processed report"
            );
            for position in missing {
                // PostgreSQL WITH ORDINALITY numbers the input from one.
                let row = &rows[position as usize - 1];
                warn!(node_id, report, ?row, "Flow not found");
            }
        }
        Err(error) => error!(node_id, report, received, %error, "Failed to store report"),
    }
}

async fn handle_report(
    socket: &mut Socket,
    context: &ConnectionContext,
    key: &nodes::Key,
    reads_refusals: bool,
    message: DataplaneToController,
) -> AnyResult<()> {
    let config = context.config.as_ref();
    let db_pool = context.db_pool.as_ref();
    let nodes = &context.nodes;
    let node_id = key.id;
    let mut refused = None;
    match message {
        DataplaneToController::StartUp { .. } => {
            anyhow::bail!("Repeated StartUp from node {node_id}")
        }
        DataplaneToController::Metrics { metrics } => {
            let result = reports::insert_metrics(db_pool, &metrics).await;
            log_insert(node_id, "Metrics", metrics.len(), result);
        }
        DataplaneToController::NodeTopologyReady { node_id: reported } => {
            if reported != node_id {
                warn!(
                    node_id,
                    reported, "Using the registered ID for NodeTopologyReady"
                );
            }
            nodes.ready(key).await?;
        }
        DataplaneToController::UserFlowStart { flows } => {
            let result = reports::start_user_flows(db_pool, &flows).await;
            log_update(node_id, "UserFlowStart", &flows, result);
        }
        DataplaneToController::FlowFinished { flows } => {
            let result = reports::finish_flows(db_pool, &flows).await;
            log_update(node_id, "FlowFinished", &flows, result);
        }
        DataplaneToController::AppFlowStart { appflows } => {
            let result = reports::insert_app_flows(db_pool, &appflows).await;
            log_insert(node_id, "AppFlowStart", appflows.len(), result);
        }
        DataplaneToController::RouteAssigned { assignments } => {
            let result = reports::assign_routes(db_pool, &assignments).await;
            log_update(node_id, "RouteAssigned", &assignments, result);
        }
        DataplaneToController::CreateGroup { label } => {
            let (base, mask) = (config.multicast_pool_base, config.multicast_pool_mask);
            let created = async {
                let group = create_group(db_pool, &label, node_id, base, mask).await?;
                let group_ip = group.group_ip.parse::<Ipv4Addr>()?;
                AnyResult::Ok((group, group_ip))
            };
            match created.await {
                Ok((group, group_ip)) => {
                    let response = ControllerToDataplane::GroupCreated {
                        group_id: group.id as usize,
                        group_ip,
                        src_node_id: group.src_node_id as usize,
                    };

                    let sent = socket.send(encode(&response)?).await;
                    broadcast_group_directory(db_pool, nodes).await?;
                    sent?;
                }
                Err(error) => refused = Some((GroupCall::Create(label), error)),
            }
        }
        DataplaneToController::JoinGroup { group_id } => {
            let joined = async {
                let group = find_group(db_pool, group_id).await?;
                add_group_member(db_pool, group.id, node_id).await
            };
            match joined.await {
                Ok(()) => info!("Node {} joined multicast group {}.", node_id, group_id),
                Err(error) => refused = Some((GroupCall::Join(group_id), error)),
            }
        }
        DataplaneToController::LeaveGroup { group_id } => {
            let left = async {
                let group = find_group(db_pool, group_id).await?;
                remove_group_member(db_pool, group.id, node_id).await
            };
            match left.await {
                Ok(()) => info!("Node {} left multicast group {}.", node_id, group_id),
                Err(error) => refused = Some((GroupCall::Leave(group_id), error)),
            }
        }
        DataplaneToController::SetGroupRoutes { group_id, edges } => {
            let trees = vec![GroupRouteTree {
                tree_id: 0,
                weight: None,
                edges,
            }];
            refused = set_group_routes(db_pool, &context.events, node_id, group_id, trees)
                .await
                .err()
                .map(|error| (GroupCall::SetRoutes(group_id), error));
        }
        DataplaneToController::SetGroupRoutesMulti { group_id, trees } => {
            refused = set_group_routes(db_pool, &context.events, node_id, group_id, trees)
                .await
                .err()
                .map(|error| (GroupCall::SetRoutes(group_id), error));
        }

        DataplaneToController::ProbeLinkResult {
            probe_id,
            from_node_id,
            to_node_id,
            bandwidth_mbps,
        } => {
            info!(
                "Probe {} result: node {} → node {} = {:.2} Mbps",
                probe_id, from_node_id, to_node_id, bandwidth_mbps,
            );
            if let Err(e) = sqlx::query(
                "INSERT INTO probe_results (probe_id, from_node_id, to_node_id, bandwidth_mbps) VALUES ($1, $2, $3, $4)"
            )
                .bind(probe_id as i64)
                .bind(from_node_id as i32)
                .bind(to_node_id as i32)
                .bind(bandwidth_mbps)
                .execute(db_pool)
                .await
            {
                error!("Failed to insert probe result: {}", e);
            }
        }
    }
    if let Some((call, error)) = refused {
        // The node need not see the errors of the database.
        let reason = if error.is::<sqlx::Error>() {
            error!(node_id, %call, %error, "Failed to carry out a group call");
            "the controller cannot store it, see the controller log".into()
        } else {
            warn!(node_id, %call, %error, "Refused a group call");
            error.to_string()
        };
        if reads_refusals {
            // On the same path as GroupCreated, so the answers keep the order of the calls.
            let refusal = ControllerToDataplane::GroupRefused { call, reason };
            socket.send(encode(&refusal)?).await?;
        }
    }
    Ok(())
}

async fn find_group(db_pool: &Pool<Postgres>, group_id: usize) -> AnyResult<Group> {
    let query = "SELECT id, src_node_id, group_ip FROM groups WHERE id = $1";
    let group = match i32::try_from(group_id) {
        Ok(id) => {
            sqlx::query_as(query)
                .bind(id)
                .fetch_optional(db_pool)
                .await?
        }
        Err(_) => None,
    };
    group.with_context(|| format!("group {group_id} does not exist"))
}

async fn broadcast_group_directory(db_pool: &Pool<Postgres>, nodes: &Nodes) -> AnyResult<()> {
    let groups = group_directory_entries(&load_group_directory(db_pool).await?);
    nodes
        .broadcast(encode(&ControllerToDataplane::InstallGroupDirectory {
            groups,
        })?)
        .await
}

fn group_directory_entries(groups: &[Group]) -> Vec<GroupDirectoryEntry> {
    let mut entries = Vec::with_capacity(groups.len());

    for group in groups {
        match group.group_ip.parse::<Ipv4Addr>() {
            Ok(ip) => entries.push(GroupDirectoryEntry {
                group_id: group.id as usize,
                group_ip: ip,
            }),
            Err(e) => warn!(
                "Skipping group {} due to invalid IP {}: {}",
                group.id, group.group_ip, e
            ),
        }
    }

    entries
}

async fn set_group_routes(
    db_pool: &Pool<Postgres>,
    events: &mpsc::Sender<DbEvent>,
    requester_node_id: usize,
    group_id: usize,
    trees: Vec<GroupRouteTree>,
) -> AnyResult<()> {
    let group = find_group(db_pool, group_id).await?;
    let source = group.src_node_id;
    anyhow::ensure!(
        source as usize == requester_node_id,
        "only node {source}, the source of group {group_id}, can set its routes"
    );
    let trees = canonicalize_group_route_trees(group_id, &trees).map_err(anyhow::Error::msg)?;

    let previous_trees = load_group_route_trees_for_group(db_pool, group.id).await?;
    replace_group_route_trees(db_pool, group.id, group.src_node_id, &trees).await?;
    // Only the database task sends group routes. An older list then never follows a newer one.
    let prior_nodes = previous_trees
        .into_iter()
        .flat_map(|tree| tree.edges)
        .flat_map(|(a, b)| [a, b])
        .collect();
    events
        .send(DbEvent::GroupRoutesSync {
            group_id: group.id,
            prior_nodes,
        })
        .await?;

    let total_edges = trees.iter().map(|tree| tree.edges.len()).sum::<usize>();
    info!(
        "Stored {} tree(s) ({} total edges) for group {} (src {}).",
        trees.len(),
        total_edges,
        group_id,
        group.src_node_id
    );

    Ok(())
}

async fn load_group_route_trees_for_group(
    db_pool: &Pool<Postgres>,
    group_id: i32,
) -> AnyResult<Vec<GroupRouteTree>> {
    let rows = sqlx::query_as::<_, DbGroupRoute>(
        r#"
        SELECT group_id, tree_id, src_node_id, weight, edges
        FROM group_routes
        WHERE group_id = $1
        ORDER BY tree_id ASC
        "#,
    )
    .bind(group_id)
    .fetch_all(db_pool)
    .await?;

    let mut trees = Vec::with_capacity(rows.len());
    for row in rows {
        let tree_id = usize::try_from(row.tree_id).map_err(|_| {
            anyhow::anyhow!(
                "group_routes.tree_id must be non-negative (group_id={}, tree_id={})",
                group_id,
                row.tree_id
            )
        })?;
        trees.push(GroupRouteTree {
            tree_id,
            weight: row.weight,
            edges: decode_tree_edges(row.edges)?,
        });
    }

    Ok(trees)
}

async fn replace_group_route_trees(
    db_pool: &Pool<Postgres>,
    group_id: i32,
    src_node_id: i32,
    trees: &[GroupRouteTree],
) -> AnyResult<()> {
    let mut tx = db_pool.begin().await?;
    sqlx::query("DELETE FROM group_routes WHERE group_id = $1")
        .bind(group_id)
        .execute(&mut *tx)
        .await?;

    for tree in trees {
        let tree_id = i32::try_from(tree.tree_id).map_err(|_| {
            anyhow::anyhow!(
                "tree_id {} exceeds i32 range for group {}",
                tree.tree_id,
                group_id
            )
        })?;

        let edges_json = encode_tree_edges(&tree.edges)?;
        sqlx::query(
            r#"
            INSERT INTO group_routes (group_id, tree_id, src_node_id, weight, edges, updated_at)
            VALUES ($1, $2, $3, $4, $5, EXTRACT(EPOCH FROM NOW())::BIGINT * 1000)
            "#,
        )
        .bind(group_id)
        .bind(tree_id)
        .bind(src_node_id)
        .bind(tree.weight)
        .bind(edges_json)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(())
}

fn decode_tree_edges(value: serde_json::Value) -> AnyResult<Vec<(u32, u32)>> {
    if let Ok(raw) = serde_json::from_value::<Vec<[u32; 2]>>(value.clone()) {
        return Ok(raw.into_iter().map(|pair| (pair[0], pair[1])).collect());
    }

    Ok(serde_json::from_value::<Vec<(u32, u32)>>(value)?)
}

fn encode_tree_edges(edges: &[(u32, u32)]) -> AnyResult<serde_json::Value> {
    Ok(serde_json::to_value(
        edges
            .iter()
            .map(|(a, b)| [*a, *b])
            .collect::<Vec<[u32; 2]>>(),
    )?)
}

/// Joining reserves a place in the update stream before we read the database.
/// Later changes arrive on the session queue after this ordered snapshot.
async fn node_state(
    context: &ConnectionContext,
    node_id: usize,
    mut messages: Vec<ControllerToDataplane>,
    topology_ready: bool,
) -> AnyResult<Vec<ControllerToDataplane>> {
    let db_pool = context.db_pool.as_ref();
    let config = &context.config;
    messages.extend(
        config
            .link_rates
            .iter()
            .filter(|link| link.src_node_id == node_id)
            .map(nodes::link_rate),
    );
    let routes = db_sync::load_routes(db_pool).await?;
    messages.push(db_sync::routes_for_node(routes, node_id));
    let groups = load_group_directory(db_pool).await?;
    messages.push(ControllerToDataplane::InstallGroupDirectory {
        groups: group_directory_entries(&groups),
    });
    if !groups.is_empty() {
        append_group_routes(db_pool, node_id, groups, &mut messages).await?;
    }

    let flows: Vec<DbFlow> = sqlx::query_as(
        "SELECT * FROM flows WHERE NOT is_finished
         AND (src_node_id = $1 OR dst_node_id = $1) ORDER BY id",
    )
    .bind(node_id as i32)
    .fetch_all(db_pool)
    .await?;
    if !flows.is_empty() {
        let ids: Vec<_> = flows.iter().map(|flow| flow.id).collect();
        let pins: Vec<DbFlowRoute> = sqlx::query_as(
            "SELECT flow_id, route_id FROM flow_routes
             WHERE flow_id = ANY($1) ORDER BY flow_id, route_id",
        )
        .bind(ids)
        .fetch_all(db_pool)
        .await?;
        messages.push(build_flows_for_node(flows, &pins, config.flow_transport));
    }
    if topology_ready {
        messages.push(ControllerToDataplane::TopologyReady);
    }
    Ok(messages)
}

async fn append_group_routes(
    db_pool: &Pool<Postgres>,
    node_id: usize,
    groups: Vec<Group>,
    messages: &mut Vec<ControllerToDataplane>,
) -> AnyResult<()> {
    let stored_routes = sqlx::query_as::<_, DbGroupRoute>(
        r#"
        SELECT group_id, tree_id, src_node_id, weight, edges
        FROM group_routes
        ORDER BY group_id ASC, tree_id ASC
        "#,
    )
    .fetch_all(db_pool)
    .await?;

    let by_group = build_group_routes_snapshot_trees(groups, stored_routes)?;

    for (group_id, (src_node_id, trees)) in by_group {
        let members = load_group_members(db_pool, group_id).await?;
        let member_set: HashSet<u32> = members.iter().map(|m| m.node_id as u32).collect();
        messages.push(group_routes_snapshot(
            group_id,
            src_node_id,
            &trees,
            node_id,
            &member_set,
        )?);
    }
    Ok(())
}

fn build_group_routes_snapshot_trees(
    groups: Vec<crate::models::Group>,
    stored_routes: Vec<DbGroupRoute>,
) -> AnyResult<BTreeMap<i32, (i32, Vec<GroupRouteTree>)>> {
    let mut by_group: BTreeMap<i32, (i32, Vec<GroupRouteTree>)> = groups
        .into_iter()
        .map(|group| (group.id, (group.src_node_id, Vec::new())))
        .collect();

    for group_route in stored_routes {
        let Some((group_src_node_id, trees)) = by_group.get_mut(&group_route.group_id) else {
            warn!(
                "Skipping group_routes row for unknown group {}.",
                group_route.group_id
            );
            continue;
        };

        let tree_id = match usize::try_from(group_route.tree_id) {
            Ok(tree_id) => tree_id,
            Err(_) => {
                warn!(
                    "Skipping invalid group_routes row with negative tree_id={} for group {}.",
                    group_route.tree_id, group_route.group_id
                );
                continue;
            }
        };

        if *group_src_node_id != group_route.src_node_id {
            warn!(
                "Group {} has mismatched src_node_id values (groups={}, group_routes={}).",
                group_route.group_id, *group_src_node_id, group_route.src_node_id
            );
        }

        trees.push(GroupRouteTree {
            tree_id,
            weight: group_route.weight,
            edges: decode_tree_edges(group_route.edges)?,
        });
    }

    Ok(by_group)
}

fn group_routes_snapshot(
    group_id: i32,
    src_node_id: i32,
    trees: &[GroupRouteTree],
    node_id: usize,
    member_set: &HashSet<u32>,
) -> AnyResult<ControllerToDataplane> {
    let group_id_usize = usize::try_from(group_id).map_err(|_| {
        anyhow::anyhow!("group_routes.group_id must be non-negative (group_id={group_id})")
    })?;
    let src_node_id_u32 = u32::try_from(src_node_id).map_err(|_| {
        anyhow::anyhow!(
            "group_routes.src_node_id must be non-negative (group_id={}, src_node_id={})",
            group_id,
            src_node_id
        )
    })?;
    let routes = build_group_routes_for_node_multitree(
        group_id_usize,
        src_node_id_u32,
        trees,
        node_id as u32,
        member_set,
    )
    .map_err(anyhow::Error::msg)?;

    let message = ControllerToDataplane::InstallGroupRoutes {
        group_id: group_id_usize,
        src_node_id: src_node_id_u32 as usize,
        routes,
    };
    Ok(message)
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "postgres-tests")]
    mod group_routes;
    #[cfg(feature = "postgres-tests")]
    mod reports;

    use std::collections::HashSet;

    use crate::models::{DbGroupRoute, Group};
    use nextmini_messages::{ControllerToDataplane, GroupRouteTree};
    use serde_json::json;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{MaybeTlsStream, connect_async};

    use super::*;

    fn context(db_pool: Pool<Postgres>) -> ConnectionContext {
        ConnectionContext::new(Arc::new(db_pool), Config::default(), None, None)
    }

    #[test]
    fn only_successful_metrics_inserts_log_at_debug() -> AnyResult<()> {
        let (reader, writer) = std::io::pipe()?;
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(move || writer.try_clone().unwrap())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            log_insert(1, "Metrics", 2, Ok(2));
            log_insert(1, "AppFlowStart", 2, Ok(2));
            log_insert(1, "Metrics", 2, Err(sqlx::Error::PoolClosed));
        });
        let log = std::io::read_to_string(reader)?;
        let levels: Vec<_> = log
            .lines()
            .filter_map(|line| line.split_whitespace().next())
            .collect();
        assert_eq!(levels, ["DEBUG", "INFO", "ERROR"]);
        Ok(())
    }

    async fn sockets() -> (WebSocketStream<MaybeTlsStream<TcpStream>>, Socket) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (node, stream) = tokio::join!(connect_async(url), async {
            accept(listener.accept().await.unwrap().0, None).await
        });
        (node.unwrap().0, stream.unwrap())
    }

    async fn open(context: &ConnectionContext) -> WebSocketStream<MaybeTlsStream<TcpStream>> {
        let (node, stream) = sockets().await;
        tokio::spawn(handle_connection(stream, context.clone()));
        node
    }

    #[tokio::test]
    async fn registration_limits_frames_and_fragmented_messages() -> AnyResult<()> {
        use tokio_tungstenite::tungstenite::protocol::frame::coding::{Data, OpCode};
        use tokio_tungstenite::tungstenite::{Error, protocol::frame::Frame};
        let (mut node, mut socket) = sockets().await;
        for (kind, last) in [(Data::Binary, false), (Data::Continue, true)] {
            let frame = Frame::message(vec![0; 2049], OpCode::Data(kind), last);
            node.send(Message::Frame(frame)).await?;
        }
        assert!(matches!(socket.next().await, Some(Err(Error::Capacity(_)))));
        assert_eq!(socket.get_config().max_frame_size, Some(4096));
        Ok(())
    }

    #[tokio::test]
    async fn invite_port_refuses_tls12() -> AnyResult<()> {
        use tokio_rustls::rustls::{self, ClientConfig, RootCertStore, crypto::aws_lc_rs};
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let stream = TcpStream::connect(listener.local_addr()?).await?;
        let tls = Signer::generate()?.acceptor()?;
        let config = ClientConfig::builder_with_provider(aws_lc_rs::default_provider().into())
            .with_protocol_versions(&[&rustls::version::TLS12])?
            .with_root_certificates(RootCertStore::empty())
            .with_no_client_auth();
        let client = tokio_rustls::TlsConnector::from(Arc::new(config));
        let (server, result) = tokio::join!(
            accept(listener.accept().await?.0, Some(tls)),
            client.connect("localhost".try_into()?, stream)
        );
        assert!(server.is_err());
        let error = result.unwrap_err();
        let alert = rustls::Error::AlertReceived(rustls::AlertDescription::ProtocolVersion);
        assert_eq!(error.get_ref().and_then(|e| e.downcast_ref()), Some(&alert));
        Ok(())
    }

    #[tokio::test]
    async fn unreadable_startup_explains_the_version_requirement() {
        let context =
            context(PgPoolOptions::new().connect_lazy_with(PgConnectOptions::new_without_pgpass()));
        let mut node = open(&context).await;
        node.send(Message::binary(vec![0xc1])).await.unwrap();
        let reply = timeout(Duration::from_secs(2), node.next()).await.unwrap();
        assert!(matches!(reply, Some(Ok(Message::Close(Some(frame))))
            if frame.code == CloseCode::Policy && frame.reason.as_str() == "cannot read StartUp, use the same version for the controller and all nodes"));
    }

    #[tokio::test]
    async fn checks_the_invite_before_the_number_or_database() -> AnyResult<()> {
        let database = TcpListener::bind("127.0.0.1:0").await?;
        let options = PgConnectOptions::new_without_pgpass()
            .host("127.0.0.1")
            .port(database.local_addr()?.port());
        let signer = Signer::generate()?;
        let proof = signer.proof();
        let context = ConnectionContext::new(
            Arc::new(PgPoolOptions::new().connect_lazy_with(options)),
            toml::from_str("require_invite = true")?,
            Some(signer),
            None,
        );
        let wrong = Signer::generate()?.proof();
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256)?;
        for (id, invite, reason) in [
            (Some(1), None, "registration refused"),
            (Some(1), Some(wrong.clone()), "registration refused"),
            (None, Some(wrong.clone()), "registration refused"),
            (Some(MAX_WIRE_ID + 1), Some(wrong), "registration refused"),
            (
                Some(MAX_WIRE_ID + 1),
                Some(proof),
                "node ID 16777216 exceeds 16777215",
            ),
        ] {
            let mut node = open(&context).await;
            let request = DataplaneToController::StartUp {
                node_id: id,
                private_network_name: String::new(),
                private_network_addr: String::new(),
                public_network_addr: String::new(),
                tls_key: key.public_key_raw().to_vec(),
                invite: invite.clone(),
                node_key: None,
                reads_refusals: false,
                allow_exit: false,
            };
            if let Some(secret) = invite {
                assert!(!format!("{request:?}").contains(&secret.0));
            }
            node.send(Message::binary(rmp_serde::to_vec(&request)?))
                .await?;
            tokio::select! {
                _ = database.accept() => panic!("uninvited node reached the database"),
                reply = timeout(Duration::from_secs(2), node.next()) => assert!(matches!(
                    reply?, Some(Ok(Message::Close(Some(frame))))
                    if frame.code == CloseCode::Policy && frame.reason.as_str() == reason
                )),
            }
        }
        Ok(())
    }

    /// Connects a node and sends its StartUp message.
    async fn join(
        context: &ConnectionContext,
        node_id: usize,
        address: &str,
    ) -> WebSocketStream<MaybeTlsStream<TcpStream>> {
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        let key = key.public_key_raw().to_vec();
        register(context, node_id, address, key, None).await
    }

    async fn register(
        context: &ConnectionContext,
        node_id: usize,
        address: &str,
        key: Vec<u8>,
        node_key: Option<String>,
    ) -> WebSocketStream<MaybeTlsStream<TcpStream>> {
        let mut node = open(context).await;
        let request = DataplaneToController::StartUp {
            private_network_name: String::new(),
            private_network_addr: address.into(),
            public_network_addr: address.into(),
            node_id: Some(node_id),
            tls_key: key,
            invite: None,
            node_key,
            reads_refusals: false,
            allow_exit: false,
        };
        let request = Message::binary(rmp_serde::to_vec(&request).unwrap());
        node.send(request).await.unwrap();
        node
    }

    #[tokio::test]
    async fn refuses_an_invalid_key_before_saving_the_node() {
        let database = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let options = PgConnectOptions::new_without_pgpass()
            .host("127.0.0.1")
            .port(database.local_addr().unwrap().port());
        let context = context(PgPoolOptions::new().connect_lazy_with(options));
        let tls = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        let tls = tls.public_key_raw().to_vec();
        let tls_keys = [vec![4; 64], vec![4; 66], vec![0; 65]].map(|key| (key, None, "P-256"));
        let node_keys = [
            "4b".repeat(31),
            "4B".repeat(32),
            "ab".repeat(32), // The top bit is set.
            "00".repeat(32), // This one and the next have a low order.
            format!("01{}", "00".repeat(31)),
        ]
        .map(|digits| (tls.clone(), Some(format!("nodekey:{digits}")), "node_key"));
        for (tls_key, node_key, reason) in tls_keys.into_iter().chain(node_keys) {
            let mut node = register(&context, 1, "", tls_key, node_key.clone()).await;
            tokio::select! {
                _ = database.accept() => panic!("invalid key reached database: {node_key:?}"),
                reply = node.next() => assert!(matches!(reply, Some(Ok(Message::Close(Some(frame)))) if frame.reason.contains(reason))),
            }
        }
    }

    #[tokio::test]
    async fn registration_rejects_node_zero_before_saving() {
        let database = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let options = PgConnectOptions::new_without_pgpass()
            .host("127.0.0.1")
            .port(database.local_addr().unwrap().port());
        let context = context(PgPoolOptions::new().connect_lazy_with(options));
        let mut node = join(&context, 0, "127.0.0.1:1").await;
        tokio::select! {
            _ = database.accept() => panic!("node 0 reached the database"),
            reply = node.next() => assert!(matches!(reply, Some(Ok(Message::Close(Some(frame))))
                if frame.code == CloseCode::Policy && frame.reason.contains("set node_id"))),
        }
    }

    #[tokio::test]
    async fn registration_rejects_a_node_outside_the_path_header_before_saving() {
        let database = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let options = PgConnectOptions::new_without_pgpass()
            .host("127.0.0.1")
            .port(database.local_addr().unwrap().port());
        let context = context(PgPoolOptions::new().connect_lazy_with(options));
        let mut node = join(&context, 16_777_216, "127.0.0.1:1").await;
        tokio::select! {
            _ = database.accept() => panic!("invalid node reached the database"),
            reply = node.next() => assert!(matches!(reply, Some(Ok(Message::Close(Some(frame))))
                if frame.code == CloseCode::Policy && frame.reason.contains("16777215"))),
        }
    }

    #[cfg(feature = "postgres-tests")]
    #[sqlx::test]
    async fn hand_written_route_ids_cannot_enter_the_tree_range(
        pool: Pool<Postgres>,
    ) -> AnyResult<()> {
        crate::db::apply_schema(&mut *pool.acquire().await?).await?;
        sqlx::query(
            "INSERT INTO routes (route_id, src_node_id, dst_node_id, edges)
            VALUES (8388607,1,2,'[[1,2]]'), (8388608,1,2,'[[1,2]]')",
        )
        .execute(&pool)
        .await?;
        let message = db_sync::routes_for_node(db_sync::load_routes(&pool).await?, 1);
        let ControllerToDataplane::InstallRoutes { routes } = message else {
            unreachable!()
        };
        assert_eq!(
            routes.iter().map(|r| r.route_id).collect::<Vec<_>>(),
            [8_388_607]
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_node_is_not_connected_before_its_address_is_saved() {
        // This socket stands in for the database.
        let database = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let options = PgConnectOptions::new_without_pgpass()
            .host("127.0.0.1")
            .port(database.local_addr().unwrap().port());
        let context = context(PgPoolOptions::new().connect_lazy_with(options));

        tokio::time::timeout(Duration::from_secs(10), async {
            let mut node = join(&context, 1, "127.0.0.1:1").await;
            let (query, _) = database.accept().await.unwrap();
            let connected = context.nodes.ids().await.unwrap().contains(&1);
            assert!(!connected, "others can read the address of its last run");

            // A node whose address cannot be saved is turned away.
            drop(query);
            let reply = node.next().await;
            assert!(!matches!(reply, Some(Ok(_))), "{reply:?}");
            assert!(context.nodes.ids().await.unwrap().is_empty());
        })
        .await
        .expect("the registration ends when the database fails");
    }

    #[tokio::test]
    async fn a_second_node_with_the_same_id_or_key_is_turned_away_with_the_reason() {
        // Even the address write in flight reserves the ID and key. Other nodes must
        // not see this connection until that write succeeds.
        let database = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let options = PgConnectOptions::new_without_pgpass()
            .host("127.0.0.1")
            .port(database.local_addr().unwrap().port());
        let context = context(PgPoolOptions::new().connect_lazy_with(options));
        let tls = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        let tls = tls.public_key_raw().to_vec();
        let key = Some(format!("nodekey:{}", "4b".repeat(32)));
        let _first = register(&context, 3, "127.0.0.1:1", tls.clone(), key.clone()).await;
        let (_pending, _) = database.accept().await.unwrap();
        for (id, reason) in [
            (3, "node ID 3 is already in use"),
            (4, "node 4 sent the node_key of node 3"),
        ] {
            let mut second = register(&context, id, "127.0.0.1:2", tls.clone(), key.clone()).await;
            let reply = tokio::time::timeout(Duration::from_secs(5), second.next())
                .await
                .expect("the second node waits forever");
            let Some(Ok(Message::Close(Some(refusal)))) = reply else {
                panic!("{reply:?}");
            };
            assert_eq!(refusal.reason.as_str(), reason);
        }
    }

    #[cfg(feature = "postgres-tests")]
    #[sqlx::test]
    async fn a_refused_duplicate_preserves_the_live_address_and_connection(
        db_pool: Pool<Postgres>,
    ) -> AnyResult<()> {
        crate::db::apply_schema(&mut *db_pool.acquire().await?).await?;
        let config = Config {
            protocol: nextmini_messages::Protocol::Quic,
            ..Config::default()
        };
        let context = ConnectionContext::new(
            Arc::new(db_pool.clone()),
            config,
            Some(Signer::generate()?),
            None,
        );
        let mut first = join(&context, 3, "192.0.2.3:1").await;
        let reply = first.next().await.unwrap()?.into_data();
        assert!(matches!(
            rmp_serde::from_slice(&reply)?,
            ControllerToDataplane::StartUp { quic: Some(_), .. }
        ));
        let mut second = join(&context, 3, "192.0.2.3:2").await;
        let reply = tokio::time::timeout(Duration::from_secs(5), second.next()).await?;
        let Some(Ok(Message::Close(Some(refusal)))) = reply else {
            panic!("{reply:?}");
        };
        assert_eq!(refusal.reason.as_str(), "node ID 3 is already in use");
        let saved: String = sqlx::query_scalar("SELECT public_network_addr FROM nodes WHERE id=3")
            .fetch_one(&db_pool)
            .await?;
        assert_eq!(saved, "192.0.2.3:1");
        first.send(Message::Ping(vec![9].into())).await?;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !matches!(first.next().await.unwrap().unwrap(), Message::Pong(_)) {}
        })
        .await?;
        Ok(())
    }

    #[cfg(feature = "postgres-tests")]
    #[sqlx::test]
    async fn simultaneous_neighbors_receive_startup_first_and_exactly_one_dial(
        db_pool: Pool<Postgres>,
    ) -> AnyResult<()> {
        crate::db::apply_schema(&mut *db_pool.acquire().await?).await?;
        // Let both connections present their IDs before the first address can be saved.
        let mut transaction = db_pool.begin().await?;
        sqlx::query("LOCK TABLE nodes IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *transaction)
            .await?;
        let mut config = Config::default();
        config.topology.edges = vec![(1, 2)];
        let context = ConnectionContext::new(Arc::new(db_pool), config, None, None);
        let (mut first, mut second) = tokio::join!(
            join(&context, 1, "192.0.2.1:1"),
            join(&context, 2, "192.0.2.2:2"),
        );

        transaction.commit().await?;

        async fn address(
            node: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
            peer: usize,
        ) -> bool {
            let first = node.next().await.unwrap().unwrap().into_data();
            assert!(matches!(
                rmp_serde::from_slice::<ControllerToDataplane>(&first).unwrap(),
                ControllerToDataplane::StartUp { .. }
            ));
            let mut dial = None;
            let mut directory = false;
            while !directory || dial.is_none() {
                let message = node.next().await.unwrap().unwrap().into_data();
                match rmp_serde::from_slice(&message).unwrap() {
                    ControllerToDataplane::AddNode { remote_node_id, .. } => {
                        assert_eq!(remote_node_id, peer);
                        assert!(dial.replace(true).is_none(), "duplicate peer announcement");
                    }
                    ControllerToDataplane::AddNodeAddress { remote_node_id, .. } => {
                        assert_eq!(remote_node_id, peer);
                        assert!(dial.replace(false).is_none(), "duplicate peer announcement");
                    }
                    ControllerToDataplane::InstallGroupDirectory { .. } => directory = true,
                    _ => {}
                }
            }
            dial.unwrap()
        }
        let (a, b) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(address(&mut first, 2), address(&mut second, 1))
        })
        .await?;
        assert_ne!(a, b, "only one neighbor should dial");
        Ok(())
    }

    #[cfg(feature = "postgres-tests")]
    #[sqlx::test]
    async fn replaying_a_start_does_not_reopen_a_finished_flow(
        db_pool: Pool<Postgres>,
    ) -> AnyResult<()> {
        crate::db::apply_schema(&mut *db_pool.acquire().await?).await?;
        let id: i32 = sqlx::query_scalar(
            "INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_len_bytes, start_time, finish_time, is_finished)
             VALUES (1, 2, 'bytes', 1000, 10, 50, TRUE) RETURNING id",
        ).fetch_one(&db_pool).await?;
        let context = context(db_pool.clone());
        let mut node = join(&context, 1, "127.0.0.1:1").await;
        read_control(&mut node).await;
        let start = DataplaneToController::UserFlowStart {
            flows: vec![nextmini_messages::UserFlowStart {
                controller_id: id,
                flow_id: [0; 16],
                start_time: 10,
            }],
        };
        node.send(Message::binary(rmp_serde::to_vec(&start)?))
            .await?;
        node.send(Message::Ping(vec![1].into())).await?;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !matches!(node.next().await.unwrap().unwrap(), Message::Pong(_)) {}
        })
        .await?;
        let row: (bool, i64, i64) =
            sqlx::query_as("SELECT is_finished, start_time, finish_time FROM flows WHERE id = $1")
                .bind(id)
                .fetch_one(&db_pool)
                .await?;
        assert_eq!(row, (true, 10, 50));
        Ok(())
    }

    /// Needs PostgreSQL at `DATABASE_URL`.
    #[cfg(feature = "postgres-tests")]
    #[sqlx::test]
    async fn max_mode_nodes_learn_the_new_address_of_every_peer_that_rejoins(
        db_pool: Pool<Postgres>,
    ) -> AnyResult<()> {
        crate::db::apply_schema(&mut *db_pool.acquire().await?).await?;
        let mut config = Config::default();
        // Nodes 1 and 3 are not neighbors.
        config.topology.edges = vec![(1, 2), (2, 3)];
        let context = ConnectionContext::new(Arc::new(db_pool), config, None, None);
        assert_ne!(context.config.max_server_port, 0);

        let mut first = join(&context, 1, "192.0.2.1:8080").await;
        for address in ["192.0.2.3:8080", "192.0.2.4:9090"] {
            let mut third = join(&context, 3, address).await;
            assert_eq!(
                peer_address(&mut third).await,
                (1, "192.0.2.1:8080".into()),
                "the new node learns about a node that it has no link to"
            );
            assert_eq!(peer_address(&mut first).await, (3, address.into()));
            third.close(None).await.unwrap();
            wait_for_leave(&context, 3).await;
        }
        Ok(())
    }

    #[cfg(feature = "postgres-tests")]
    async fn wait_for_leave(context: &ConnectionContext, id: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while context.nodes.ids().await.unwrap().contains(&id) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("node did not disconnect");
    }

    #[cfg(feature = "postgres-tests")]
    async fn peer_address(
        node: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    ) -> (usize, String) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let message = node.next().await.unwrap().unwrap();
                if let Ok(ControllerToDataplane::AddNodeAddress {
                    remote_node_id,
                    remote_addr,
                    ..
                }) = rmp_serde::from_slice(&message.into_data())
                {
                    return (remote_node_id, remote_addr);
                }
            }
        })
        .await
        .expect("no new peer address arrived")
    }

    #[cfg(feature = "postgres-tests")]
    async fn read_control(
        socket: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    ) -> ControllerToDataplane {
        let frame = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .expect("controller did not send the next part of the snapshot")
            .unwrap()
            .unwrap();
        rmp_serde::from_slice(&frame.into_data()).unwrap()
    }

    #[cfg(feature = "postgres-tests")]
    #[sqlx::test]
    async fn rejoining_gets_current_rates_routes_groups_unfinished_flows_and_readiness(
        pool: Pool<Postgres>,
    ) -> AnyResult<()> {
        use nextmini_messages::ControllerToDataplane::*;
        crate::db::apply_schema(&mut *pool.acquire().await?).await?;
        let mut config = Config::default();
        config.topology.n_nodes = Some(2);
        config.topology.edges = vec![(1, 2)];
        for (src_node_id, dst_node_id) in [(1, 2), (2, 1)] {
            config.link_rates.push(crate::config::LinkRate {
                src_node_id,
                dst_node_id,
                rate: 5000,
                bucket_size: 500,
            });
        }
        let context = ConnectionContext::new(Arc::new(pool.clone()), config, None, None);
        let mut one = join(&context, 1, "192.0.2.1:1").await;
        let mut two = join(&context, 2, "192.0.2.2:2").await;
        for (node_id, socket) in [(1, &mut one), (2, &mut two)] {
            assert!(matches!(read_control(socket).await, StartUp { .. }));
            let ready = DataplaneToController::NodeTopologyReady { node_id };
            socket
                .send(Message::binary(rmp_serde::to_vec(&ready)?))
                .await?;
        }
        for socket in [&mut one, &mut two] {
            let mut prior = None;
            loop {
                let msg = read_control(socket).await;
                if matches!(msg, TopologyReady) {
                    assert!(matches!(prior, Some(SetLinkRate { .. })));
                    break;
                }
                prior = Some(msg);
            }
        }
        one.close(None).await?;
        wait_for_leave(&context, 1).await;

        sqlx::query(
            "INSERT INTO routes (route_id, src_node_id, dst_node_id, edges)
            VALUES (9,1,2,'[[1,2]]'),(5,1,2,'[[1,2]]')",
        )
        .execute(&pool)
        .await?;
        sqlx::query("INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_len_bytes, is_finished)
            VALUES (1,2,'bytes',200,false),(1,2,'bytes',100,true),(2,3,'bytes',500,false)")
            .execute(&pool).await?;
        sqlx::query("INSERT INTO flow_routes (flow_id, route_id) VALUES (1,9)")
            .execute(&pool)
            .await?;
        let group = create_group(
            &pool,
            "later",
            1,
            context.config.multicast_pool_base,
            context.config.multicast_pool_mask,
        )
        .await?;
        add_group_member(&pool, group.id, 2).await?;
        replace_group_route_trees(
            &pool,
            group.id,
            1,
            &[GroupRouteTree {
                tree_id: 0,
                weight: None,
                edges: vec![(1, 2)],
            }],
        )
        .await?;

        let snapshot = || {
            node_state(
                &context,
                1,
                vec![AddNode {
                    remote_node_id: 2,
                    remote_addr: "192.0.2.2:2".into(),
                    tunnel: None,
                }],
                true,
            )
        };
        let first = snapshot().await?;
        assert_eq!(first, snapshot().await?);
        assert_eq!(first.len(), 7);

        let mut one = join(&context, 1, "192.0.2.1:3").await;
        assert!(matches!(
            read_control(&mut one).await,
            StartUp { node_id: 1, .. }
        ));
        assert!(matches!(
            read_control(&mut one).await,
            AddNode {
                remote_node_id: 2,
                ..
            }
        ));
        assert!(
            matches!(read_control(&mut one).await, SetLinkRate {node_id:2,spec} if spec.rate==5000 && spec.bucket_size==500)
        );
        let InstallRoutes { routes } = read_control(&mut one).await else {
            panic!("missing routes")
        };
        assert_eq!(
            routes.iter().map(|r| r.route_id).collect::<Vec<_>>(),
            [5, 9]
        );
        assert!(
            matches!(read_control(&mut one).await, InstallGroupDirectory {groups} if groups.len()==1 && groups[0].group_id==1)
        );
        assert!(
            matches!(read_control(&mut one).await, InstallGroupRoutes{group_id:1, routes,..} if routes.len()==1 && routes[0].next_hops==[2])
        );
        assert!(
            matches!(read_control(&mut one).await, AddFlows{flows} if flows.len()==1 && flows[0].controller_id==Some(1) && flows[0].route_id==Some(9))
        );
        assert_eq!(read_control(&mut one).await, TopologyReady);
        let ready = DataplaneToController::NodeTopologyReady { node_id: 1 };
        one.send(Message::binary(rmp_serde::to_vec(&ready)?))
            .await?;
        assert!(matches!(
            read_control(&mut two).await,
            AddNodeAddress {
                remote_node_id: 1,
                ..
            }
        ));
        assert!(matches!(
            read_control(&mut two).await,
            SetLinkRate { node_id: 1, .. }
        ));
        Ok(())
    }

    #[cfg(feature = "postgres-tests")]
    #[sqlx::test]
    async fn deleting_the_last_route_installs_an_empty_table(
        pool: Pool<Postgres>,
    ) -> AnyResult<()> {
        use nextmini_messages::ControllerToDataplane::*;
        crate::db::apply_schema(&mut *pool.acquire().await?).await?;
        sqlx::query("INSERT INTO routes(src_node_id,dst_node_id,edges) VALUES(1,2,'[[1,2]]')")
            .execute(&pool)
            .await?;
        let context = context(pool.clone());
        setup_notifications(&pool, context.events.clone()).await;
        let mut first = join(&context, 1, "192.0.2.1:1").await;
        assert!(matches!(read_control(&mut first).await, StartUp { .. }));
        assert!(matches!(read_control(&mut first).await, InstallRoutes{routes} if routes.len()==1));
        assert!(matches!(
            read_control(&mut first).await,
            InstallGroupDirectory { .. }
        ));
        sqlx::query("DELETE FROM routes").execute(&pool).await?;
        assert_eq!(
            read_control(&mut first).await,
            InstallRoutes { routes: vec![] }
        );
        Ok(())
    }

    #[cfg(feature = "postgres-tests")]
    #[sqlx::test]
    async fn updates_during_join_follow_the_snapshot(pool: Pool<Postgres>) -> AnyResult<()> {
        use nextmini_messages::ControllerToDataplane::*;
        crate::db::apply_schema(&mut *pool.acquire().await?).await?;
        let mut transaction = pool.begin().await?;
        sqlx::query("LOCK TABLE routes IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *transaction)
            .await?;
        let context = context(pool);
        let mut node = join(&context, 1, "192.0.2.1:1").await;
        assert!(matches!(read_control(&mut node).await, StartUp { .. }));
        let probe = ProbeLink {
            remote_node_id: 2,
            probe_id: 42,
            probe_bytes: 1000,
        };
        context.nodes.send(1, encode(&probe)?).await?;
        sqlx::query("INSERT INTO routes (src_node_id,dst_node_id,edges) VALUES(1,2,'[[1,2]]')")
            .execute(&mut *transaction)
            .await?;
        transaction.commit().await?;
        assert!(
            matches!(read_control(&mut node).await, InstallRoutes {routes} if routes.len() == 1)
        );
        assert_eq!(
            read_control(&mut node).await,
            InstallGroupDirectory { groups: vec![] }
        );
        assert_eq!(read_control(&mut node).await, probe);
        Ok(())
    }

    #[tokio::test]
    async fn reading_the_next_frame_flushes_the_automatic_pong() {
        let (mut node, mut controller) = sockets().await;
        let counter = 19u64.to_be_bytes().to_vec();
        node.send(Message::Ping(counter.clone().into()))
            .await
            .unwrap();
        assert!(matches!(
            controller.next().await,
            Some(Ok(Message::Ping(_)))
        ));
        tokio::select! {
            seen = controller.next() => panic!("unexpected second frame: {seen:?}"),
            pong = tokio::time::timeout(Duration::from_secs(1),node.next()) => {
                assert_eq!(pong.unwrap().unwrap().unwrap(),Message::Pong(counter.into()));
            }
        }
    }

    #[cfg(feature = "postgres-tests")]
    #[sqlx::test]
    async fn thirty_seconds_without_a_frame_frees_the_node_id(
        pool: Pool<Postgres>,
    ) -> AnyResult<()> {
        crate::db::apply_schema(&mut *pool.acquire().await?).await?;
        let context = context(pool);
        let mut silent = join(&context, 1, "192.0.2.1:1").await;
        assert!(matches!(
            read_control(&mut silent).await,
            ControllerToDataplane::StartUp { .. }
        ));
        assert!(matches!(
            read_control(&mut silent).await,
            ControllerToDataplane::InstallRoutes { .. }
        ));
        assert!(matches!(
            read_control(&mut silent).await,
            ControllerToDataplane::InstallGroupDirectory { .. }
        ));
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(29)).await;
        assert_eq!(context.nodes.ids().await?, [1]);
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::time::resume();
        wait_for_leave(&context, 1).await;
        let mut replacement = join(&context, 1, "192.0.2.1:2").await;
        assert!(matches!(
            read_control(&mut replacement).await,
            ControllerToDataplane::StartUp { node_id: 1, .. }
        ));
        Ok(())
    }

    #[cfg(feature = "postgres-tests")]
    #[sqlx::test]
    async fn only_inbound_frames_extend_the_deadline(pool: Pool<Postgres>) -> AnyResult<()> {
        crate::db::apply_schema(&mut *pool.acquire().await?).await?;
        let context = context(pool);
        let mut node = join(&context, 1, "192.0.2.1:1").await;
        read_control(&mut node).await;
        read_control(&mut node).await;
        read_control(&mut node).await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(20)).await;
        tokio::time::resume();
        let ping = Message::Ping(vec![7].into());
        node.send(ping).await?;
        assert_eq!(node.next().await.unwrap()?, Message::Pong(vec![7].into()));
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(20)).await;
        tokio::time::resume();
        assert_eq!(context.nodes.ids().await?, [1]);
        let probe = ControllerToDataplane::ProbeLink {
            remote_node_id: 2,
            probe_id: 1,
            probe_bytes: 99,
        };
        context.nodes.send(1, encode(&probe)?).await?;
        assert_eq!(read_control(&mut node).await, probe);
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(11)).await;
        tokio::time::resume();
        wait_for_leave(&context, 1).await;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_blocked_socket_write_cannot_hold_the_node_id() {
        let (stream, _stalled) = tokio::io::duplex(1);
        let mut socket = WebSocketStream::from_raw_socket(stream, Role::Server, None).await;
        let (tx, mut rx) = mpsc::channel(1);
        tx.send(Message::binary(vec![1, 2, 3])).await.unwrap();
        let start = tokio::time::Instant::now();
        let result = next_frame(&mut socket, &mut rx, start + FRAME_TIMEOUT).await;
        assert!(result.unwrap_err().is::<tokio::time::error::Elapsed>());
        assert!(start.elapsed() >= Duration::from_secs(30));
        assert!(start.elapsed() <= Duration::from_secs(31));
    }

    #[test]
    fn resets_database_only_on_explicit_request() {
        for env in [None, Some("0"), Some("no"), Some("false"), Some("typo")] {
            assert!(!reset_requested(&[], env).unwrap());
            assert!(reset_requested(&["--reset-db".into()], env).unwrap());
        }
        for value in ["1", "true", "yes"] {
            assert!(reset_requested(&[], Some(value)).unwrap());
        }
        assert!(reset_requested(&["--reset".into()], None).is_err());
    }

    #[test]
    fn reconnect_snapshot_encodes_empty_routes_for_nonparticipant_node() {
        let trees = vec![GroupRouteTree {
            tree_id: 0,
            weight: None,
            edges: vec![(1, 2), (2, 3)],
        }];
        let members = HashSet::from([3u32]);

        let message = group_routes_snapshot(42, 1, &trees, 99, &members).unwrap();
        let payload = rmp_serde::to_vec(&message)
            .expect("snapshot payload should encode even when routes are empty");
        let decoded: ControllerToDataplane =
            rmp_serde::from_slice(&payload).expect("snapshot payload should decode");

        match decoded {
            ControllerToDataplane::InstallGroupRoutes {
                group_id,
                src_node_id,
                routes,
            } => {
                assert_eq!(group_id, 42);
                assert_eq!(src_node_id, 1);
                assert!(
                    routes.is_empty(),
                    "reconnect snapshot must still emit InstallGroupRoutes with an empty routes list to clear stale entries"
                );
            }
            other => panic!("expected InstallGroupRoutes snapshot, got {other:?}"),
        }
    }

    #[test]
    fn reconnect_snapshot_includes_groups_with_zero_trees() {
        let groups = vec![
            Group {
                id: 42,
                src_node_id: 1,
                group_ip: "239.0.0.1".to_string(),
            },
            Group {
                id: 77,
                src_node_id: 9,
                group_ip: "239.0.0.2".to_string(),
            },
        ];
        let stored_routes = vec![DbGroupRoute {
            group_id: 42,
            tree_id: 0,
            src_node_id: 99,
            weight: None,
            edges: json!([[1, 2], [2, 3]]),
        }];

        let by_group = build_group_routes_snapshot_trees(groups, stored_routes)
            .expect("snapshot trees should decode");

        assert_eq!(
            by_group.len(),
            2,
            "every group must appear in reconnect snapshot"
        );

        let (src_42, trees_42) = by_group.get(&42).expect("group 42 must be present");
        assert_eq!(
            *src_42, 1,
            "reconnect snapshot should use groups.src_node_id as source of truth"
        );
        assert_eq!(trees_42.len(), 1);

        let (src_77, trees_77) = by_group.get(&77).expect("group 77 must be present");
        assert_eq!(*src_77, 9);
        assert!(
            trees_77.is_empty(),
            "groups with no rows in group_routes must still emit an empty InstallGroupRoutes snapshot"
        );
    }
}
