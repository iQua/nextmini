mod addr;
mod config;
mod db;
mod db_sync;
mod models;
mod nodes;
mod route_ser;
mod routing;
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
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use tracing::{error, info, warn};

use anyhow::Result as AnyResult;
use nextmini_messages::{
    ControllerToDataplane, DataplaneToController, GroupDirectoryEntry, GroupRouteTree,
};

use crate::addr::normalize_private_network_name;
use crate::config::{Config, get_config};
use crate::db::{
    add_group_member, create_group, init_db, load_group_directory, load_group_members,
    remove_group_member, setup_flow_notification, setup_group_notification,
    setup_probe_notification, setup_route_notification,
};
use crate::db_sync::spawn_db_sync;
use crate::models::{DbFlow, DbFlowRoute, DbGroupRoute, Group, Node};
use crate::nodes::{Nodes, Session, encode};
use crate::utils::{
    StartupResponseParams, build_flows_for_node, build_group_routes_for_node_multitree,
    build_startup_response, canonicalize_group_route_trees,
};

type Socket = WebSocketStream<TcpStream>;
const FRAME_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct ConnectionContext {
    db_pool: Arc<Pool<Postgres>>,
    config: Arc<Config>,
    nodes: Nodes,
}

impl ConnectionContext {
    fn new(db_pool: Arc<Pool<Postgres>>, config: Config) -> Self {
        let nodes = Nodes::start(db_pool.clone(), &config);
        Self {
            db_pool,
            config: Arc::new(config),
            nodes,
        }
    }
}

fn reset_requested(args: &[std::ffi::OsString], env: Option<&str>) -> AnyResult<bool> {
    match args {
        [] => Ok(matches!(env, Some("1" | "true" | "yes"))),
        [flag] if flag == "--reset-db" => Ok(true),
        _ => anyhow::bail!("Usage: controller [--reset-db]"),
    }
}

#[tokio::main]
async fn main() -> AnyResult<()> {
    tracing_subscriber::fmt().init();
    let reset = reset_requested(
        &std::env::args_os().skip(1).collect::<Vec<_>>(),
        std::env::var("CONTROLLER_RESET_DB").ok().as_deref(),
    )?;
    let config = get_config("config.toml")?;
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
    info!(
        "The controller is now listening on port {} (backlog requested: {}).",
        config.port, listen_backlog
    );

    let context = ConnectionContext::new(db_pool.clone(), config);
    let (db_event_sender, db_event_receiver) = mpsc::channel(256);
    spawn_db_sync(
        db_pool.clone(),
        context.nodes.clone(),
        db_event_receiver,
        context.config.flow_transport,
    );

    // Set up database notifications.
    setup_route_notification(db_pool.clone(), db_event_sender.clone()).await;
    setup_flow_notification(db_pool.clone(), db_event_sender.clone()).await;
    setup_group_notification(db_pool.clone(), db_event_sender.clone()).await;
    setup_probe_notification(db_pool.clone(), db_event_sender.clone()).await;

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
        tokio::spawn(async move {
            let result: AnyResult<()> = async {
                let socket = timeout(FRAME_TIMEOUT, accept_async(stream)).await??;
                handle_connection(socket, context).await
            }
            .await;
            if let Err(error) = result {
                warn!(%peer, %error, "Control connection ended");
            }
        });
    }
}

async fn handle_connection(mut socket: Socket, context: ConnectionContext) -> AnyResult<()> {
    let Some(Message::Binary(data)) = timeout(FRAME_TIMEOUT, socket.next()).await?.transpose()?
    else {
        anyhow::bail!("Expected a binary StartUp message");
    };
    let deadline = Instant::now() + FRAME_TIMEOUT;
    let DataplaneToController::StartUp {
        node_id: Some(node_id),
        private_network_name,
        private_network_addr,
        public_network_addr,
    } = rmp_serde::from_slice(&data)?
    else {
        anyhow::bail!("Expected StartUp with a node ID");
    };
    let node = Node {
        id: i32::try_from(node_id)?,
        private_network_name: normalize_private_network_name(&private_network_name),
        private_network_addr,
        public_network_addr,
    };
    let Some(mut session) = timeout_at(deadline, context.nodes.join(node)).await?? else {
        let refusal = CloseFrame {
            code: CloseCode::Policy,
            reason: format!("node ID {node_id} is already in use").into(),
        };
        timeout_at(deadline, socket.send(Message::Close(Some(refusal)))).await??;
        return Ok(());
    };

    let result = serve(&mut socket, &context, &mut session, deadline).await;
    context.nodes.leave(session.key).await;
    info!("Connection closed for node {node_id}.");
    result
}

async fn serve(
    socket: &mut Socket,
    context: &ConnectionContext,
    session: &mut Session,
    mut deadline: Instant,
) -> AnyResult<()> {
    timeout_at(deadline, send_initial_state(socket, context, session)).await??;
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
                    handle_report(socket, context, &session.key, message),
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
) -> AnyResult<()> {
    let config = context.config.as_ref();
    let node_id = session.key.id;
    let node_spec = config
        .nodes
        .iter()
        .find(|node| node.node_id == node_id)
        .cloned();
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

async fn handle_report(
    socket: &mut Socket,
    context: &ConnectionContext,
    key: &nodes::Key,
    message: DataplaneToController,
) -> AnyResult<()> {
    let config = context.config.as_ref();
    let db_pool = context.db_pool.as_ref();
    let nodes = &context.nodes;
    let node_id = key.id;
    match message {
        DataplaneToController::StartUp { .. } => {
            anyhow::bail!("Repeated StartUp from node {node_id}")
        }
        DataplaneToController::Metrics { metrics } => {
            for metric in metrics {
                if metric.bytes != 0
                    && let Err(e) = db::insert_metric(db_pool, &metric).await
                {
                    error!(node_id, flow_id = ?metric.flow_id, "Failed to insert metric: {e}");
                }
            }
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
            for flow_start in flows {
                match sqlx::query(
                    r#"
                    UPDATE flows
                    SET start_time = $2
                    WHERE id = $1
                    "#,
                )
                .bind(flow_start.controller_id)
                .bind(flow_start.start_time)
                .execute(db_pool)
                .await
                {
                    Ok(result) => {
                        if result.rows_affected() > 0 {
                            info!(
                                "Recorded start_time {} for user space flow {}.",
                                flow_start.start_time, flow_start.controller_id
                            );
                        } else {
                            warn!(
                                "User space flow {} not found when recording start_time.",
                                flow_start.controller_id
                            );
                        }
                    }
                    Err(e) => {
                        error!(
                            "Failed to update start_time for user space flow {}: {}.",
                            flow_start.controller_id, e
                        );
                    }
                }
            }
        }
        DataplaneToController::FlowFinished { flows } => {
            for flow_finished in flows {
                let flow_id = flow_finished.flow_id;
                let controller_id = flow_finished.controller_id;

                if let Some(id) = controller_id {
                    // user space flow with controller_id
                    info!("Received FlowFinished message for user space flow {}.", id);

                    match sqlx::query(
                        r#"
                        UPDATE flows
                        SET is_finished = TRUE, finish_time = $2, start_time = COALESCE(start_time, $3)
                        WHERE id = $1
                        "#,
                    )
                    .bind(id)
                    .bind(flow_finished.finish_time)
                    .bind(flow_finished.start_time)
                    .execute(db_pool)
                    .await
                    {
                        Ok(result) => {
                            if result.rows_affected() > 0 {
                                info!("Marked user space flow {} as finished.", id);
                            } else {
                                warn!("User space flow {} not found in database.", id);
                            }
                        }
                        Err(e) => {
                            error!("Failed to update user space flow {}: {}.", id, e);
                        }
                    }
                } else {
                    // application flows reading from TUN interface without controller_id
                    let flow_id_slice = flow_id.as_ref();
                    let start_time = flow_finished.start_time;
                    let finish_time = flow_finished.finish_time;

                    info!(
                        "Received FlowFinished message for application flow [{}.{}.{}.{}:{} → {}.{}.{}.{}:{}] at start_time {} and finish_time {}.",
                        flow_id_slice[0],
                        flow_id_slice[1],
                        flow_id_slice[2],
                        flow_id_slice[3],
                        u16::from_be_bytes([flow_id_slice[8], flow_id_slice[9]]),
                        flow_id_slice[4],
                        flow_id_slice[5],
                        flow_id_slice[6],
                        flow_id_slice[7],
                        u16::from_be_bytes([flow_id_slice[10], flow_id_slice[11]]),
                        start_time,
                        finish_time
                    );

                    // updates the flow as finished (only if it already exists)
                    // if AppFlowStart hasn't arrived yet, this update will be ignored
                    match sqlx::query(
                        r#"
                        UPDATE app_flows
                        SET is_finished = TRUE, finish_time = $3
                        WHERE flow_id = $1 AND start_time = $2
                        "#,
                    )
                    .bind(flow_id_slice)
                    .bind(start_time)
                    .bind(finish_time)
                    .execute(db_pool)
                    .await
                    {
                        Ok(result) => {
                            if result.rows_affected() > 0 {
                                info!(
                                    "Marked application flow as finished (start_time: {}).",
                                    start_time
                                );
                            } else {
                                warn!(
                                    "FlowFinished for non-existent flow [{}.{}.{}.{}:{} → {}.{}.{}.{}:{}] (start_time: {}). \
                                    Either AppFlowStart hasn't arrived or flow_id was reused.",
                                    flow_id_slice[0],
                                    flow_id_slice[1],
                                    flow_id_slice[2],
                                    flow_id_slice[3],
                                    u16::from_be_bytes([flow_id_slice[8], flow_id_slice[9]]),
                                    flow_id_slice[4],
                                    flow_id_slice[5],
                                    flow_id_slice[6],
                                    flow_id_slice[7],
                                    u16::from_be_bytes([flow_id_slice[10], flow_id_slice[11]]),
                                    start_time
                                );
                            }
                        }
                        Err(e) => {
                            error!("Failed to update application flow: {}.", e);
                        }
                    }
                }
            }
        }
        DataplaneToController::AppFlowStart { appflows } => {
            for appflow in appflows {
                let flow_id_slice = appflow.flow_id.as_ref();
                let start_time = appflow.start_time;

                // checks if the record already exists to avoid consuming sequence numbers
                match sqlx::query(
                    r#"
                    SELECT 1 FROM app_flows WHERE flow_id = $1 AND start_time = $2
                    "#,
                )
                .bind(flow_id_slice)
                .bind(start_time)
                .fetch_optional(db_pool)
                .await
                {
                    Ok(Some(_)) => {
                        // if the record already exists, skips insertion
                        info!(
                            "Duplicate AppFlowStart ignored (flow_id + start_time already exists)."
                        );
                        continue;
                    }
                    Ok(None) => {
                        // if the record doesn't exist, proceeds with insertion
                    }
                    Err(e) => {
                        error!("Failed to check app flow existence: {}.", e);
                        continue;
                    }
                }

                // inserts the new record
                match sqlx::query(
                    r#"
                    INSERT INTO app_flows (flow_id, start_time, src_node_id, dst_node_id, is_finished)
                    VALUES ($1, $2, $3, $4, FALSE)
                    "#,
                )
                .bind(flow_id_slice)
                .bind(start_time)
                .bind(appflow.src_node_id as i32)
                .bind(appflow.dst_node_id as i32)
                .execute(db_pool)
                .await
                {
                    Ok(_) => {
                        info!(
                            "Registered new app flow from node {} to {} at start_time {}.",
                            appflow.src_node_id, appflow.dst_node_id, start_time
                        );
                    }
                    Err(e) => error!("Failed to insert app flow: {}.", e),
                }
            }
        }
        DataplaneToController::RouteAssigned { assignments } => {
            for assignment in assignments {
                let flow_id = assignment.flow_id;
                let route_id = assignment.route_id;
                let start_time = assignment.time;
                let flow_id_slice = flow_id.as_ref();

                // updates route_id in app_flows table (only if flow already exists)
                match sqlx::query(
                    r#"
                    UPDATE app_flows
                    SET route_id = $1
                    WHERE flow_id = $2 AND start_time = $3
                    "#,
                )
                .bind(route_id as i32)
                .bind(flow_id_slice)
                .bind(start_time)
                .execute(db_pool)
                .await
                {
                    Ok(result) => {
                        if result.rows_affected() == 0 {
                            error!("RouteAssigned for non-existent flow.");
                        } else {
                            info!(
                                "Updated route_id={} for flow [{}.{}.{}.{}:{} → {}.{}.{}.{}:{}] (start_time: {}).",
                                route_id,
                                flow_id_slice[0],
                                flow_id_slice[1],
                                flow_id_slice[2],
                                flow_id_slice[3],
                                u16::from_be_bytes([flow_id_slice[8], flow_id_slice[9]]),
                                flow_id_slice[4],
                                flow_id_slice[5],
                                flow_id_slice[6],
                                flow_id_slice[7],
                                u16::from_be_bytes([flow_id_slice[10], flow_id_slice[11]]),
                                start_time
                            );
                        }
                    }
                    Err(e) => {
                        error!("Failed to update app_flows.route_id: {}.", e);
                    }
                }
            }
        }
        DataplaneToController::CreateGroup { label } => {
            match create_group(
                db_pool,
                &label,
                node_id,
                config.multicast_pool_base,
                config.multicast_pool_mask,
            )
            .await
            {
                Ok(group) => match group.group_ip.parse::<Ipv4Addr>() {
                    Ok(group_ip) => {
                        let response = ControllerToDataplane::GroupCreated {
                            group_id: group.id as usize,
                            group_ip,
                            src_node_id: group.src_node_id as usize,
                        };

                        let sent = socket.send(encode(&response)?).await;
                        broadcast_group_directory(db_pool, nodes).await?;
                        sent?;
                    }
                    Err(e) => error!(
                        "Invalid group IP {} stored for group {}: {}",
                        group.group_ip, group.id, e
                    ),
                },
                Err(e) => error!(
                    "Failed to create multicast group \"{}\" for node {}: {}",
                    label, node_id, e
                ),
            }
        }
        DataplaneToController::JoinGroup { group_id } => {
            if let Err(e) = add_group_member(db_pool, group_id as i32, node_id).await {
                error!("Node {} failed to join group {}: {}", node_id, group_id, e);
            } else {
                info!("Node {} joined multicast group {}.", node_id, group_id);
            }
        }
        DataplaneToController::LeaveGroup { group_id } => {
            if let Err(e) = remove_group_member(db_pool, group_id as i32, node_id).await {
                error!("Node {} failed to leave group {}: {}", node_id, group_id, e);
            } else {
                info!("Node {} left multicast group {}.", node_id, group_id);
            }
        }
        DataplaneToController::SetGroupRoutes { group_id, edges } => {
            let trees = vec![GroupRouteTree {
                tree_id: 0,
                weight: None,
                edges,
            }];
            if let Err(e) = handle_set_group_routes_update(
                db_pool,
                nodes,
                node_id,
                group_id,
                trees,
                "SetGroupRoutes",
            )
            .await
            {
                error!(
                    "SetGroupRoutes: failed to update routes for group {}: {}",
                    group_id, e
                );
            }
        }
        DataplaneToController::SetGroupRoutesMulti { group_id, trees } => {
            if let Err(e) = handle_set_group_routes_update(
                db_pool,
                nodes,
                node_id,
                group_id,
                trees,
                "SetGroupRoutesMulti",
            )
            .await
            {
                error!(
                    "SetGroupRoutesMulti: failed to update routes for group {}: {}",
                    group_id, e
                );
            }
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
    Ok(())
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

async fn handle_set_group_routes_update(
    db_pool: &Pool<Postgres>,
    nodes: &Nodes,
    requester_node_id: usize,
    group_id: usize,
    trees: Vec<GroupRouteTree>,
    label: &str,
) -> AnyResult<()> {
    let group = sqlx::query_as::<_, crate::models::Group>(
        "SELECT id, src_node_id, group_ip FROM groups WHERE id = $1",
    )
    .bind(group_id as i32)
    .fetch_optional(db_pool)
    .await?;

    let Some(group) = group else {
        warn!("{}: unknown group id {}; ignoring.", label, group_id);
        return Ok(());
    };

    if group.src_node_id as usize != requester_node_id {
        warn!(
            "{}: node {} attempted to set routes for group {} owned by node {}. Ignoring.",
            label, requester_node_id, group_id, group.src_node_id
        );
        return Ok(());
    }

    let trees = match canonicalize_group_route_trees(group_id, &trees) {
        Ok(trees) => trees,
        Err(e) => {
            warn!(
                "{}: invalid trees payload for group {}: {}",
                label, group_id, e
            );
            return Ok(());
        }
    };

    let previous_trees = load_group_route_trees_for_group(db_pool, group_id as i32).await?;
    let previous_members = load_group_members(db_pool, group_id as i32).await?;
    let previous_member_node_ids: Vec<u32> =
        previous_members.iter().map(|m| m.node_id as u32).collect();
    replace_group_route_trees(db_pool, group_id as i32, group.src_node_id, &trees).await?;

    let members = load_group_members(db_pool, group_id as i32).await?;
    let member_node_ids: Vec<u32> = members.iter().map(|m| m.node_id as u32).collect();
    let member_node_set: HashSet<u32> = member_node_ids.iter().copied().collect();

    // Notify union(previous_nodes, new_nodes, src, members) so stale entries are cleared.
    let mut nodes_to_notify: HashSet<u32> = previous_trees
        .iter()
        .flat_map(|tree| tree.edges.iter().flat_map(|(a, b)| [*a, *b]))
        .collect();
    nodes_to_notify.extend(
        trees
            .iter()
            .flat_map(|tree| tree.edges.iter().flat_map(|(a, b)| [*a, *b])),
    );
    nodes_to_notify.insert(group.src_node_id as u32);
    nodes_to_notify.extend(previous_member_node_ids.iter().copied());
    nodes_to_notify.extend(member_node_ids.iter().copied());

    db_sync::send_group_routes(nodes, &group, &trees, &member_node_set, nodes_to_notify).await?;

    let total_edges = trees.iter().map(|tree| tree.edges.len()).sum::<usize>();
    info!(
        "{}: installed {} tree(s) ({} total edges) for group {} (src {}).",
        label,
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
    use std::collections::HashSet;

    use crate::models::{DbGroupRoute, Group};
    use nextmini_messages::{ControllerToDataplane, GroupRouteTree};
    use serde_json::json;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{MaybeTlsStream, connect_async};

    use super::*;

    fn context(db_pool: Pool<Postgres>) -> ConnectionContext {
        ConnectionContext::new(Arc::new(db_pool), Config::default())
    }

    /// Connects a node and sends its StartUp message.
    async fn join(
        context: &ConnectionContext,
        node_id: usize,
        address: &str,
    ) -> WebSocketStream<MaybeTlsStream<TcpStream>> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (node, stream) = tokio::join!(connect_async(url), async {
            accept_async(listener.accept().await.unwrap().0).await
        });
        let (mut node, _) = node.unwrap();
        tokio::spawn(handle_connection(stream.unwrap(), context.clone()));
        let request = DataplaneToController::StartUp {
            private_network_name: String::new(),
            private_network_addr: address.into(),
            public_network_addr: address.into(),
            node_id: Some(node_id),
        };
        let request = Message::binary(rmp_serde::to_vec(&request).unwrap());
        node.send(request).await.unwrap();
        node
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
    async fn a_second_node_with_the_same_id_is_turned_away_with_the_reason() {
        // Even the address write in flight reserves the ID. Other nodes must
        // not see this connection until that write succeeds.
        let database = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let options = PgConnectOptions::new_without_pgpass()
            .host("127.0.0.1")
            .port(database.local_addr().unwrap().port());
        let context = context(PgPoolOptions::new().connect_lazy_with(options));
        let _first = join(&context, 3, "127.0.0.1:1").await;
        let (_pending, _) = database.accept().await.unwrap();
        let mut second = join(&context, 3, "127.0.0.1:2").await;
        let reply = tokio::time::timeout(Duration::from_secs(5), second.next())
            .await
            .expect("the second node waits forever");
        let Some(Ok(Message::Close(Some(refusal)))) = reply else {
            panic!("{reply:?}");
        };
        assert_eq!(refusal.reason.as_str(), "node ID 3 is already in use");
    }

    #[cfg(feature = "postgres-tests")]
    #[sqlx::test]
    async fn a_refused_duplicate_preserves_the_live_address_and_connection(
        db_pool: Pool<Postgres>,
    ) -> AnyResult<()> {
        crate::db::apply_schema(&mut *db_pool.acquire().await?).await?;
        let context = context(db_pool.clone());
        let mut first = join(&context, 3, "192.0.2.3:1").await;
        let reply = first.next().await.unwrap()?.into_data();
        assert!(matches!(
            rmp_serde::from_slice(&reply)?,
            ControllerToDataplane::StartUp { .. }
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
        let context = ConnectionContext::new(Arc::new(db_pool), config);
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
        let context = ConnectionContext::new(Arc::new(db_pool), config);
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
        let context = ConnectionContext::new(Arc::new(pool.clone()), config);
        let mut one = join(&context, 1, "192.0.2.1:1").await;
        let mut two = join(&context, 2, "192.0.2.2:2").await;
        for (node_id, socket) in [(1, &mut one), (2, &mut two)] {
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
        let (tx, rx) = mpsc::channel(16);
        setup_route_notification(context.db_pool.clone(), tx).await;
        spawn_db_sync(
            context.db_pool.clone(),
            context.nodes.clone(),
            rx,
            context.config.flow_transport,
        );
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
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (node, controller) = tokio::join!(connect_async(url), async {
            accept_async(listener.accept().await.unwrap().0).await
        });
        let (mut node, _) = node.unwrap();
        let mut controller = controller.unwrap();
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
        use tokio_tungstenite::tungstenite::protocol::Role;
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
