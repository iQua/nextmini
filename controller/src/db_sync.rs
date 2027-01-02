use std::collections::HashSet;
use std::sync::Arc;

use sqlx::{Pool, Postgres};
use tokio::sync::mpsc;
use tracing::{error, warn};

use nextmini_messages::{ControllerToDataplane, FlowTransport, GroupRouteTree};

use crate::config::Config;
use crate::db::{DbEvent, RecomputedGroupRoutes};
use crate::models::{DbFlow, DbFlowRoute, DbRoute, Group, Route};
use crate::nodes::{ExitTable, Nodes, encode};
use crate::utils::{
    build_flows_for_node, build_group_routes_for_node_multitree, build_routes_for_node,
};

pub fn spawn_db_sync(
    db_pool: Arc<Pool<Postgres>>,
    nodes: Nodes,
    mut receiver: mpsc::Receiver<DbEvent>,
    config: Arc<Config>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let flow_transport = config.flow_transport;
        let mut weights = HashSet::new();
        let mut observe = |weight: i32| {
            if weights.len() < 2 && weights.insert(weight) && weights.len() == 2 {
                warn!("Lossless transfers ignore different flow weights");
            }
        };
        if flow_transport == FlowTransport::LosslessUnicast {
            let sql =
                "SELECT DISTINCT COALESCE(flow_weight, 1) FROM flows WHERE NOT is_finished LIMIT 2";
            match sqlx::query_scalar(sql).fetch_all(db_pool.as_ref()).await {
                Ok(initial) => initial.into_iter().for_each(&mut observe),
                Err(e) => warn!(%e, "Could not check lossless flow weights"),
            }
        }
        while let Some(event) = receiver.recv().await {
            match event {
                DbEvent::ExitsChanged => {
                    if let Err(error) = sync_exits(&db_pool, &nodes, &config).await {
                        error!(%error, "Could not refresh exits");
                    }
                }
                DbEvent::RoutesChanged => {
                    if let Err(e) = sync_routes(&db_pool, &nodes).await {
                        error!("Failed to sync routes: {}", e);
                    }
                }
                DbEvent::FlowInserted { flow_id } => {
                    match sync_flow(&db_pool, &nodes, flow_transport, flow_id).await {
                        Ok(weight) if flow_transport == FlowTransport::LosslessUnicast => {
                            observe(weight)
                        }
                        Ok(_) => {}
                        Err(e) => error!("Failed to sync flow {}: {}", flow_id, e),
                    }
                }
                DbEvent::GroupRoutesSync {
                    group_id,
                    prior_nodes,
                } => {
                    if let Err(e) = sync_group_routes(&db_pool, &nodes, group_id, prior_nodes).await
                    {
                        error!("Failed to sync group routes for group {}: {}", group_id, e);
                    }
                }
                DbEvent::ProbeRequested {
                    id,
                    from_node_id,
                    to_node_id,
                    probe_bytes,
                } => {
                    if let Err(e) =
                        send_probe_link(&nodes, id, from_node_id, to_node_id, probe_bytes).await
                    {
                        error!("Failed to send probe request {}: {}", id, e);
                    }
                }
            }
        }
        warn!("DB sync task exiting: event channel closed.");
    })
}

async fn sync_exits(pool: &Pool<Postgres>, nodes: &Nodes, config: &Config) -> anyhow::Result<()> {
    let Some(network) = config.entry() else {
        return Ok(());
    };
    let mut exits = ExitTable::new();
    if let Some(resolver) = network.resolver {
        let rows = sqlx::query_as::<_, (i32, String, i32)>(
            "SELECT node_id, destination, priority FROM exits ORDER BY priority, node_id, destination",
        ).fetch_all(pool).await?;
        for (node_id, destination, priority) in rows {
            let id = node_id as usize;
            match config.exit_destination(&network, id, &destination) {
                Ok(range) => exits.entry(range).or_default().push(id),
                Err(error) => {
                    warn!(node_id, %destination, priority, %error, "Ignored invalid exit")
                }
            }
        }
        if !exits.keys().any(|d| d.contains(resolver)) {
            warn!(%resolver, "No destination in exits covers the resolver");
        }
    }
    nodes.exits(exits).await
}

pub async fn load_routes(db_pool: &Pool<Postgres>) -> anyhow::Result<Vec<Route>> {
    let rows: Vec<DbRoute> = sqlx::query_as(
        "SELECT route_id, src_node_id, dst_node_id, edges FROM routes ORDER BY route_id",
    )
    .fetch_all(db_pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| Route {
            route_id: row.route_id as usize,
            src_node_id: row.src_node_id as u32,
            dst_node_id: row.dst_node_id as u32,
            edges: serde_json::from_value(row.edges).unwrap_or_default(),
        })
        .collect())
}

pub fn routes_for_node(routes: Vec<Route>, id: usize) -> ControllerToDataplane {
    build_routes_for_node(routes, id as u32)
        .unwrap_or(ControllerToDataplane::InstallRoutes { routes: Vec::new() })
}

async fn sync_routes(db_pool: &Pool<Postgres>, nodes: &Nodes) -> anyhow::Result<()> {
    let ids = nodes.ids().await?;
    let routes = load_routes(db_pool).await?;
    for id in ids {
        let msg = routes_for_node(routes.clone(), id);
        nodes.send(id, encode(&msg)?).await?;
    }
    Ok(())
}

async fn sync_flow(
    db_pool: &Pool<Postgres>,
    nodes: &Nodes,
    flow_transport: FlowTransport,
    flow_id: i32,
) -> anyhow::Result<i32> {
    let flow = sqlx::query_as::<_, DbFlow>("SELECT * FROM flows WHERE id = $1")
        .bind(flow_id)
        .fetch_one(db_pool)
        .await?;

    // Query for any route pinning for this flow
    let flow_routes: Vec<DbFlowRoute> = sqlx::query_as::<_, DbFlowRoute>(
        "SELECT * FROM flow_routes WHERE flow_id = $1 ORDER BY route_id",
    )
    .bind(flow_id)
    .fetch_all(db_pool)
    .await?;

    let msg = build_flows_for_node(vec![flow.clone()], &flow_routes, flow_transport);
    let frame = encode(&msg)?;
    nodes.send(flow.src_node_id as usize, frame.clone()).await?;
    nodes.send(flow.dst_node_id as usize, frame).await?;
    Ok(flow.flow_weight.unwrap_or(1))
}

async fn sync_group_routes(
    db_pool: &Pool<Postgres>,
    nodes: &Nodes,
    group_id: i32,
    prior_nodes: Vec<u32>,
) -> anyhow::Result<()> {
    let Some(plan) = crate::db::recompute_group_routes(group_id, db_pool).await? else {
        return Ok(());
    };

    send_group_routes(
        nodes,
        &plan.group,
        &plan.trees,
        &plan.member_node_set,
        multicast_nodes_to_notify(&plan, prior_nodes),
    )
    .await
}

async fn send_group_routes(
    nodes: &Nodes,
    group: &Group,
    trees: &[GroupRouteTree],
    members: &HashSet<u32>,
    targets: HashSet<u32>,
) -> anyhow::Result<()> {
    for node_id in targets {
        let routes = match build_group_routes_for_node_multitree(
            group.id as usize,
            group.src_node_id as u32,
            trees,
            node_id,
            members,
        ) {
            Ok(routes) => routes,
            Err(e) => {
                error!(
                    group_id = group.id,
                    node_id, "Failed to build multicast routes: {e}"
                );
                continue;
            }
        };
        let msg = ControllerToDataplane::InstallGroupRoutes {
            group_id: group.id as usize,
            src_node_id: group.src_node_id as usize,
            routes,
        };
        nodes.send(node_id as usize, encode(&msg)?).await?;
    }
    Ok(())
}

fn multicast_nodes_to_notify(plan: &RecomputedGroupRoutes, prior_nodes: Vec<u32>) -> HashSet<u32> {
    let mut nodes: HashSet<u32> = plan
        .trees
        .iter()
        .flat_map(|tree| tree.edges.iter().flat_map(|(a, b)| [*a, *b]))
        .collect();
    nodes.insert(plan.group.src_node_id as u32);
    nodes.extend(plan.member_node_ids.iter().copied());
    nodes.extend(prior_nodes);
    nodes
}

async fn send_probe_link(
    nodes: &Nodes,
    request_id: i32,
    from_node_id: i32,
    to_node_id: i32,
    probe_bytes: i32,
) -> anyhow::Result<()> {
    let msg = ControllerToDataplane::ProbeLink {
        remote_node_id: to_node_id as usize,
        probe_id: request_id as u64,
        probe_bytes: probe_bytes as usize,
    };
    nodes.send(from_node_id as usize, encode(&msg)?).await
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use nextmini_messages::GroupRouteTree;

    use super::multicast_nodes_to_notify;
    use crate::db::RecomputedGroupRoutes;
    use crate::models::Group;

    #[test]
    fn multicast_nodes_to_notify_includes_prior_member_hint() {
        let plan = RecomputedGroupRoutes {
            group: Group {
                id: 8,
                src_node_id: 1,
                group_ip: "224.0.0.8".to_string(),
            },
            member_node_ids: vec![3],
            member_node_set: HashSet::from([3u32]),
            trees: vec![GroupRouteTree {
                tree_id: 0,
                weight: None,
                edges: vec![(1, 2)],
            }],
        };

        let nodes = multicast_nodes_to_notify(&plan, vec![9]);
        assert!(
            nodes.contains(&9),
            "prior member hint should be included so member-only leaves get cleared"
        );
    }
}
