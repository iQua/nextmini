use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use tokio::time::Duration;

use futures_util::SinkExt;
use sqlx::{Pool, Postgres};
use tokio::sync::{Mutex, RwLock, broadcast};
use tokio_tungstenite::tungstenite::Message;
use tracing::{error, info, warn};

use nextmini_messages::OperatingMode;
use nextmini_messages::{ControllerToDataplane, FlowTransport, TokenBucketSpec};

use crate::NodeWriterMap;
use crate::WebSocketWriter;
use crate::addr::shares_private_network;
use crate::config::Config;
use crate::models::{DbFlow, DbFlowRoute, Node};
use crate::utils::build_flows_for_node;

// Event to be sent when a new node has connected to the controller.
#[derive(Debug, Clone)]
pub struct NodeConnectedEvent {
    pub node_id: usize,
    pub connected_node_count: usize,
}

#[derive(Debug, Clone)]
pub enum TopologyEvent {
    NodeConnected(NodeConnectedEvent),
    /// A node is (re-)registering: forget its dial assignments and readiness reports. Emitted
    /// before the node becomes discoverable by its neighbors.
    NodeReset {
        node_id: usize,
    },
    /// `dialer_id` has been told (via `AddNode`) to dial `acceptor_id`. Emitted before the
    /// `AddNode` message is sent so that any readiness report covering the dial arrives later.
    DialAssigned {
        dialer_id: usize,
        acceptor_id: usize,
    },
    NodeLocallyReady {
        node_id: usize,
        dialed_neighbors: Vec<usize>,
    },
}

/// Tracks local topology readiness per node. A node is locally ready once it has reported
/// `NodeTopologyReady` and its latest reports list every neighbor it was assigned to dial. This
/// keeps the global gate correct when a lower-ID node is assigned a dial after it already
/// reported readiness (its stale report does not cover the new dial).
#[derive(Debug, Default)]
struct LocalReadiness {
    assigned_dials: HashMap<usize, HashSet<usize>>,
    reported_dials: HashMap<usize, HashSet<usize>>,
}

impl LocalReadiness {
    /// Forgets every assignment and report involving a (re-)registering node.
    fn reset_node(&mut self, node_id: usize) {
        self.assigned_dials.remove(&node_id);
        self.reported_dials.remove(&node_id);
        for dials in self
            .assigned_dials
            .values_mut()
            .chain(self.reported_dials.values_mut())
        {
            dials.remove(&node_id);
        }
    }

    fn assign_dial(&mut self, dialer_id: usize, acceptor_id: usize) {
        self.assigned_dials
            .entry(dialer_id)
            .or_default()
            .insert(acceptor_id);
    }

    fn record_report(&mut self, node_id: usize, dialed_neighbors: Vec<usize>) {
        self.reported_dials
            .entry(node_id)
            .or_default()
            .extend(dialed_neighbors);
    }

    /// Assigned dials not yet confirmed by a readiness report.
    fn missing_dials(&self, node_id: usize) -> Vec<usize> {
        let reported = self.reported_dials.get(&node_id);
        let mut missing: Vec<usize> = self
            .assigned_dials
            .get(&node_id)
            .into_iter()
            .flatten()
            .filter(|acceptor_id| reported.is_none_or(|dialed| !dialed.contains(acceptor_id)))
            .copied()
            .collect();
        missing.sort_unstable();
        missing
    }

    fn is_ready(&self, node_id: usize) -> bool {
        self.reported_dials.contains_key(&node_id) && self.missing_dials(node_id).is_empty()
    }

    fn ready_count(&self) -> usize {
        self.reported_dials
            .keys()
            .filter(|&&node_id| self.is_ready(node_id))
            .count()
    }
}

/// Which nodes received `TopologyReady` since they last (re-)registered. Level-triggered: once
/// every expected node is connected and locally ready, every connected node that has not been
/// told yet is told, so a node that restarts after the first broadcast gets `TopologyReady`
/// again (and the others get no duplicate).
#[derive(Debug, Default)]
struct TopologyReadyNotifier {
    notified: HashSet<usize>,
}

impl TopologyReadyNotifier {
    /// A (re-)registering node must be told again.
    fn reset_node(&mut self, node_id: usize) {
        self.notified.remove(&node_id);
    }

    /// Connected nodes owed `TopologyReady` (sorted); empty until every expected node is
    /// connected and locally ready.
    fn pending(
        &self,
        expected_node_count: usize,
        connected_nodes: &HashSet<usize>,
        local_readiness: &LocalReadiness,
    ) -> Vec<usize> {
        if connected_nodes.len() != expected_node_count
            || local_readiness.ready_count() != expected_node_count
        {
            return Vec::new();
        }
        let mut pending: Vec<usize> = connected_nodes
            .iter()
            .filter(|node_id| !self.notified.contains(node_id))
            .copied()
            .collect();
        pending.sort_unstable();
        pending
    }

    fn mark_notified(&mut self, node_id: usize) {
        self.notified.insert(node_id);
    }
}

/// A background task that checks if all the expected nodes have connected, and performs additional
/// processing when this occurs.
pub async fn new_node_connected(
    mut event_receiver: broadcast::Receiver<TopologyEvent>,
    config: Config,
    node_ws: Arc<RwLock<HashMap<usize, Arc<Mutex<WebSocketWriter>>>>>,
    db_pool: Arc<Pool<Postgres>>,
) {
    let mut config_dispatched = false;
    let mut topology_ready = TopologyReadyNotifier::default();
    let mut start_time = None;
    let expected_node_count = config.topology.compute_node_count();
    let needs_node_addresses = config
        .nodes
        .iter()
        .any(|spec| spec.operating_mode == OperatingMode::Max);
    let mut connected_nodes = HashSet::new();
    let mut local_readiness = LocalReadiness::default();

    loop {
        let event = match event_receiver.recv().await {
            Ok(event) => event,
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                warn!(
                    "New node coordinator lagged; skipped {} events. Continuing.",
                    skipped
                );
                continue;
            }
            Err(broadcast::error::RecvError::Closed) => break,
        };

        match event {
            TopologyEvent::NodeConnected(event) => {
                if !connected_nodes.insert(event.node_id) {
                    continue;
                }

                if start_time.is_none() {
                    start_time = Some(Instant::now());
                    info!("The first node has connected. Starting the timer.");
                }

                if let Some(expected_node_count) = expected_node_count {
                    if connected_nodes.len() == expected_node_count && !config_dispatched {
                        config_dispatched = true;

                        // waits for all links to be established
                        tokio::time::sleep(Duration::from_secs(1)).await;

                        info!(
                            "All {} nodes are now connected. Sending node addresses, link rates and flows to all nodes.",
                            expected_node_count
                        );

                        if needs_node_addresses {
                            // updates remote node addresses for the connector
                            send_node_addresses(config.clone(), node_ws.clone(), db_pool.clone())
                                .await;
                        } else {
                            info!(
                                "Skipping AddNodeAddress broadcast (no Max-mode nodes configured)."
                            );
                        }

                        // waits for all nodes to receive the AddNode messages
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        send_link_rates(config.clone(), node_ws.clone()).await;

                        // waits for all link rates to be set before sending the flows
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        send_flows(node_ws.clone(), db_pool.clone(), config.flow_transport).await;

                        let duration_secs = match start_time {
                            Some(t0) => t0.elapsed().as_secs_f32(),
                            None => 0.0,
                        };
                        info!(
                            "All dataplane nodes have connected. It takes {:.2} seconds since the first node arrived.",
                            duration_secs
                        );
                    } else if !config_dispatched {
                        info!(
                            "Node {} connected. At time of insertion, {} nodes were connected (including this one), out of {} expected.",
                            event.node_id, event.connected_node_count, expected_node_count
                        );
                    }
                }
            }
            TopologyEvent::NodeReset { node_id } => {
                local_readiness.reset_node(node_id);
                topology_ready.reset_node(node_id);
            }
            TopologyEvent::DialAssigned {
                dialer_id,
                acceptor_id,
            } => {
                local_readiness.assign_dial(dialer_id, acceptor_id);
            }
            TopologyEvent::NodeLocallyReady {
                node_id,
                dialed_neighbors,
            } => {
                local_readiness.record_report(node_id, dialed_neighbors);
                let missing = local_readiness.missing_dials(node_id);
                if missing.is_empty() {
                    info!(
                        "Dataplane node {} reports its local topology is ready.",
                        node_id
                    );
                } else {
                    info!(
                        "Dataplane node {} reported local readiness before dialing assigned neighbors {:?}; waiting for a newer report.",
                        node_id, missing
                    );
                }
            }
        }

        maybe_send_topology_ready(
            expected_node_count,
            &connected_nodes,
            &local_readiness,
            &mut topology_ready,
            node_ws.clone(),
        )
        .await;
    }
}

async fn maybe_send_topology_ready(
    expected_node_count: Option<usize>,
    connected_nodes: &HashSet<usize>,
    local_readiness: &LocalReadiness,
    topology_ready: &mut TopologyReadyNotifier,
    node_ws: NodeWriterMap,
) {
    let Some(expected_node_count) = expected_node_count else {
        return;
    };
    let pending = topology_ready.pending(expected_node_count, connected_nodes, local_readiness);
    if pending.is_empty() {
        return;
    }
    info!(
        "All dataplane nodes have finished wiring their topologies. Sending the topology-ready \
         signal to nodes {:?}.",
        pending
    );
    for node_id in send_topology_ready(node_ws, &pending).await {
        topology_ready.mark_notified(node_id);
    }
}

async fn send_flows(
    node_ws: NodeWriterMap,
    db_pool: Arc<Pool<Postgres>>,
    flow_transport: FlowTransport,
) {
    let db_flows: Vec<DbFlow> =
        match sqlx::query_as("SELECT * FROM flows WHERE is_finished = false")
            .fetch_all(&*db_pool)
            .await
        {
            Ok(flows) => flows,
            Err(e) => {
                error!("Failed to fetch flows from database: {}.", e);
                return;
            }
        };

    // Query all flow routes for route pinning
    let flow_routes: Vec<DbFlowRoute> = match sqlx::query_as("SELECT * FROM flow_routes")
        .fetch_all(&*db_pool)
        .await
    {
        Ok(routes) => routes,
        Err(e) => {
            error!("Failed to fetch flow routes from database: {}.", e);
            Vec::new()
        }
    };

    let node_ws_guard = node_ws.read().await;

    for (&node_id, writer) in node_ws_guard.iter() {
        let flows: Vec<DbFlow> = db_flows
            .iter()
            .filter(|flow| flow.src_node_id == node_id as i32 || flow.dst_node_id == node_id as i32)
            .cloned()
            .collect();

        if !flows.is_empty() {
            info!(
                "Adding {} controller flows ({:?}) to node {}.",
                flows.len(),
                flow_transport,
                node_id
            );

            let msg = build_flows_for_node(flows, &flow_routes, flow_transport);

            match writer
                .lock()
                .await
                .send(Message::binary(match rmp_serde::to_vec(&msg) {
                    Ok(b) => b,
                    Err(e) => {
                        error!("Failed to encode controller message: {}", e);
                        continue;
                    }
                }))
                .await
            {
                Ok(_) => {
                    info!("Successfully sent flows to node {}.", node_id);
                }
                Err(e) => {
                    error!("Failed to send flows to node {}: {}.", node_id, e);
                }
            }
        }
    }
}

async fn send_link_rates(config: Config, node_ws: NodeWriterMap) {
    let node_ws_guard = node_ws.read().await;

    for (node_id, writer) in node_ws_guard.iter() {
        let link_rates: Vec<_> = config
            .link_rates
            .iter()
            .filter(|link_rate| link_rate.src_node_id == *node_id)
            .cloned()
            .collect();

        if !link_rates.is_empty() {
            info!("Setting link rates for node {}.", node_id);
        }

        for link_rate in link_rates {
            let msg = ControllerToDataplane::SetLinkRate {
                node_id: link_rate.dst_node_id,
                spec: TokenBucketSpec {
                    rate: link_rate.rate,
                    bucket_size: link_rate.bucket_size,
                },
            };

            match writer
                .lock()
                .await
                .send(Message::binary(match rmp_serde::to_vec(&msg) {
                    Ok(b) => b,
                    Err(e) => {
                        error!("Failed to encode controller message: {}", e);
                        continue;
                    }
                }))
                .await
            {
                Ok(_) => {}
                Err(e) => error!(
                    "Failed to send the SetLinkRate message to node {}: {}.",
                    link_rate.src_node_id, e
                ),
            }
        }
    }
}

async fn send_node_addresses(config: Config, node_ws: NodeWriterMap, db_pool: Arc<Pool<Postgres>>) {
    let nodes: Vec<Node> = match sqlx::query_as("SELECT * FROM nodes")
        .fetch_all(&*db_pool)
        .await
    {
        Ok(nodes) => nodes,
        Err(e) => {
            error!("Failed to fetch nodes from database: {}", e);
            return;
        }
    };

    let node_ws_guard = node_ws.read().await;

    info!(
        "Sending AddNodeAddress messages to {} nodes.",
        node_ws_guard.len()
    );

    for (node_id, writer) in node_ws_guard.iter() {
        let current_node = match nodes.iter().find(|n| n.id == *node_id as i32) {
            Some(node) => node,
            None => {
                warn!(
                    "Node {} is in the writer map but not in the database. Skipping.",
                    node_id
                );
                continue;
            }
        };

        let remote_nodes: Vec<_> = nodes
            .iter()
            .filter(|node| node.id != *node_id as i32)
            .collect();

        for node in remote_nodes {
            let remote_addr = if shares_private_network(
                node.private_network_name.as_deref(),
                current_node.private_network_name.as_deref(),
            ) {
                node.private_network_addr.clone()
            } else {
                node.public_network_addr.clone()
            };

            // replace the port with the Tcp max server port
            let Some(remote_ip) = remote_addr.split(':').next() else {
                warn!("new_node: could not parse remote ip from {}", remote_addr);
                continue;
            };
            let remote_addr = format!("{}:{}", remote_ip, config.max_server_port);

            let msg = ControllerToDataplane::AddNodeAddress {
                remote_node_id: node.id as usize,
                remote_max_server_addr: remote_addr,
            };

            match writer
                .lock()
                .await
                .send(Message::binary(match rmp_serde::to_vec(&msg) {
                    Ok(b) => b,
                    Err(e) => {
                        error!("Failed to encode controller message: {}", e);
                        continue;
                    }
                }))
                .await
            {
                Ok(_) => {}
                Err(e) => error!(
                    "Failed to send an AddNodeAddress message to node {}: {}.",
                    node.id, e
                ),
            }
        }
    }
}

/// Sends `TopologyReady` to `node_ids`; returns the nodes it was delivered to (a node without a
/// writer or with a failed send stays pending).
async fn send_topology_ready(node_ws: NodeWriterMap, node_ids: &[usize]) -> Vec<usize> {
    let node_ws_guard = node_ws.read().await;
    let mut delivered = Vec::with_capacity(node_ids.len());
    for node_id in node_ids {
        let Some(writer) = node_ws_guard.get(node_id) else {
            warn!(
                "No websocket writer for node {} while sending topology-ready.",
                node_id
            );
            continue;
        };
        let msg = ControllerToDataplane::TopologyReady;
        if let Err(err) = writer
            .lock()
            .await
            .send(Message::binary(match rmp_serde::to_vec(&msg) {
                Ok(encoded) => encoded,
                Err(e) => {
                    error!(
                        "Failed to encode topology-ready message for node {}: {}.",
                        node_id, e
                    );
                    continue;
                }
            }))
            .await
        {
            error!(
                "Failed to send the topology-ready message to node {}: {}.",
                node_id, err
            );
            continue;
        }
        delivered.push(*node_id);
    }
    delivered
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::{LocalReadiness, TopologyReadyNotifier};

    /// A node that restarts after the first `TopologyReady` gets it again once the
    /// topology is ready again; nodes already told get no duplicate.
    #[test]
    fn topology_ready_reaches_a_restarted_node_again() {
        let mut readiness = LocalReadiness::default();
        let mut notifier = TopologyReadyNotifier::default();
        let connected: HashSet<usize> = [1, 2, 3].into();
        readiness.assign_dial(1, 2);
        readiness.assign_dial(1, 3);
        readiness.assign_dial(2, 3);
        assert!(notifier.pending(3, &connected, &readiness).is_empty());
        readiness.record_report(3, Vec::new());
        readiness.record_report(2, vec![3]);
        assert!(
            notifier.pending(3, &connected, &readiness).is_empty(),
            "node 1 is not ready yet"
        );
        readiness.record_report(1, vec![2, 3]);
        assert!(notifier.pending(2, &connected, &readiness).is_empty());
        assert_eq!(notifier.pending(3, &connected, &readiness), vec![1, 2, 3]);
        for node_id in [1, 2, 3] {
            notifier.mark_notified(node_id);
        }
        assert!(notifier.pending(3, &connected, &readiness).is_empty());

        // node 3 restarts: nobody is told until its links are reported again, then only node 3
        readiness.reset_node(3);
        notifier.reset_node(3);
        assert!(notifier.pending(3, &connected, &readiness).is_empty());
        readiness.assign_dial(1, 3);
        readiness.assign_dial(2, 3);
        readiness.record_report(3, Vec::new());
        assert!(
            notifier.pending(3, &connected, &readiness).is_empty(),
            "the dialers have not re-confirmed their links to node 3"
        );
        readiness.record_report(1, vec![3]);
        readiness.record_report(2, vec![3]);
        assert_eq!(notifier.pending(3, &connected, &readiness), vec![3]);
        notifier.mark_notified(3);
        assert!(notifier.pending(3, &connected, &readiness).is_empty());
    }

    #[test]
    fn local_readiness_requires_every_assigned_dial() {
        let mut readiness = LocalReadiness::default();
        readiness.assign_dial(1, 2);
        readiness.assign_dial(1, 3);

        // acceptor-only nodes are ready as soon as they report
        readiness.record_report(2, Vec::new());
        assert!(readiness.is_ready(2));

        readiness.record_report(1, vec![2]);
        assert!(!readiness.is_ready(1));
        assert_eq!(readiness.missing_dials(1), vec![3]);
        assert_eq!(readiness.ready_count(), 1);

        readiness.record_report(1, vec![2, 3]);
        assert!(readiness.is_ready(1));
        assert_eq!(readiness.ready_count(), 2);

        // nodes that never reported are not ready
        assert!(!readiness.is_ready(3));
    }

    #[test]
    fn stale_report_does_not_cover_a_dial_assigned_later() {
        let mut readiness = LocalReadiness::default();
        // node 1 registered first and reported ready with no neighbors
        readiness.record_report(1, Vec::new());
        assert!(readiness.is_ready(1));

        // node 4 registers later; node 1 (lower ID) is assigned to dial it
        readiness.assign_dial(1, 4);
        assert!(!readiness.is_ready(1));

        // a duplicate of the earlier report (processed late) must not satisfy the new dial
        readiness.record_report(1, Vec::new());
        assert!(!readiness.is_ready(1));

        readiness.record_report(1, vec![4]);
        assert!(readiness.is_ready(1));

        // duplicate assignments from concurrent registrations are idempotent
        readiness.assign_dial(1, 4);
        assert!(readiness.is_ready(1));
    }

    #[test]
    fn re_registration_requires_fresh_reports_for_the_restarted_link() {
        let mut readiness = LocalReadiness::default();
        readiness.assign_dial(1, 4);
        readiness.record_report(1, vec![4]);
        readiness.record_report(4, Vec::new());
        assert_eq!(readiness.ready_count(), 2);

        // node 4 restarts: its old link no longer counts for node 1
        readiness.reset_node(4);
        assert!(!readiness.is_ready(4));
        readiness.assign_dial(1, 4);
        assert!(!readiness.is_ready(1));

        readiness.record_report(4, Vec::new());
        readiness.record_report(1, vec![4]);
        assert_eq!(readiness.ready_count(), 2);
    }
}
