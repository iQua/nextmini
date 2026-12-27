use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use nextmini_messages::{ControllerToDataplane, TokenBucketSpec};
use sqlx::PgPool;

use crate::config::Config;
use crate::models::{DbFlow, DbFlowRoute};
use crate::nodes::{Nodes, encode};
use crate::utils::build_flows_for_node;

pub async fn dispatch(config: Arc<Config>, pool: Arc<PgPool>, nodes: Nodes) -> Result<()> {
    tokio::time::sleep(Duration::from_millis(1100)).await;
    for link in &config.link_rates {
        nodes
            .send(
                link.src_node_id,
                encode(&ControllerToDataplane::SetLinkRate {
                    node_id: link.dst_node_id,
                    spec: TokenBucketSpec {
                        rate: link.rate,
                        bucket_size: link.bucket_size,
                    },
                })?,
            )
            .await?;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let flows: Vec<DbFlow> = sqlx::query_as("SELECT * FROM flows WHERE is_finished = false")
        .fetch_all(&*pool)
        .await?;
    let routes: Vec<DbFlowRoute> = sqlx::query_as("SELECT * FROM flow_routes")
        .fetch_all(&*pool)
        .await?;
    for id in nodes.ids().await? {
        let local: Vec<_> = flows
            .iter()
            .filter(|flow| flow.src_node_id == id as i32 || flow.dst_node_id == id as i32)
            .cloned()
            .collect();
        if !local.is_empty() {
            let msg = build_flows_for_node(local, &routes, config.flow_transport);
            nodes.send(id, encode(&msg)?).await?;
        }
    }
    nodes.configured().await
}
