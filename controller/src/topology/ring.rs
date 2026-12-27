use serde::{Deserialize, Serialize};
use tracing::info;

use crate::topology::topo::{Result, TopologyBuilder, deserialize_node_count};

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RingConfig {
    #[serde(deserialize_with = "deserialize_node_count")]
    pub n_nodes: u32,
}

impl TopologyBuilder for RingConfig {
    fn build(&self) -> Result<Vec<(u32, u32)>> {
        let mut edges = Vec::new();
        for i in 1..=self.n_nodes {
            let next = if i == self.n_nodes { 1 } else { i + 1 };
            edges.push((i, next));
        }

        info!(
            "Building a Ring topology with {} nodes and {} edges.",
            self.n_nodes,
            edges.len()
        );

        Ok(edges)
    }
}
