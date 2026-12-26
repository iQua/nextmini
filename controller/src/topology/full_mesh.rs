use serde::{Deserialize, Serialize};
use tracing::info;

use crate::topology::topo::{Result, TopologyBuilder, deserialize_node_count};

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FullMeshConfig {
    #[serde(deserialize_with = "deserialize_node_count")]
    pub n_nodes: u32,
}

impl TopologyBuilder for FullMeshConfig {
    fn build(&self) -> Result<Vec<(u32, u32)>> {
        info!("Building a full mesh topology with {} nodes.", self.n_nodes);
        let n_nodes = self.n_nodes;
        let mut preset_edges = Vec::new();

        for src in 1..n_nodes {
            for dst in (src + 1)..=n_nodes {
                preset_edges.push((src, dst));
            }
        }

        Ok(preset_edges)
    }
}
