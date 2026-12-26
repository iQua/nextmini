use std::collections::HashSet;

use serde::{Deserialize, Deserializer};
use thiserror::Error;
use tracing::info;

use crate::config::{PresetTopology, Topology, TopologyConfig};

#[derive(Error, Debug)]
pub enum TopologyError {
    #[error("Failed to read configuration file: {0}")]
    ConfigReadError(#[from] std::io::Error),

    #[error("Failed to parse TOML: {0}")]
    TomlParseError(#[from] toml::de::Error),

    #[error("Invalid topology configuration: {0}")]
    InvalidConfig(String),

    #[error("Unsupported Torus dimension: {0}")]
    UnsupportedDimension(u32),

    #[error("Numeric overflow in calculation: {0}")]
    NumericOverflow(String),
}

pub type Result<T> = std::result::Result<T, TopologyError>;

pub trait TopologyBuilder {
    fn build(&self) -> Result<Vec<(u32, u32)>>;
}

pub(super) fn deserialize_node_count<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<u32, D::Error> {
    let count = u32::deserialize(deserializer)?;
    if count == 0 {
        return Err(serde::de::Error::custom("n_nodes must be positive"));
    }
    Ok(count)
}

impl TryFrom<TopologyConfig> for Topology {
    type Error = TopologyError;

    fn try_from(mut input: TopologyConfig) -> Result<Self> {
        let missing = |key: &str| TopologyError::InvalidConfig(format!("missing {key}"));
        let mut node_ids = HashSet::new();
        // A one-node mesh has a participant but no edges.
        if input
            .full_mesh_config
            .as_ref()
            .is_some_and(|mesh| mesh.n_nodes == 1)
        {
            node_ids.insert(1);
        }
        let edges = match input.topology_type {
            Some(PresetTopology::FullMesh) => input
                .full_mesh_config
                .take()
                .ok_or_else(|| missing("full_mesh_config"))?
                .build()?,
            Some(PresetTopology::FatTree) => input
                .fat_tree_config
                .take()
                .ok_or_else(|| missing("fat_tree_config"))?
                .build()?,
            Some(PresetTopology::Ring) => input
                .ring_config
                .take()
                .ok_or_else(|| missing("ring_config"))?
                .build()?,
            Some(PresetTopology::Torus) => input
                .torus_config
                .take()
                .ok_or_else(|| missing("torus_config"))?
                .build()?,
            None => Vec::new(),
        };
        for (key, unused) in [
            ("full_mesh_config", input.full_mesh_config.is_some()),
            ("fat_tree_config", input.fat_tree_config.is_some()),
            ("ring_config", input.ring_config.is_some()),
            ("torus_config", input.torus_config.is_some()),
        ] {
            if unused {
                return Err(TopologyError::InvalidConfig(format!(
                    "{key} does not match topology.type"
                )));
            }
        }

        // Count actual endpoints, including custom edges and non-contiguous node IDs.
        let mut links = HashSet::new();
        for (a, b) in edges.into_iter().chain(input.edges) {
            node_ids.extend([a, b]);
            links.insert((a.min(b), a.max(b)));
        }
        let count = (!node_ids.is_empty()).then_some(node_ids.len());
        if let Some(n) = input.n_nodes
            && (n == 0 || count.is_some_and(|actual| n != actual))
        {
            return Err(TopologyError::InvalidConfig(
                "n_nodes must be positive and match the topology".into(),
            ));
        }
        info!("Total number of edges in the topology: {}", links.len());
        Ok(Self {
            n_nodes: count.or(input.n_nodes),
            edges: links.into_iter().collect(),
        })
    }
}
