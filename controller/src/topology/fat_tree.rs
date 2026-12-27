// Initiates and builds the FatTree network topology.
use serde::{Deserialize, Deserializer, Serialize};
use tracing::info;

use crate::topology::topo::Result;
use crate::topology::topo::{TopologyBuilder, TopologyError};

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FatTreeConfig {
    #[serde(deserialize_with = "deserialize_k")]
    pub k: u32,
}

fn deserialize_k<'de, D: Deserializer<'de>>(deserializer: D) -> std::result::Result<u32, D::Error> {
    let k = u32::deserialize(deserializer)?;
    FatTreeConfig::validate_params(k).map_err(serde::de::Error::custom)?;
    Ok(k)
}

impl FatTreeConfig {
    fn validate_params(k: u32) -> Result<()> {
        if !k.is_multiple_of(2) {
            return Err(TopologyError::InvalidConfig("k must be even".into()));
        }

        if k == 0 {
            return Err(TopologyError::InvalidConfig("k must be positive".into()));
        }

        // Both layers together have k³/2 links, indexed using u32.
        k.checked_mul(k)
            .and_then(|square| (square / 2).checked_mul(k))
            .ok_or_else(|| TopologyError::NumericOverflow("fat tree k is too large".into()))?;
        Ok(())
    }

    fn build_edges(
        num_layer_switches: u32,
        layer_switches_per_pod: u32,
        core_switches_per_agg: u32,
    ) -> Vec<(u32, u32)> {
        let mut edges =
            Vec::with_capacity((num_layer_switches * layer_switches_per_pod * 2) as usize);

        // Edge to aggregation layer connections
        Self::build_edge_to_aggregation_connections(
            &mut edges,
            num_layer_switches,
            layer_switches_per_pod,
        );

        // Aggregation to core layer connections
        Self::build_aggregation_to_core_connections(
            &mut edges,
            num_layer_switches,
            layer_switches_per_pod,
            core_switches_per_agg,
        );

        edges
    }

    fn build_edge_to_aggregation_connections(
        edges: &mut Vec<(u32, u32)>,
        num_layer_switches: u32,
        layer_switches_per_pod: u32,
    ) {
        for edge_id in 0..num_layer_switches {
            let pod_id = edge_id / layer_switches_per_pod;
            let agg_start = num_layer_switches + pod_id * layer_switches_per_pod;
            edges.extend(
                (agg_start..agg_start + layer_switches_per_pod)
                    .map(|agg_id| (edge_id + 1, agg_id + 1)),
            );
        }
    }

    fn build_aggregation_to_core_connections(
        edges: &mut Vec<(u32, u32)>,
        num_layer_switches: u32,
        layer_switches_per_pod: u32,
        core_switches_per_agg: u32,
    ) {
        for agg_id in num_layer_switches..2 * num_layer_switches {
            let core_group = agg_id % layer_switches_per_pod;
            let core_start = 2 * num_layer_switches + core_group * core_switches_per_agg;
            edges.extend(
                (core_start..core_start + core_switches_per_agg)
                    .map(|core_id| (agg_id + 1, core_id + 1)),
            );
        }
    }
}

impl TopologyBuilder for FatTreeConfig {
    fn build(&self) -> Result<Vec<(u32, u32)>> {
        let k = self.k;
        Self::validate_params(k)?;
        info!("Building a FatTree topology with k = {}.", k);

        Ok(Self::build_edges(k * k / 2, k / 2, k / 2))
    }
}
