// Initiates and builds the network topology.
use petgraph::graph::{NodeIndex, UnGraph};
use serde::{Deserialize, Deserializer, Serialize};
use tracing::info;

use crate::topology::topo::Result;
use crate::topology::topo::{TopologyBuilder, TopologyError};

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TorusConfig {
    #[serde(deserialize_with = "deserialize_dimension")]
    pub dim: u32,
    pub n: u32,
}

fn deserialize_dimension<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<u32, D::Error> {
    let dim = u32::deserialize(deserializer)?;
    if !(1..=3).contains(&dim) {
        return Err(serde::de::Error::custom(
            TopologyError::UnsupportedDimension(dim),
        ));
    }
    Ok(dim)
}

impl TorusConfig {
    fn build_edges(dimension: u32, nodes_per_dim: u32) -> Result<Vec<(u32, u32)>> {
        if nodes_per_dim == 0 {
            return Err(TopologyError::InvalidConfig(
                "torus n must be positive".into(),
            ));
        }
        let total_nodes = nodes_per_dim
            .checked_pow(dimension)
            .ok_or_else(|| TopologyError::NumericOverflow("torus n^dim is too large".into()))?;
        info!("Building {dimension}D Torus topology with {total_nodes} nodes.");

        // Create empty undirected graph
        let mut graph = UnGraph::<(), ()>::default();

        // Add all nodes first
        for _ in 0..total_nodes {
            graph.add_node(());
        }

        // Add edges based on dimension
        match dimension {
            1 => Self::build_1d_torus_edges(&mut graph, nodes_per_dim),
            2 => Self::build_2d_torus_edges(&mut graph, nodes_per_dim),
            3 => Self::build_3d_torus_edges(&mut graph, nodes_per_dim),
            _ => return Err(TopologyError::UnsupportedDimension(dimension)),
        }

        // Extract edges from graph
        let edges: Vec<(u32, u32)> = graph
            .edge_indices()
            .map(|e| {
                let (a, b) = graph.edge_endpoints(e).unwrap();
                (a.index() as u32 + 1, b.index() as u32 + 1)
            })
            .collect();

        Ok(edges)
    }

    fn build_1d_torus_edges(graph: &mut UnGraph<(), ()>, nodes_per_dim: u32) {
        for i in 0..nodes_per_dim {
            let next = (i + 1) % nodes_per_dim;
            let i_idx = NodeIndex::new(i as usize);
            let next_idx = NodeIndex::new(next as usize);

            graph.add_edge(i_idx, next_idx, ());
        }
    }

    fn build_2d_torus_edges(graph: &mut UnGraph<(), ()>, nodes_per_dim: u32) {
        for i in 0..nodes_per_dim {
            for j in 0..nodes_per_dim {
                let current = i + j * nodes_per_dim;
                let current_idx = NodeIndex::new(current as usize);

                // X dimension connection
                let next_i = (i + 1) % nodes_per_dim + j * nodes_per_dim;
                let next_i_idx = NodeIndex::new(next_i as usize);
                graph.add_edge(current_idx, next_i_idx, ());

                // Y dimension connection
                let next_j = i + ((j + 1) % nodes_per_dim) * nodes_per_dim;
                let next_j_idx = NodeIndex::new(next_j as usize);

                graph.add_edge(current_idx, next_j_idx, ());
            }
        }
    }

    fn build_3d_torus_edges(graph: &mut UnGraph<(), ()>, nodes_per_dim: u32) {
        for i in 0..nodes_per_dim {
            for j in 0..nodes_per_dim {
                for k in 0..nodes_per_dim {
                    let current = i + j * nodes_per_dim + k * nodes_per_dim.pow(2);
                    let current_idx = NodeIndex::new(current as usize);

                    // X dimension
                    let next_i =
                        (i + 1) % nodes_per_dim + j * nodes_per_dim + k * nodes_per_dim.pow(2);
                    let next_i_idx = NodeIndex::new(next_i as usize);
                    graph.add_edge(current_idx, next_i_idx, ());

                    // Y dimension
                    let next_j =
                        i + ((j + 1) % nodes_per_dim) * nodes_per_dim + k * nodes_per_dim.pow(2);
                    let next_j_idx = NodeIndex::new(next_j as usize);
                    graph.add_edge(current_idx, next_j_idx, ());

                    // Z dimension
                    let next_k =
                        i + j * nodes_per_dim + ((k + 1) % nodes_per_dim) * nodes_per_dim.pow(2);
                    let next_k_idx = NodeIndex::new(next_k as usize);
                    graph.add_edge(current_idx, next_k_idx, ());
                }
            }
        }
    }
}

impl TopologyBuilder for TorusConfig {
    fn build(&self) -> Result<Vec<(u32, u32)>> {
        Self::build_edges(self.dim, self.n)
    }
}
