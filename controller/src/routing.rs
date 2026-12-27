// Determines routes by implementing the routing protocols.
use petgraph::algo::astar;
use petgraph::graph::{DiGraph, NodeIndex};

/// Defines the interface for all routing protocols.
pub trait RoutingProtocol {
    fn compute_route(&self, start: NodeIndex, end: NodeIndex) -> Option<Vec<NodeIndex>>;
}

#[derive(Debug, Clone)]
pub struct ShortestPath {
    graph: DiGraph<u32, ()>,
}

impl ShortestPath {
    pub fn new(graph: DiGraph<u32, ()>) -> ShortestPath {
        ShortestPath { graph }
    }
}

impl RoutingProtocol for ShortestPath {
    /// Returns a shortest path between two nodes in the graph using A*.
    fn compute_route(&self, start: NodeIndex, end: NodeIndex) -> Option<Vec<NodeIndex>> {
        astar(
            &self.graph,
            start,
            |n| n == end,
            |_| 1, // Uniform cost
            |_| 0, // Heuristic ignored for uniform cost
        )
        .map(|(_, path)| path)
    }
}
