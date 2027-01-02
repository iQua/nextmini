#[derive(Debug, Clone)]
pub enum DbEvent {
    RoutesChanged,
    ExitsChanged,
    FlowInserted {
        flow_id: i32,
    },
    GroupRoutesSync {
        group_id: i32,
        /// Nodes that may have left the routes and then need an empty list.
        prior_nodes: Vec<u32>,
    },
    ProbeRequested {
        id: i32,
        from_node_id: i32,
        to_node_id: i32,
        probe_bytes: i32,
    },
}
