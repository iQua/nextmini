/// Defines database models.
use sqlx::FromRow;

use crate::tailnet::keys::NodeKey;

#[derive(Clone, Debug)]
pub struct Node {
    pub id: i32,
    pub private_network_name: Option<String>,
    pub private_network_addr: String,
    pub public_network_addr: String,
    /// Never saved: a node makes a new key at every start. Older nodes send none.
    pub node_key: Option<NodeKey>,
    pub allow_exit: bool,
}

#[derive(Clone, Debug)]
pub struct Route {
    pub route_id: usize,
    pub src_node_id: u32,
    pub dst_node_id: u32,
    pub edges: Vec<(u32, u32)>,
}

#[derive(Clone, FromRow, Debug)]
pub struct DbRoute {
    pub route_id: i32,
    pub src_node_id: i32,
    pub dst_node_id: i32,
    pub edges: serde_json::Value,
}

#[derive(Clone, FromRow, Debug)]
pub struct DbFlow {
    pub id: i32,
    pub src_node_id: i32,
    pub dst_node_id: i32,
    pub flow_len_type: String,
    pub flow_len_bytes: Option<i64>,
    pub flow_len_duration: Option<f64>,
    pub flow_rate: Option<i64>,
    pub flow_weight: Option<i32>,
}

#[derive(FromRow, Debug)]
pub struct Group {
    pub id: i32,
    pub src_node_id: i32,
    pub group_ip: String,
}

#[derive(FromRow, Debug)]
pub struct GroupMember {
    pub node_id: i32,
}

#[derive(Clone, FromRow, Debug)]
pub struct DbGroupRoute {
    pub group_id: i32,
    pub tree_id: i32,
    pub src_node_id: i32,
    pub weight: Option<f64>,
    pub edges: serde_json::Value,
}

/// Maps a flow to a specific route for route pinning.
#[derive(Clone, FromRow, Debug)]
pub struct DbFlowRoute {
    pub flow_id: i32,
    pub route_id: i32,
}
