/// Defines configuration structs and loading logic.
use std::fs;
use std::net::Ipv4Addr;
use std::path::Path;

use serde::{Deserialize, Serialize};
use tracing::{error, info};

use nextmini_messages::{Flow, FlowTransport, NodeSpec, Protocol, SchedulingDiscipline};

use crate::route_ser::deserialize_route_edges;
use crate::topology::{FatTreeConfig, FullMeshConfig, RingConfig, TorusConfig};

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct DBConfig {
    pub user: String,
    pub password: String,
    pub host: String,
    pub database: String,
    pub port: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(rename_all = "snake_case")]
pub enum PresetTopology {
    FullMesh,
    FatTree,
    Torus,
    Ring,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
#[serde(try_from = "TopologyConfig")]
pub struct Topology {
    pub n_nodes: Option<usize>,
    pub edges: Vec<(u32, u32)>,
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct TopologyConfig {
    #[serde(rename = "type", alias = "topology")]
    pub topology_type: Option<PresetTopology>,

    pub n_nodes: Option<usize>,

    pub full_mesh_config: Option<FullMeshConfig>,

    pub fat_tree_config: Option<FatTreeConfig>,

    pub torus_config: Option<TorusConfig>,

    pub ring_config: Option<RingConfig>,

    pub edges: Vec<(u32, u32)>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RoutingProtocol {
    ShortestPath,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Route {
    #[serde(default, deserialize_with = "deserialize_route_edges")]
    pub route: Vec<(u32, u32)>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Routing {
    #[serde(default)]
    pub protocol: Option<RoutingProtocol>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct LinkRate {
    pub src_node_id: usize,
    pub dst_node_id: usize,
    pub rate: usize,
    pub bucket_size: usize,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Config {
    /// The port for the persistent TCP/QUIC server operating in normal mode to listen on
    #[serde(default = "default_port")]
    pub port: u16,

    /// The base ipv4 address for the network
    #[serde(default = "default_base_addr")]
    pub base_addr: Ipv4Addr,

    /// The net mask for the network.
    /// This is used to calculate the ipv4 address for each node. Change this only if you understand what you are doing.
    #[serde(default = "default_net_mask")]
    pub net_mask: Ipv4Addr,

    /// The base ipv4 address for user-space smoltcp network
    #[serde(default = "default_user_space_base_addr")]
    pub user_space_base_addr: Ipv4Addr,

    /// The base ipv4 address for external network
    #[serde(default = "default_external_base_addr")]
    pub external_base_addr: Ipv4Addr,

    /// Base multicast pool for (S,G) group allocation.
    #[serde(default = "default_multicast_pool_base")]
    pub multicast_pool_base: Ipv4Addr,

    /// Netmask applied to multicast pool.
    #[serde(default = "default_multicast_pool_mask")]
    pub multicast_pool_mask: Ipv4Addr,

    /// The port for the connection-on-demand TCP server operating in both normal and max mode to listen on
    #[serde(default = "default_max_server_port")]
    pub max_server_port: u16,

    /// The transport protocol: TCP or QUIC.
    #[serde(default = "default_protocol")]
    pub protocol: Protocol,

    /// Default transport used for controller-managed flows.
    #[serde(default = "default_flow_transport")]
    pub flow_transport: FlowTransport,

    /// The routes configuration
    #[serde(default)]
    pub routes: Vec<Route>,

    /// Routing protocol configuration for generated routes from topology.
    #[serde(default)]
    pub routing: Routing,

    /// A vector of link rates.
    #[serde(default)]
    pub link_rates: Vec<LinkRate>, // A list of link rates.

    /// Topology configuration for automatic route generation.
    #[serde(default)]
    pub topology: Topology,

    /// The Flows configuration
    #[serde(default)]
    pub flows: Vec<Flow>, // A list of flows.

    /// The scheduler type
    #[serde(default = "default_scheduler_type")]
    pub scheduler_type: SchedulingDiscipline,

    /// The database configuration.
    #[serde(default = "default_db_config")]
    pub db: DBConfig,

    /// The operating mode.
    #[serde(default)]
    pub nodes: Vec<NodeSpec>,
}

// Default values if they are missing from the configuration file

/// The default port for the TCP server operating in max mode to listen on
fn default_max_server_port() -> u16 {
    8081
}

/// The default port number to listen on
fn default_port() -> u16 {
    3000
}

/// The default base ipv4 address for the network
fn default_base_addr() -> Ipv4Addr {
    Ipv4Addr::new(10, 0, 0, 0)
}

/// The default net mask for the network.
fn default_net_mask() -> Ipv4Addr {
    // accommodates up to 255 * 255 nodes in the private network
    Ipv4Addr::new(255, 255, 0, 0)
}

/// The default base ipv4 address for user-space smoltcp network
fn default_user_space_base_addr() -> Ipv4Addr {
    Ipv4Addr::new(192, 168, 0, 0)
}

/// The default base ipv4 address for external network
fn default_external_base_addr() -> Ipv4Addr {
    Ipv4Addr::new(172, 16, 8, 3)
}

fn default_multicast_pool_base() -> Ipv4Addr {
    Ipv4Addr::new(239, 255, 0, 0)
}

fn default_multicast_pool_mask() -> Ipv4Addr {
    Ipv4Addr::new(255, 255, 0, 0)
}

/// The default transport protocol: TCP
fn default_protocol() -> Protocol {
    Protocol::Tcp
}

/// The default scheduler type: FIFO
fn default_scheduler_type() -> SchedulingDiscipline {
    SchedulingDiscipline::Fifo
}

/// The default configuration for the database
fn default_db_config() -> DBConfig {
    DBConfig {
        user: "pgusr".to_string(),
        password: "pgpwrd".to_string(),
        host: "172.16.8.2".to_string(),
        database: "nextmini".to_string(),
        port: "5432".to_string(),
    }
}

fn default_flow_transport() -> FlowTransport {
    FlowTransport::Tcp
}

pub fn get_config(filename: &str) -> Config {
    if Path::new(filename).exists() {
        match fs::read_to_string(filename) {
            Ok(content) => match toml::from_str::<Config>(&content) {
                Ok(config) => {
                    info!("Successfully loaded configuration from: {}", filename);

                    info!(
                        "Loaded {} custom routes from configuration",
                        config.routes.len()
                    );
                    config
                }
                Err(e) => {
                    error!(
                        "Error parsing TOML config file: {}. Using the default configuration.",
                        e
                    );
                    Config::default()
                }
            },
            Err(e) => {
                error!(
                    "Error reading config file: {}. Using the default configuration.",
                    e
                );
                Config::default()
            }
        }
    } else {
        info!("The configuration file cannot be found. Using the default configuration.");
        Config::default()
    }
}

impl Default for Config {
    fn default() -> Self {
        Config {
            port: default_port(),
            base_addr: default_base_addr(),
            net_mask: default_net_mask(),
            user_space_base_addr: default_user_space_base_addr(),
            external_base_addr: default_external_base_addr(),
            multicast_pool_base: default_multicast_pool_base(),
            multicast_pool_mask: default_multicast_pool_mask(),
            max_server_port: default_max_server_port(),
            protocol: default_protocol(),
            flow_transport: default_flow_transport(),
            routes: Vec::new(),
            flows: Vec::new(),
            link_rates: Vec::new(),
            topology: Topology::default(),
            routing: Routing::default(),
            scheduler_type: default_scheduler_type(),
            db: default_db_config(),
            nodes: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fat_tree_waits_only_for_generated_switches() {
        let topology: Topology =
            toml::from_str("type = 'fat_tree'\nfat_tree_config = { k = 4 }").unwrap();
        assert_eq!(topology.n_nodes, Some(20));
    }

    #[test]
    fn custom_edges_count_distinct_nodes_without_a_preset() {
        let topology: Topology = toml::from_str("edges = [[10, 20], [20, 30], [20, 10]]").unwrap();
        assert_eq!(topology.n_nodes, Some(3));
    }

    #[test]
    fn single_node_mesh_still_has_a_start_barrier() {
        let topology: Topology =
            toml::from_str("type = 'full_mesh'\nfull_mesh_config = { n_nodes = 1 }").unwrap();
        assert_eq!(topology.n_nodes, Some(1));
    }

    #[test]
    fn rejects_contradictory_node_counts() {
        let result = toml::from_str::<Topology>("n_nodes = 4\nedges = [[1, 2], [2, 3]]");
        assert!(result.is_err());
    }

    #[test]
    fn rejects_a_fat_tree_that_overflows_the_edge_calculation() {
        assert!(
            toml::from_str::<Topology>("type = 'fat_tree'\nfat_tree_config = { k = 65536 }")
                .is_err()
        );
    }

    #[test]
    fn rejects_a_torus_that_overflows_the_node_calculation() {
        assert!(
            toml::from_str::<Topology>("type = 'torus'\ntorus_config = { dim = 3, n = 65536 }")
                .is_err()
        );
    }

    #[test]
    fn rejects_a_full_mesh_that_truncates_the_node_count() {
        assert!(
            toml::from_str::<Topology>(
                "type = 'full_mesh'\nfull_mesh_config = { n_nodes = 4294967296 }"
            )
            .is_err()
        );
    }

    #[test]
    fn rejects_invalid_preset_parameters_before_startup() {
        let error =
            toml::from_str::<Config>("[topology]\ntype = 'fat_tree'\nfat_tree_config = { k = 3 }")
                .unwrap_err();
        assert!(error.message().contains("k must be even"));
    }

    #[test]
    fn refuses_missing_or_mismatched_topology_settings() {
        for settings in [
            "type = 'ring'",
            "type = 'torus'\ntorus_config = { dim = 4, n = 2 }",
            "type = 'full_mesh'\nfull_mesh_config = { n_nodes = 0 }",
            "type = 'ring'\nring_config = { n_nodes = 0 }",
            "fat_tree_config = { k = 4 }",
            "type = 'ring'\nring_config = { n_nodes = 2 }\nfat_tree_config = { k = 4 }",
        ] {
            let input = format!("[topology]\n{settings}");
            assert!(
                toml::from_str::<Config>(&input).is_err(),
                "accepted {settings}"
            );
        }
    }
}
