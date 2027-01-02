/// Defines configuration structs and loading logic.
use std::collections::{BTreeSet, HashSet};
use std::fs;
use std::net::Ipv4Addr;
use std::num::NonZeroU16;

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::{Deserialize, Deserializer, Serialize};
use tracing::{info, warn};

use nextmini_messages::{
    Destination, FlowLen, FlowSpec, FlowTransport, NodeSpec, OperatingMode, Protocol,
    SchedulingDiscipline, SplitTcp, config_diagnostic, first_client, is_internet,
};

use crate::route_ser::deserialize_route_edges;
use crate::tailnet::entry::Network;
use crate::topology::{FatTreeConfig, FullMeshConfig, RingConfig, TorusConfig};

#[derive(Serialize, Deserialize, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct DBConfig {
    pub user: String,
    pub password: String,
    pub host: String,
    pub database: String,
    #[serde(deserialize_with = "deserialize_db_port")]
    pub port: u16,
}

impl std::fmt::Debug for DBConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DBConfig").finish_non_exhaustive()
    }
}

// Existing configuration files store this port as a quoted decimal.
fn deserialize_db_port<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u16, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Port {
        Number(u16),
        Text(String),
    }
    match Port::deserialize(deserializer)? {
        Port::Number(port) => Ok(port),
        Port::Text(port) => port
            .parse()
            .map_err(|_| serde::de::Error::custom("invalid database port")),
    }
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
#[serde(deny_unknown_fields)]
pub struct Route {
    #[serde(deserialize_with = "deserialize_route_edges")]
    pub route: Vec<(u32, u32)>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
#[serde(deny_unknown_fields)]
pub struct Routing {
    pub protocol: Option<RoutingProtocol>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct LinkRate {
    pub src_node_id: usize,
    pub dst_node_id: usize,
    pub rate: usize,
    pub bucket_size: usize,
}

// IDs, route pins and transport are assigned after the configured flows enter the database.
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct ConfiguredFlow {
    pub src_node_id: usize,
    pub dst_node_id: usize,
    pub flow_spec: toml::Spanned<ConfiguredFlowSpec>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct ConfiguredFlowSpec {
    pub flow_len: FlowLen,
    pub flow_rate: Option<usize>,
    pub flow_weight: Option<usize>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// Port for the controller WebSocket listener.
    pub port: u16,

    pub require_invite: bool,

    pub tailnet: Option<crate::tailnet::TailnetConfig>,

    /// The base ipv4 address for the network
    pub base_addr: Ipv4Addr,

    /// The net mask for the network.
    /// This is used to calculate the ipv4 address for each node. Change this only if you understand what you are doing.
    pub net_mask: Ipv4Addr,

    /// The base IPv4 address for the user-space TCP network.
    pub user_space_base_addr: Ipv4Addr,

    /// The base ipv4 address for external network
    pub external_base_addr: Ipv4Addr,

    /// Base multicast pool for (S,G) group allocation.
    pub multicast_pool_base: Ipv4Addr,

    /// Netmask applied to multicast pool.
    pub multicast_pool_mask: Ipv4Addr,

    /// Port for max mode or QUIC flow streams. SOCKS5 uses the same port number over TCP.
    /// Zero disables the listeners on every node.
    pub max_server_port: u16,

    /// UDP port for lossless transfers beside WireGuard links. Zero, the default, turns them off.
    pub transfer_port: u16,

    /// Only for WireGuard links, which encrypt without a value. `false` is for experiments.
    pub wireguard_encryption: Option<bool>,

    /// Transport used between nodes.
    pub protocol: Protocol,

    /// Default transport used for controller-managed flows.
    pub flow_transport: FlowTransport,

    /// The routes configuration
    pub routes: Vec<Route>,

    /// Routing protocol configuration for generated routes from topology.
    pub routing: Routing,

    pub link_rates: Vec<LinkRate>,

    /// Topology configuration for automatic route generation.
    pub topology: Topology,

    /// Initial flows for a new experiment.
    pub flows: Vec<ConfiguredFlow>,

    /// The scheduler type
    pub scheduler_type: SchedulingDiscipline,

    /// The database configuration.
    pub db: DBConfig,

    /// Per-node operating mode and split TCP settings.
    pub nodes: Vec<NodeSpec>,
}

impl Default for DBConfig {
    fn default() -> Self {
        Self {
            user: "pgusr".to_string(),
            password: "pgpwrd".to_string(),
            host: "172.16.8.2".to_string(),
            database: "nextmini".to_string(),
            port: 5432,
        }
    }
}

/// The notices about the other nodes fill at most half of a node's queue in the registry.
const MAX_WIREGUARD_NODES: usize = 512;

/// What the programs on a node that splits every connection lose without having asked for it.
fn split_warnings(config: &Config) -> Vec<String> {
    let all = |node: &&NodeSpec| node.split_tcp == SplitTcp::All;
    let nodes = config.nodes.iter().filter(all).map(|node| node.node_id);
    let nodes: Vec<_> = nodes.collect();
    if nodes.is_empty() {
        return Vec::new();
    }
    let what = format!("the TCP connections of the nodes {nodes:?} (split_tcp = \"all\")");
    let mut warnings = Vec::new();
    if config.protocol == Protocol::WireGuard {
        warnings.push(format!(
            "Relays can read {what}. WireGuard links hide only the rest."
        ));
    }
    if !config.link_rates.is_empty() || config.scheduler_type == SchedulingDiscipline::Wrr {
        warnings.push(format!("Rates, queues and weights don't apply to {what}."));
    }
    warnings
}

pub fn get_config(filename: &str) -> Result<Config> {
    let content = fs::read_to_string(filename)
        .with_context(|| format!("Cannot read configuration file {filename}"))?;
    // The typed parse below would only list the protocols that exist.
    if toml::from_str::<toml::Table>(&content)
        .is_ok_and(|table| table.get("protocol").and_then(|value| value.as_str()) == Some("udp"))
    {
        bail!(
            "{filename}: protocol = \"udp\" was removed. Use \"wireguard\", with wireguard_encryption = false for packets that are readable on the wire."
        );
    }
    let mut config: Config = toml::from_str(&content).map_err(|error: toml::de::Error| {
        let detail = config_diagnostic(&content, error.span(), error.message());
        anyhow!("{filename}: {detail}")
    })?;
    for (index, flow) in config.flows.iter().enumerate() {
        let input = flow.flow_spec.get_ref();
        let spec = FlowSpec {
            flow_len: input.flow_len,
            flow_rate: input.flow_rate,
            flow_weight: input.flow_weight,
            transport: config.flow_transport,
        };
        spec.validate().map_err(|error| {
            let detail =
                config_diagnostic(&content, Some(flow.flow_spec.span()), &error.to_string());
            anyhow!("{filename}: flows[{index}].flow_spec: {detail}")
        })?;
    }
    // The route table is keyed by one source and one destination. Any other end would be dropped.
    for (index, route) in config.routes.iter().enumerate() {
        let starts: BTreeSet<u32> = route.route.iter().map(|&(from, _)| from).collect();
        let ends: BTreeSet<u32> = route.route.iter().map(|&(_, to)| to).collect();
        let sources: Vec<_> = starts.difference(&ends).collect();
        let destinations: Vec<_> = ends.difference(&starts).collect();
        if sources.len() != 1 || destinations.len() != 1 {
            bail!(
                "{filename}: routes[{index}].route: a route needs exactly one source and one destination, found sources {sources:?} and destinations {destinations:?}"
            );
        }
    }
    let max_node = config
        .nodes
        .iter()
        .find(|node| node.operating_mode == OperatingMode::Max);
    if let Some(node) = max_node
        && config.protocol != Protocol::Tcp
    {
        bail!(
            "{filename}: nodes: node {} has operating_mode = \"max\", which needs protocol = \"tcp\"",
            node.node_id
        );
    }
    let split_node = config
        .nodes
        .iter()
        .find(|node| node.split_tcp != SplitTcp::Off);
    if let Some(node) = split_node
        && !matches!(config.protocol, Protocol::Quic | Protocol::WireGuard)
    {
        bail!(
            "{filename}: nodes: node {} has split_tcp = \"{}\", which needs protocol = \"quic\" or \"wireguard\"",
            node.node_id,
            format!("{:?}", node.split_tcp).to_lowercase()
        );
    }
    let mut all = config.nodes.iter().filter(|n| n.split_tcp == SplitTcp::All);
    if config.max_server_port == 0
        && let Some(node) = all.next()
    {
        bail!(
            "{filename}: nodes: node {} has split_tcp = \"all\", which needs a port. Set max_server_port to another number than 0, or remove the line.",
            node.node_id
        );
    }
    for warning in split_warnings(&config) {
        warn!(filename, "{warning}");
    }
    if config.protocol == Protocol::WireGuard {
        if config.flow_transport == FlowTransport::LosslessUnicast && config.transfer_port == 0 {
            bail!(
                "{filename}: flow_transport = \"lossless_unicast\" needs a UDP port of its own beside WireGuard links. Set `transfer_port`."
            );
        }
        // Every node learns the key of every other node.
        match config.topology.n_nodes {
            None => bail!("{filename}: Set `topology.n_nodes` for WireGuard."),
            Some(count) if count > MAX_WIREGUARD_NODES => bail!(
                "{filename}: WireGuard supports at most {MAX_WIREGUARD_NODES} nodes. Use TCP or QUIC for a larger network."
            ),
            Some(_) => {}
        }
    }
    match config.wireguard_encryption {
        Some(_) if config.protocol != Protocol::WireGuard => bail!(
            "{filename}: wireguard_encryption works only with protocol = \"wireguard\". Remove the line."
        ),
        Some(false) => warn!(
            filename,
            "WireGuard links run without encryption. Anyone on the way can read, change and forge the packets."
        ),
        _ => {}
    }
    let keep_port = match config.protocol {
        Protocol::Quic | Protocol::WireGuard => split_node.is_some(),
        Protocol::Tcp => max_node.is_some() || config.uses_proxy(),
    };
    if !keep_port {
        config.max_server_port = 0;
        info!(filename, "Disabled the unused max_server_port.");
    }
    if config.protocol != Protocol::WireGuard && config.transfer_port != 0 {
        config.transfer_port = 0;
        info!(
            filename,
            "Disabled transfer_port, because transfers use the port of the links."
        );
    }
    if config.transfer_port != 0 && config.transfer_port == config.max_server_port {
        bail!(
            "{filename}: transfer_port and max_server_port are both {}. Use two different ports.",
            config.transfer_port
        );
    }
    check_entry(&config).map_err(|error| anyhow!("{filename}: {error}"))?;
    info!(
        filename,
        routes = config.routes.len(),
        "Loaded controller configuration."
    );
    Ok(config)
}

/// Nodes and Tailscale clients share one subnet, and clients need a UDP port of the entry.
fn check_entry(config: &Config) -> Result<()> {
    let Some(tailnet) = &config.tailnet else {
        return Ok(());
    };
    ensure!(
        tailnet.resolver.is_none() || !tailnet.exits.is_empty(),
        "tailnet.resolver needs tailnet.exits. Add an exit or remove the resolver."
    );
    let Some(network) = config.entry() else {
        ensure!(
            tailnet.exits.is_empty(),
            "tailnet.exits needs tailnet.entry. Set the entry or remove the exits."
        );
        ensure!(
            tailnet.entry_user.is_none(),
            "tailnet.entry_user needs tailnet.entry. Set both or remove the user."
        );
        ensure!(
            tailnet.entry_port.is_none(),
            "tailnet.entry_port needs tailnet.entry. Set both or remove the port."
        );
        return Ok(());
    };
    ensure!(
        network.user.is_some() || tailnet.policy.is_some(),
        "tailnet.entry needs tailnet.entry_user or tailnet.policy, which say who may use it."
    );
    ensure!(
        network.user.is_none() || tailnet.policy.is_none(),
        "tailnet.entry_user does not work with tailnet.policy, because the grants say who may use the entry. Remove one of the two."
    );
    ensure!(
        config
            .nodes
            .iter()
            .all(|n| n.node_id != network.entry || n.operating_mode == OperatingMode::Normal),
        "tailnet.entry does not work with operating_mode = \"max\" on the same node. Change one of the two."
    );
    match (&config.protocol, network.port) {
        (Protocol::Quic, None) => bail!(
            "tailnet.entry needs tailnet.entry_port with protocol = \"quic\", because the links use UDP too."
        ),
        (Protocol::Quic, Some(port)) if port == config.max_server_port => bail!(
            "tailnet.entry_port and max_server_port are both {port}. Use two different ports."
        ),
        (Protocol::WireGuard, Some(_)) => bail!(
            "tailnet.entry_port does not work with protocol = \"wireguard\", because clients use the port of the links. Remove the line."
        ),
        _ => {}
    }
    let first = first_client(config.net_mask);
    ensure!(
        config.base_addr & !config.net_mask == Ipv4Addr::UNSPECIFIED,
        "tailnet.entry needs the first address of the subnet as base_addr."
    );
    ensure!(
        first >= 4,
        "tailnet.entry needs a net_mask of at most 255.255.255.248, for nodes and clients."
    );
    // Tailscale's own addresses for the machines start here.
    ensure!(
        !(Ipv4Addr::new(100, 64, 0, 0)..Ipv4Addr::new(100, 96, 0, 0)).contains(&config.base_addr),
        "tailnet.entry needs a base_addr that is not an address of a machine, such as 100.96.0.0."
    );
    let edges = &config.topology.edges;
    let entry = network.entry as u32;
    ensure!(
        edges.is_empty() || edges.iter().any(|&(a, b)| a == entry || b == entry),
        "tailnet.entry: node {entry} is not in the topology."
    );
    if !tailnet.exits.is_empty() {
        let resolver = tailnet
            .resolver
            .context("tailnet.exits needs tailnet.resolver.")?;
        let mut covered = false;
        for exit in &tailnet.exits {
            ensure!(
                !exit.to.is_empty(),
                "tailnet.exits: give node {} at least one destination in to.",
                exit.node
            );
            for text in &exit.to {
                let dest = config.exit_destination(&network, exit.node, text)?;
                covered |= dest.contains(resolver);
            }
        }
        ensure!(
            covered
                && (resolver.is_private()
                    || is_internet(resolver, config.net_mask, config.bases())),
            "Set tailnet.resolver to an IPv4 address covered by tailnet.exits and outside Nextmini's networks."
        );
    }
    let edges = edges
        .iter()
        .chain(config.routes.iter().flat_map(|r| &r.route));
    let numbers = edges.flat_map(|&(a, b)| [a as usize, b as usize]);
    let nodes = config.nodes.iter().map(|node| node.node_id);
    let mut numbers = numbers.chain(nodes).chain([network.entry]);
    if let Some(node) = numbers.find(|node| !(1..first).contains(node)) {
        bail!(
            "tailnet.entry gives the numbers from {first} on to clients. Change node {node} to a number from 1 to {}.",
            first - 1
        );
    }
    Ok(())
}

#[derive(Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ExitDestination {
    Range(Destination),
    Name(String),
}

impl ExitDestination {
    pub fn contains(&self, ip: Ipv4Addr) -> bool {
        matches!(self, Self::Range(range) if range.contains(ip))
    }
}

impl std::str::FromStr for ExitDestination {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        if text == "internet" || text.contains('/') || text.parse::<Ipv4Addr>().is_ok() {
            return text.parse().map(Self::Range);
        }
        if !text.is_ascii() {
            return Err(format!("Write {text:?} in its xn-- form."));
        }
        let name = text.strip_suffix('.').unwrap_or(text);
        if name.len() > 253
            || !name.contains('.')
            || name.split('.').any(|label| {
                !(1..=63).contains(&label.len())
                    || !label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
        {
            return Err(format!(
                "Invalid exit name {text:?}. Use a dotted name such as example.org."
            ));
        }
        if name
            .rsplit('.')
            .next()
            .is_some_and(|last| last.bytes().all(|b| b.is_ascii_digit()))
        {
            return Err(format!(
                "Check the IPv4 address {text:?}. A name cannot end in a numeric label."
            ));
        }
        Ok(Self::Name(name.to_ascii_lowercase()))
    }
}

impl Config {
    fn bases(&self) -> [Ipv4Addr; 3] {
        [
            self.base_addr,
            self.user_space_base_addr,
            self.external_base_addr,
        ]
    }

    /// File and table rows must meet the same conditions.
    pub fn exit_destination(
        &self,
        network: &Network,
        node: usize,
        text: &str,
    ) -> Result<ExitDestination> {
        // A single node has no edges. The node count doesn't tell us the IDs of other nodes.
        ensure!(
            self.topology.n_nodes.is_some()
                && (node == network.entry || network.others.contains(&node)),
            "tailnet.exits: node {node} is not in the topology."
        );
        ensure!(
            self.nodes
                .iter()
                .all(|n| n.node_id != node || n.operating_mode == OperatingMode::Normal),
            "Node {node} cannot be an exit with operating_mode = \"max\". Choose another exit or change its mode."
        );
        let dest = text
            .parse::<ExitDestination>()
            .map_err(|e| anyhow!("tailnet.exits: node {node}: {e}"))?;
        if let ExitDestination::Range(range) = dest {
            ensure!(
                range == Destination::INTERNET
                    || !self
                        .bases()
                        .iter()
                        .any(|&base| range.overlaps(base, self.net_mask)),
                "tailnet.exits: {text} overlaps a Nextmini network."
            );
        }
        Ok(dest)
    }

    /// The network that Tailscale clients enter through one node.
    pub fn entry(&self) -> Option<Network> {
        let tailnet = self.tailnet.as_ref()?;
        let entry = tailnet.entry?;
        let ends = self.topology.edges.iter().flat_map(|&(a, b)| [a, b]);
        let mut others: Vec<_> = ends.map(|node| node as usize).collect();
        others.sort_unstable();
        others.dedup();
        others.retain(|node| *node != entry);
        Some(Network {
            entry,
            user: tailnet.entry_user.clone(),
            resolver: tailnet.resolver,
            private: tailnet
                .exits
                .iter()
                .flat_map(|exit| &exit.to)
                .filter_map(|text| text.parse::<Destination>().ok())
                .filter(|range| range.network.is_private())
                .collect(),
            port: tailnet.entry_port.map(NonZeroU16::get),
            base_addr: self.base_addr,
            net_mask: self.net_mask,
            others,
        })
    }

    /// Beside WireGuard links, only transfers and split TCP use QUIC.
    pub fn uses_quic(&self) -> bool {
        match self.protocol {
            Protocol::Quic => true,
            Protocol::WireGuard => self.transfer_port != 0 || self.max_server_port != 0,
            Protocol::Tcp => false,
        }
    }

    /// A route through the SOCKS5 proxy starts and ends outside the topology, at the external
    /// client and server.
    fn uses_proxy(&self) -> bool {
        let nodes: HashSet<u32> = self
            .topology
            .edges
            .iter()
            .flat_map(|&(a, b)| [a, b])
            .collect();
        self.routes
            .iter()
            .flat_map(|route| &route.route)
            .any(|(a, b)| !nodes.contains(a) || !nodes.contains(b))
    }
}

impl Default for Config {
    fn default() -> Self {
        Config {
            port: 3000,
            require_invite: false,
            tailnet: None,
            base_addr: Ipv4Addr::new(10, 0, 0, 0),
            net_mask: Ipv4Addr::new(255, 255, 0, 0),
            user_space_base_addr: Ipv4Addr::new(192, 168, 0, 0),
            external_base_addr: Ipv4Addr::new(172, 16, 8, 3),
            multicast_pool_base: Ipv4Addr::new(239, 255, 0, 0),
            multicast_pool_mask: Ipv4Addr::new(255, 255, 0, 0),
            max_server_port: 8081,
            transfer_port: 0,
            wireguard_encryption: None,
            protocol: Protocol::Tcp,
            flow_transport: FlowTransport::Tcp,
            routes: Vec::new(),
            flows: Vec::new(),
            link_rates: Vec::new(),
            topology: Topology::default(),
            routing: Routing::default(),
            scheduler_type: SchedulingDiscipline::Fifo,
            db: DBConfig::default(),
            nodes: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn database_settings_do_not_expose_credentials_in_debug_output() {
        let mut config = Config::default();
        config.db.password = "private-test-value".into();
        assert!(!format!("{config:?}").contains("private-test-value"));
    }

    #[test]
    fn diagnostic_does_not_echo_a_connection_url_even_in_a_key() {
        let input = "[db]\n'postgres://host/database' = 'private-test-value'";
        let error = toml::from_str::<Config>(input).unwrap_err();
        let detail = config_diagnostic(input, error.span(), error.message());
        assert!(detail.contains("line 2"));
        assert!(!detail.contains("://"));
        assert!(!detail.contains("private-test-value"));
    }

    #[test]
    fn errors_in_a_multiline_list_name_the_setting_and_the_bad_line() {
        let input = "[topology]\nedges = [\n    [1, 2],\n    [2, 'wrong'],\n]";
        let error = toml::from_str::<Config>(input).unwrap_err();
        let detail = config_diagnostic(input, error.span(), error.message());
        assert!(
            detail.contains("line 4") && detail.contains("edges"),
            "{detail}"
        );
    }

    #[test]
    fn missing_file_does_not_start_with_defaults() {
        let path =
            std::env::temp_dir().join(format!("nextmini-absent-{}.toml", std::process::id()));
        let filename = path.to_str().unwrap();
        let error = get_config(filename).unwrap_err().to_string();
        assert!(error.contains(filename), "{error}");
    }

    #[test]
    fn invalid_file_does_not_start_with_defaults() {
        let path =
            std::env::temp_dir().join(format!("nextmini-invalid-{}.toml", std::process::id()));
        fs::write(&path, "port = 0\n[topology]\ntype = 'fullmesh'").unwrap();
        let filename = path.to_str().unwrap();
        let result = get_config(filename);
        fs::remove_file(&path).unwrap();
        let error = result.unwrap_err().to_string();
        assert!(
            error.contains(filename) && error.contains("line 3") && error.contains("type"),
            "{error}"
        );
    }

    fn load(name: &str, content: &str) -> Result<Config> {
        let path = std::env::temp_dir().join(format!("nextmini-{name}-{}", std::process::id()));
        fs::write(&path, content).unwrap();
        let config = get_config(path.to_str().unwrap());
        fs::remove_file(&path).unwrap();
        config
    }

    #[test]
    fn refuses_plain_udp_links_and_says_what_to_use() {
        let error = load("removed", "protocol = 'udp'").unwrap_err().to_string();
        let reason = ": protocol = \"udp\" was removed. Use \"wireguard\", with \
                      wireguard_encryption = false for packets that are readable on the wire.";
        assert!(
            error.contains("nextmini-removed-") && error.ends_with(reason),
            "{error}"
        );
    }

    #[test]
    fn an_entry_needs_a_user_or_a_policy_a_free_port_and_node_numbers_in_the_lower_half() {
        let load = |top: &str, tailnet: &str, rest: &str| {
            let protocol = if top.contains("protocol") {
                ""
            } else {
                "protocol = 'wireguard'"
            };
            let settings = format!(
                "{protocol}\n{top}\n[tailnet]\nlisten = '127.0.0.1:0'\n\
                 server_url = 'http://127.0.0.1'\nkey_file = 'tailnet.key'\n{tailnet}\n{rest}"
            );
            load("entry", &settings).map_err(|e| e.to_string())
        };
        const LINE: &str = "[topology]\nedges = [[1, 2], [2, 3]]";
        const ENTRY: &str = "entry = 2\nentry_user = 'alice'";
        let with_port = &format!("{ENTRY}\nentry_port = 9");
        for (top, tailnet, rest, reason) in [
            (
                "",
                "entry = 2",
                LINE,
                "needs tailnet.entry_user or tailnet.policy",
            ),
            (
                "",
                "entry_user = 'alice'",
                LINE,
                "entry_user needs tailnet.entry",
            ),
            (
                "",
                &format!("{ENTRY}\npolicy = 'x.json'"),
                LINE,
                "entry_user does not work with tailnet.policy",
            ),
            ("", "entry_port = 9", LINE, "entry_port needs tailnet.entry"),
            ("", with_port, LINE, "clients use the port of the links"),
            ("protocol = 'quic'", ENTRY, LINE, "needs tailnet.entry_port"),
            (
                "protocol = 'quic'\nmax_server_port = 9",
                with_port,
                &format!("{LINE}\n[[nodes]]\nnode_id = 3\nsplit_tcp = 'proxy'"),
                "tailnet.entry_port and max_server_port are both 9",
            ),
            (
                "protocol = 'tcp'",
                ENTRY,
                &format!("{LINE}\n[[nodes]]\nnode_id = 2\noperating_mode = 'max'"),
                "operating_mode",
            ),
            (
                "",
                "entry = 4\nentry_user = 'alice'",
                LINE,
                "node 4 is not in the topology",
            ),
            (
                "",
                ENTRY,
                "[topology]\nedges = [[1, 2], [2, 32768]]",
                "node 32768",
            ),
            (
                "",
                ENTRY,
                &format!("{LINE}\n[[nodes]]\nnode_id = 40000"),
                "node 40000",
            ),
            ("base_addr = '10.0.0.1'", ENTRY, LINE, "base_addr"),
            ("base_addr = '100.64.0.0'", ENTRY, LINE, "100.96.0.0"),
            ("net_mask = '255.255.255.252'", ENTRY, LINE, "net_mask"),
        ] {
            let error = load(top, tailnet, rest).unwrap_err();
            assert!(error.contains(reason), "{error}");
        }
        let network = load("base_addr = '100.96.0.0'", ENTRY, LINE)
            .unwrap()
            .entry()
            .unwrap();
        assert_eq!((network.entry, network.user.as_deref()), (2, Some("alice")));
        assert_eq!((network.others, network.port), (vec![1, 3], None));
        // A TCP port of the same number is no clash, and neither is a port that nobody uses.
        for (top, tailnet, port) in [
            ("wireguard_encryption = false", ENTRY, None),
            ("protocol = 'tcp'", ENTRY, None),
            ("protocol = 'tcp'\nmax_server_port = 9", with_port, Some(9)),
            ("protocol = 'quic'\nmax_server_port = 9", with_port, Some(9)),
        ] {
            let config = load(top, tailnet, LINE).unwrap();
            assert_eq!(config.entry().unwrap().port, port);
        }
        assert!(load("", "", LINE).unwrap().entry().is_none());
        let config = load("", "entry = 2\npolicy = 'x.json'", LINE).unwrap();
        assert!(config.entry().unwrap().user.is_none());
    }

    #[test]
    fn names_can_share_an_exit_with_ranges_but_cannot_cover_the_resolver() {
        let read = |to: &str| {
            load(
                "exit-names",
                &format!(
                    r#"
                [topology]
                edges = [[1, 4]]
                [tailnet]
                listen = "127.0.0.1:0"
                server_url = "http://localhost"
                key_file = "tailnet.key"
                entry = 1
                entry_user = "alice"
                resolver = "203.0.113.53"
                [[tailnet.exits]]
                node = 4
                to = [{to}]
            "#
                ),
            )
            .map_err(|e| e.to_string())
        };
        read("'YouTube.COM.', 'a2-b.example.org', 'xn--bcher-kva.de', '203.0.113.0/24'").unwrap();
        assert!(
            read("'youtube.com'")
                .unwrap_err()
                .contains("tailnet.resolver")
        );
        for name in [
            "intrnet",
            "test.",
            "a..com",
            ".example.org",
            "example.org..",
            "abc.123",
            "12.34.56.789.",
            "203.0.113.1.",
            "a*b.com",
            "_srv.test",
            &format!("{}.org", "a".repeat(64)),
            &"a.".repeat(128),
        ] {
            assert!(read(&format!("'internet', '{name}'")).is_err(), "{name}");
        }
        let error = read("'internet', 'bücher.de'").unwrap_err();
        assert!(error.contains("xn--"), "{error}");
    }

    #[test]
    fn every_exit_needs_an_entry_a_covered_resolver_and_a_node_in_the_topology() {
        const ENTRY: &str = "entry = 1\nentry_user = 'alice'";
        const RESOLVER: &str = "resolver = '203.0.113.53'";
        const EXIT: &str = "[[tailnet.exits]]\nnode = 4\nto = ['internet']";
        const LINE: &str = "[topology]\nedges = [[1, 7], [7, 4]]";
        let read = |top: &str, entry: &str, resolver: &str, exits: &str, rest: &str| {
            let settings = format!(
                "{top}\n[tailnet]\nlisten = '127.0.0.1:0'\nserver_url = 'http://127.0.0.1'\n\
                 key_file = 'tailnet.key'\n{entry}\n{resolver}\n{exits}\n{rest}"
            );
            load("exit", &settings).map_err(|e| e.to_string())
        };
        read("", ENTRY, RESOLVER, EXIT, LINE).unwrap();
        let own = EXIT.replace("node = 4", "node = 1");
        for topology in [
            "[topology]\nn_nodes = 1",
            "[topology]\ntype = 'full_mesh'\nfull_mesh_config = { n_nodes = 1 }",
            LINE,
        ] {
            read("", ENTRY, RESOLVER, &own, topology).unwrap();
        }
        read(
            "",
            "entry = 4\nentry_user = 'alice'",
            RESOLVER,
            EXIT,
            "[topology]\nn_nodes = 1",
        )
        .unwrap();
        for (entry, resolver, exits, rest, reason) in [
            ("", RESOLVER, EXIT, LINE, "exits needs tailnet.entry"),
            (ENTRY, "", EXIT, LINE, "exits needs tailnet.resolver"),
            (ENTRY, RESOLVER, "", LINE, "resolver needs tailnet.exits"),
            (
                ENTRY,
                RESOLVER,
                &format!("{EXIT}\n{}", EXIT.replace("node = 4", "node = 9")),
                LINE,
                "node 9 is not in the topology",
            ),
            (ENTRY, RESOLVER, &own, "", "not in the topology"),
            (
                ENTRY,
                RESOLVER,
                EXIT,
                "[topology]\nn_nodes = 1",
                "node 4 is not in the topology",
            ),
            (
                ENTRY,
                RESOLVER,
                &EXIT.replace("node = 4", "node = 2"),
                LINE,
                "node 2 is not in the topology",
            ),
            (
                ENTRY,
                RESOLVER,
                EXIT,
                &format!("{LINE}\n[[nodes]]\nnode_id = 4\noperating_mode = 'max'"),
                "operating_mode",
            ),
        ] {
            let error = read("", entry, resolver, exits, rest).unwrap_err();
            assert!(error.contains(reason), "{error}");
        }
        for to in ["[]", "['*']", "['youtube.com']", "['203.0.112.0/24']"] {
            let exits = EXIT.replace("['internet']", to);
            let error = read("", ENTRY, RESOLVER, &exits, LINE).unwrap_err();
            assert!(error.contains("tailnet."), "{error}");
        }
        for ip in [
            "::1",
            "dns.test",
            "169.254.169.254",
            "10.1.2.3",
            "100.65.1.1",
        ] {
            let resolver = format!("resolver = '{ip}'");
            let error = read("", ENTRY, &resolver, EXIT, LINE).unwrap_err();
            assert!(error.contains("tailnet.resolver"), "{error}");
        }
        for key in ["base_addr", "user_space_base_addr", "external_base_addr"] {
            let top = format!("{key} = '203.0.0.0'");
            let error = read(&top, ENTRY, RESOLVER, EXIT, LINE).unwrap_err();
            assert!(error.contains("tailnet.resolver"), "{error}");
            for range in ["203.0.0.1", "203.0.0.0/15"] {
                let exits = EXIT.replace("['internet']", &format!("['internet', '{range}']"));
                let error = read(&top, ENTRY, "resolver = '9.9.9.9'", &exits, LINE).unwrap_err();
                assert!(error.contains(range), "{error}");
            }
        }
        let second = "[[tailnet.exits]]\nnode = 7\nto = ['203.0.113.0/24','10.20.0.0/16']";
        let list = format!("{EXIT}\n{second}\n{own}");
        for ip in ["203.0.113.53", "10.20.0.1", "9.9.9.9"] {
            read("", ENTRY, &format!("resolver = '{ip}'"), &list, LINE).unwrap();
        }
        read("", ENTRY, RESOLVER, second, LINE).unwrap();
        let one = EXIT.replace("internet", "203.0.113.53");
        read("", ENTRY, RESOLVER, &one, LINE).unwrap();
        let wrong = second.replace("113.0/24", "113.123/24");
        let error = read("", ENTRY, RESOLVER, &wrong, LINE).unwrap_err();
        assert!(error.contains("203.0.113.0/24"), "{error}");
    }

    #[test]
    fn refuses_max_mode_with_links_other_than_tcp() {
        const NODES: &str = "[[nodes]]\nnode_id = 7\noperating_mode = 'max'";
        for protocol in ["wireguard", "quic"] {
            let error = load("protocol", &format!("protocol = '{protocol}'\n{NODES}"))
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("node 7") && error.contains("protocol = \"tcp\""),
                "{error}"
            );
        }
        load("protocol", NODES).unwrap();
    }

    #[test]
    fn wireguard_needs_a_node_count_of_at_most_512_and_a_port_for_transfers() {
        let wireguard = |settings: &str| {
            let settings = format!("protocol = 'wireguard'\n{settings}");
            load("wireguard", &settings).map_err(|e| e.to_string())
        };
        for (settings, reason) in [
            ("", "Set `topology.n_nodes` for WireGuard."),
            (
                "[topology]\nn_nodes = 513",
                "WireGuard supports at most 512 nodes. Use TCP or QUIC for a larger network.",
            ),
            (
                "flow_transport = 'lossless_unicast'\n[topology]\nn_nodes = 2",
                "Set `transfer_port`.",
            ),
            (
                "flow_transport = 'lossless_unicast'\ntransfer_port = 0\n[topology]\nn_nodes = 2",
                "Set `transfer_port`.",
            ),
        ] {
            let error = wireguard(settings).unwrap_err();
            assert!(error.contains(reason), "{error}");
        }
        for count in [511, 512] {
            wireguard(&format!("[topology]\nn_nodes = {count}")).unwrap();
        }
        let ring = "[topology]\ntype = 'ring'\nring_config = { n_nodes = 3 }";
        assert_eq!(wireguard(ring).unwrap().max_server_port, 0);
        load("wireguard", "[topology]\nn_nodes = 513").unwrap();
    }

    #[test]
    fn only_wireguard_links_take_the_encryption_setting() {
        for value in [true, false] {
            let settings = format!("wireguard_encryption = {value}\n[topology]\nn_nodes = 2");
            for protocol in ["tcp", "quic"] {
                let settings = format!("protocol = '{protocol}'\n{settings}");
                let error = load("encryption", &settings).unwrap_err().to_string();
                assert!(error.contains("wireguard_encryption works only"), "{error}");
            }
            let config = load("encryption", &format!("protocol = 'wireguard'\n{settings}"));
            assert_eq!(config.unwrap().wireguard_encryption, Some(value));
        }
    }

    #[test]
    fn beside_wireguard_links_each_port_opens_only_for_what_needs_it() {
        let ports = |protocol: &str, settings: &str| {
            let settings = format!("protocol = '{protocol}'\n{settings}");
            load("side-ports", &settings)
                .map(|c| (c.transfer_port, c.max_server_port, c.uses_quic()))
        };
        const NODES: &str = "[topology]\nn_nodes = 2\n";
        const PROXY: &str = "[[nodes]]\nnode_id = 1\nsplit_tcp = 'proxy'";
        const LOSSLESS: &str = "flow_transport = 'lossless_unicast'\ntransfer_port = 8082\n";
        for (settings, expected) in [
            (NODES.into(), (0, 0, false)),
            (format!("transfer_port = 0\n{NODES}"), (0, 0, false)),
            (format!("{LOSSLESS}{NODES}"), (8082, 0, true)),
            (format!("{NODES}{PROXY}"), (0, 8081, true)),
            (format!("{LOSSLESS}{NODES}{PROXY}"), (8082, 8081, true)),
            // Nothing else uses the default of max_server_port.
            (format!("transfer_port = 8081\n{NODES}"), (8081, 0, true)),
        ] {
            assert_eq!(ports("wireguard", &settings).unwrap(), expected);
        }
        let error = ports(
            "wireguard",
            &format!("transfer_port = 8081\n{NODES}{PROXY}"),
        );
        let error = error.unwrap_err().to_string();
        assert!(error.contains("transfer_port and max_server_port are both 8081"));
        for (protocol, quic) in [("tcp", false), ("quic", true)] {
            assert_eq!(ports(protocol, LOSSLESS).unwrap(), (0, 0, quic));
        }
    }

    #[test]
    fn refuses_a_route_without_exactly_one_source_and_one_destination() {
        for (route, found) in [
            ("[[1, 2], [1, 3]]", "destinations [2, 3]"),
            ("[[1, 3], [2, 3]]", "sources [1, 2]"),
            ("[1, 2, 1]", "sources []"),
        ] {
            let settings = format!("[[routes]]\nroute = [1, 2]\n[[routes]]\nroute = {route}");
            let error = load("route-ends", &settings).unwrap_err().to_string();
            assert!(
                error.contains("routes[1]") && error.contains(found),
                "{error}"
            );
        }
        let diamond = "[[routes]]\nroute = [[1, 2], [2, 4], [1, 3], [3, 4]]";
        load("route-ends", diamond).unwrap();
    }

    #[test]
    fn refuses_split_tcp_on_tcp_links() {
        for value in ["proxy", "all"] {
            let settings =
                format!("protocol = 'tcp'\n[[nodes]]\nnode_id = 7\nsplit_tcp = '{value}'");
            let error = load("split-protocol", &settings).unwrap_err().to_string();
            let said =
                format!("node 7 has split_tcp = \"{value}\", which needs protocol = \"quic\"");
            assert!(error.contains(&said), "{error}");
        }
    }

    #[test]
    fn refuses_to_split_every_connection_without_a_port() {
        for protocol in ["quic", "wireguard"] {
            let settings = |value| {
                format!(
                    "protocol = '{protocol}'\nmax_server_port = 0\n[topology]\nn_nodes = 7\n[[nodes]]\nnode_id = 7\nsplit_tcp = '{value}'"
                )
            };
            let error = load("split-port", &settings("all")).unwrap_err();
            let said = "node 7 has split_tcp = \"all\", which needs a port";
            assert!(error.to_string().contains(said), "{error}");
            load("split-port", &settings("off")).unwrap();
        }
    }

    #[test]
    fn warns_what_splitting_every_connection_switches_off() {
        const NODES: &str = "[topology]\nn_nodes = 3\n[[nodes]]\nnode_id = 3\nsplit_tcp = ";
        const FIRST: &str = "[[nodes]]\nnode_id = 1\nsplit_tcp = 'all'\n";
        const RATE: &str =
            "[[link_rates]]\nsrc_node_id = 1\ndst_node_id = 2\nrate = 1000\nbucket_size = 9000\n";
        let warnings = |protocol, before: &str, split, after: &str| {
            let settings = format!("protocol = '{protocol}'\n{before}{NODES}'{split}'\n{after}");
            split_warnings(&load("split-warnings", &settings).unwrap())
        };
        let (privacy, rates) = ("Relays can read", "Rates, queues and weights");
        const WRR: &str = "scheduler_type = 'wrr'\n";
        for (protocol, before, after, expected) in [
            ("quic", "", "", vec![]),
            ("wireguard", "", "", vec![privacy]),
            ("quic", "", RATE, vec![rates]),
            ("wireguard", WRR, "", vec![privacy, rates]),
        ] {
            let found = warnings(protocol, before, "all", after);
            assert_eq!(found.len(), expected.len(), "{found:?}");
            for (line, start) in found.iter().zip(expected) {
                assert!(line.contains(start) && line.contains("nodes [3]"), "{line}");
            }
            assert!(warnings(protocol, before, "proxy", after).is_empty());
        }
        let both = warnings("wireguard", "", "all", FIRST);
        assert!(both[0].contains("nodes [3, 1]"), "{both:?}");
    }

    #[test]
    fn split_tcp_keeps_the_quic_port_only_if_a_node_requests_it() {
        const QUIC: &str = "protocol = 'quic'\nmax_server_port = 8181\n[[nodes]]\nnode_id = 1\n";
        for (settings, port) in [
            ("", 0),
            ("split_tcp = 'off'", 0),
            ("[[nodes]]\nnode_id = 2\nsplit_tcp = 'proxy'", 8181),
            ("[[nodes]]\nnode_id = 2\nsplit_tcp = 'all'", 8181),
        ] {
            let config = load("split-port", &format!("{QUIC}{settings}")).unwrap();
            assert_eq!(config.nodes[0].split_tcp, SplitTcp::Off);
            assert_eq!(config.max_server_port, port, "{settings}");
        }
        for value in ["All", "Proxy", "unknown"] {
            let settings = format!("{QUIC}split_tcp = '{value}'");
            assert!(load("split-port", &settings).is_err(), "accepted {value}");
        }
    }

    #[test]
    fn split_tcp_does_not_open_the_quic_port_for_outside_routes() {
        let settings =
            "protocol = 'quic'\n[topology]\nedges = [[1, 2]]\n[[routes]]\nroute = [1, 2, 3]";
        assert_eq!(load("split-outside", settings).unwrap().max_server_port, 0);
    }

    #[test]
    fn opens_the_max_port_only_for_max_mode_and_the_proxy() {
        const MESH: &str = "[topology]\ntype = 'full_mesh'\nfull_mesh_config = { n_nodes = 3 }\n";
        for (settings, port) in [
            ("[[routes]]\nroute = [1, 2, 3]", 0),
            ("[[nodes]]\nnode_id = 2\noperating_mode = 'normal'", 0),
            ("[[nodes]]\nnode_id = 2\noperating_mode = 'max'", 8081),
            ("[[routes]]\nroute = [1, 2, 3, 4, 5]", 8081),
        ] {
            let config = load("max-port", &format!("{MESH}{settings}")).unwrap();
            assert_eq!(config.max_server_port, port, "{settings}");
        }
        for (example, port) in [
            ("simple", 0),
            ("simple-max", 8081),
            ("splice-test", 8081),
            ("curl", 8081),
        ] {
            let path = format!(
                "{}/../examples/{example}/controller-config.toml",
                env!("CARGO_MANIFEST_DIR")
            );
            assert_eq!(
                get_config(&path).unwrap().max_server_port,
                port,
                "{example}"
            );
        }
    }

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
    fn custom_topology_keeps_nodes_without_links() {
        for settings in ["n_nodes = 4\nedges = [[1, 2], [2, 3]]", "n_nodes = 4"] {
            let topology: Topology = toml::from_str(settings).unwrap();
            assert_eq!(topology.n_nodes, Some(4));
        }
    }

    #[test]
    fn rejects_invalid_node_counts_with_the_configured_and_actual_sizes() {
        for (settings, configured, actual) in [
            ("n_nodes = 0", 0, 0),
            ("n_nodes = 2\nedges = [[1, 2], [2, 3]]", 2, 3),
            (
                "n_nodes = 5\ntype = 'ring'\nring_config = { n_nodes = 4 }",
                5,
                4,
            ),
            (
                "n_nodes = 3\ntype = 'ring'\nring_config = { n_nodes = 4 }",
                3,
                4,
            ),
        ] {
            let error = toml::from_str::<Topology>(settings).unwrap_err();
            assert!(
                error.message().contains(&format!("n_nodes = {configured}")),
                "{error}"
            );
            assert!(
                error.message().contains(&format!("{actual} nodes")),
                "{error}"
            );
        }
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

    #[test]
    fn partial_database_config_inherits_field_defaults() {
        let config: Config = toml::from_str("[db]\nhost = 'localhost'").unwrap();
        assert_eq!(config.db.host, "localhost");
        assert_eq!(config.db.port, Config::default().db.port);
        assert_eq!(config.db.user, Config::default().db.user);
    }

    #[test]
    fn rejects_flow_fields_overridden_by_the_controller() {
        for fields in [
            "controller_id = 23\nflow_spec = { flow_len = { Bytes = 10 } }",
            "route_id = 42\nflow_spec = { flow_len = { Bytes = 10 } }",
            "flow_spec = { flow_len = { Bytes = 10 }, transport = 'lossless_unicast' }",
        ] {
            let input = format!("[[flows]]\nsrc_node_id = 1\ndst_node_id = 2\n{fields}");
            assert!(
                toml::from_str::<Config>(&input).is_err(),
                "accepted {fields}"
            );
        }
    }

    #[test]
    fn rejects_invalid_database_ports_before_connecting() {
        for port in ["not-a-port", "70000"] {
            assert!(toml::from_str::<Config>(&format!("[db]\nport = '{port}'")).is_err());
        }
    }

    #[test]
    fn rejects_unknown_keys_in_controller_settings() {
        for input in [
            "poort = 80",
            "[topology]\nedgess = []",
            "[topology]\ntype = 'ring'\nring_config = { n_nodes = 2, typo = 1 }",
            "[routing]\nprotcol = 'shortest_path'",
            "[[routes]]\nroute = [1, 2]\nhops = [1, 2]",
            "[[nodes]]\nnode_id = 2\nmode = 'max'",
            "[[link_rates]]\nsrc_node_id=1\ndst_node_id=2\nrate=1\nbucket_size=1\ntypo=1",
            "[[flows]]\nsrc_node_id=1\ndst_node_id=2\nflow_spec={flow_len={Bytes=10},typo=1}",
        ] {
            assert!(toml::from_str::<Config>(input).is_err(), "accepted {input}");
        }
    }
}
