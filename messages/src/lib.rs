/// Defines message enums for controller-dataplane communication.
use std::fmt;
use std::hash::{Hash, Hasher};
use std::net::Ipv4Addr;

use clap::ValueEnum;
use serde::de::{self, Deserializer, Visitor};
use serde::{Deserialize, Serialize};

mod destination;
mod ip_ser;

pub use destination::Destination;

/// The first number that belongs to a Tailscale client on a network with an entry node.
/// It lies in the middle of the subnet. The nodes have the numbers below it.
pub fn first_client(net_mask: Ipv4Addr) -> usize {
    (!net_mask.to_bits() >> 1) as usize + 1
}

/// The controller, entry and exit use the same boundary. Documentation addresses
/// are useful for an isolated experiment, so they count as Internet addresses.
pub fn is_internet(ip: Ipv4Addr, mask: Ipv4Addr, bases: [Ipv4Addr; 3]) -> bool {
    !ip.is_private() && is_outside(ip, mask, bases)
}

/// An address eligible for exit traffic. Private addresses still require explicit permission.
pub fn is_outside(ip: Ipv4Addr, mask: Ipv4Addr, bases: [Ipv4Addr; 3]) -> bool {
    (ip.is_private() || Destination::INTERNET.contains(ip))
        && !bases.iter().any(|base| ip & mask == *base & mask)
}

/// Report a TOML error without printing a source line, which can contain credentials.
pub fn config_diagnostic(
    source: &str,
    span: Option<std::ops::Range<usize>>,
    message: &str,
) -> String {
    let offset = span.map_or(0, |span| span.start.min(source.len()));
    let line = 1 + source.as_bytes()[..offset]
        .iter()
        .filter(|&&byte| byte == b'\n')
        .count();
    // A bad array element may be several lines below its assignment.
    let key = source
        .lines()
        .take(line)
        .filter_map(|row| {
            let row = row.trim();
            let name = match row.split_once('=') {
                Some((key, _)) => key.trim(),
                None => row.strip_prefix('[')?.strip_suffix(']')?,
            };
            let name = name.trim_matches(['[', ']', '"', '\'']);
            (!name.is_empty()
                && name
                    .chars()
                    .all(|c| c.is_alphanumeric() || "._-".contains(c)))
            .then_some(name)
        })
        .last()
        .unwrap_or("configuration");
    // A misplaced invite can become the unknown field name in both strings.
    if key.contains("nminvite-") || message.contains("nminvite-") {
        return format!("line {line}, put the quoted invite in the invite setting");
    }
    // Serde can quote a rejected value (including an entire URL) in the reason too.
    let has_url = message.split_whitespace().any(|word| {
        word.split_once("://")
            .is_some_and(|(_, rest)| !rest.is_empty())
    });
    let reason = if has_url {
        "invalid value".to_owned()
    } else if message.starts_with("unknown field") {
        message.split(',').next().unwrap_or(message).to_owned()
    } else if let Some((_, expected)) = message.rsplit_once(", expected ") {
        format!("expected {expected}")
    } else if message.starts_with("invalid type") {
        "invalid value".to_owned()
    } else {
        message.to_owned()
    };
    format!("line {line}, {key}: {reason}")
}

/// Used to indicate that an integer value is invalid.
pub const INVALID: usize = usize::MAX;

/// Identifier for a multicast group allocated by the controller.
pub type GroupId = usize;

/// The upper half of the 24-bit path space is reserved for multicast trees.
pub const FIRST_TREE_PATH: usize = 1 << 23;
/// The path and both endpoints occupy three bytes each on a link.
pub const MAX_WIRE_ID: usize = (1 << 24) - 1;

/// Directory entry mapping a multicast group id to its allocated IP.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct GroupDirectoryEntry {
    pub group_id: GroupId,
    #[serde(with = "ip_ser")]
    pub group_ip: Ipv4Addr,
}

/// Routing table entry describing multicast fan-out from a node.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct GroupRoutingTableEntry {
    pub route_id: usize,
    pub tree_id: u16,
    pub next_hops: Vec<usize>,
    pub src_node_id: usize,
    pub group_id: GroupId,
}

/// One multicast tree definition for a group route update.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct GroupRouteTree {
    pub tree_id: usize,
    #[serde(default)]
    pub weight: Option<f64>,
    /// Directed edges (from_node_id, to_node_id) describing this tree.
    pub edges: Vec<(u32, u32)>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct QuicCertificates {
    pub signer: String,
    pub certificate: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct InviteProof(pub String);

impl fmt::Debug for InviteProof {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[redacted]")
    }
}

/// What a WireGuard link needs to know about the node at its other end. A different key for a
/// known node ID means that the node restarted: it replaces the neighbor, even at the same address.
/// The same key again only refreshes the address.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct TunnelPeer {
    /// `nodekey:` and 64 lowercase hex digits.
    pub node_key: String,
    /// This and `user_space_addr` are the only source addresses to accept from the node.
    #[serde(with = "ip_ser")]
    pub virtual_addr: Ipv4Addr,
    #[serde(with = "ip_ser")]
    pub user_space_addr: Ipv4Addr,
}

/// A call from a node about a group. It shows as the Python call that sent it.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub enum GroupCall {
    Create(String),
    Join(GroupId),
    Leave(GroupId),
    SetRoutes(GroupId),
}

impl fmt::Display for GroupCall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Create(label) => write!(f, "create_group({label:?})"),
            Self::Join(id) => write!(f, "join_group({id})"),
            Self::Leave(id) => write!(f, "leave_group({id})"),
            Self::SetRoutes(id) => write!(f, "set_group_routes({id})"),
        }
    }
}

/// Types of messages used to communicate from the dataplane to the controller.
#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "type")]
pub enum DataplaneToController {
    StartUp {
        private_network_name: String,
        private_network_addr: String,
        public_network_addr: String,
        node_id: Option<usize>,
        tls_key: Vec<u8>,
        invite: Option<InviteProof>,
        /// The public X25519 key of this start of the node. Messages are encoded as arrays, so
        /// an optional field must be the last one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        node_key: Option<String>,
        /// The node knows `GroupRefused`. An older one would drop its connection. Only a node
        /// that also sends its `node_key` may set this, because of the order in the array.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        reads_refusals: bool,
        /// Only after node_key and reads_refusals.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        allow_exit: bool,
    },
    Metrics {
        metrics: Vec<Metric>,
    },
    FlowFinished {
        flows: Vec<FlowFinishedInfo>,
    },
    /// Indicates that a dataplane node has finished wiring its local topology.
    NodeTopologyReady {
        node_id: usize,
    },
    UserFlowStart {
        flows: Vec<UserFlowStart>,
    },
    AppFlowStart {
        appflows: Vec<AppFlow>,
    },
    RouteAssigned {
        assignments: Vec<RouteAssignment>,
    },
    CreateGroup {
        label: String,
    },
    JoinGroup {
        group_id: GroupId,
    },
    LeaveGroup {
        group_id: GroupId,
    },
    /// Sets multicast DAG edges for a group. Intended for external optimizers (e.g. LP) that want
    /// to directly control the multicast tree without rewriting unicast routes.
    ///
    /// The controller is expected to validate that the sender is the group's source node.
    SetGroupRoutes {
        group_id: GroupId,
        /// Directed edges (from_node_id, to_node_id) describing the multicast DAG.
        edges: Vec<(u32, u32)>,
    },
    /// Sets multiple multicast trees for a group.
    SetGroupRoutesMulti {
        group_id: GroupId,
        trees: Vec<GroupRouteTree>,
    },
    /// Reports link probe measurement from the receiving node.
    ProbeLinkResult {
        probe_id: u64,
        from_node_id: usize,
        to_node_id: usize,
        bandwidth_mbps: f64,
    },
}

/// The new app flow message reported to controller from a src node to dest node.
#[derive(Serialize, Deserialize, Debug)]
pub struct AppFlow {
    pub flow_id: [u8; 16],
    pub src_node_id: usize,
    pub dst_node_id: usize,
    pub start_time: i64,
}

/// The information about a finished flow.
#[derive(Serialize, Deserialize, Debug)]
pub struct FlowFinishedInfo {
    pub flow_id: [u8; 16],
    pub controller_id: Option<i32>,
    pub start_time: i64,
    pub finish_time: i64,
}

/// The information about the start of a user-space flow.
#[derive(Serialize, Deserialize, Debug)]
pub struct UserFlowStart {
    pub controller_id: i32,
    pub flow_id: [u8; 16],
    pub start_time: i64,
}

/// The information about a route assignment.
#[derive(Serialize, Deserialize, Debug)]
pub struct RouteAssignment {
    pub flow_id: [u8; 16],
    pub route_id: usize,
    pub time: i64,
}

/// Performance metrics for a particular flow on a link from a local node to remote node.
#[derive(Serialize, Deserialize, Debug)]
pub struct Metric {
    pub flow_id: [u8; 16],
    pub local_node_id: usize,
    pub remote_node_id: usize,
    pub bytes: u64,
    #[serde(with = "time::serde::rfc3339")]
    pub time_read: time::OffsetDateTime,
}

/// The transport protocol used to transfer data between nodes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, ValueEnum, Default)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    #[default]
    Tcp,
    Quic,
    #[value(name = "wireguard")]
    WireGuard,
}

/// The scheduling discipline for all schedulers.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize, ValueEnum, Default)]
#[serde(rename_all = "lowercase")]
pub enum SchedulingDiscipline {
    #[default]
    Fifo,
    Wrr,
}

/// The operating mode of a dataplane node.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize, ValueEnum, Default)]
#[serde(rename_all = "lowercase")]
pub enum OperatingMode {
    #[default]
    Normal,
    Max,
}

/// How a dataplane route forwards traffic.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[derive(Default)]
pub enum RouteForwardingMode {
    #[default]
    Unicast,
    Multicast,
}

impl RouteForwardingMode {
    pub fn is_multicast(self) -> bool {
        matches!(self, RouteForwardingMode::Multicast)
    }
}

fn default_route_forwarding_mode() -> RouteForwardingMode {
    RouteForwardingMode::Unicast
}

fn deserialize_forward_mode<'de, D>(deserializer: D) -> Result<RouteForwardingMode, D::Error>
where
    D: Deserializer<'de>,
{
    struct RouteForwardingModeVisitor;

    impl<'de> Visitor<'de> for RouteForwardingModeVisitor {
        type Value = RouteForwardingMode;

        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter
                .write_str("a route forwarding mode (\"unicast\", \"multicast\", or a boolean)")
        }

        fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            match value.to_ascii_lowercase().as_str() {
                "unicast" => Ok(RouteForwardingMode::Unicast),
                "multicast" => Ok(RouteForwardingMode::Multicast),
                other => Err(E::unknown_variant(other, &["unicast", "multicast"])),
            }
        }

        fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            self.visit_str(&value)
        }

        fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            Ok(if v {
                RouteForwardingMode::Multicast
            } else {
                RouteForwardingMode::Unicast
            })
        }
    }

    deserializer.deserialize_any(RouteForwardingModeVisitor)
}

/// Which TCP connections this node sends over dedicated QUIC streams.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SplitTcp {
    #[default]
    Off,
    /// Those of programs that connect through the SOCKS5 proxy.
    Proxy,
    /// Connections to other nodes and, at the entry, clients' connections through remote exits.
    All,
}

/// The node specification for a dataplane node.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase", deny_unknown_fields)]
pub struct NodeSpec {
    pub node_id: usize,
    #[serde(default)]
    pub operating_mode: OperatingMode,
    #[serde(default)]
    pub split_tcp: SplitTcp,
}

/// Transport selection for controller-managed flows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum, Default)]
#[serde(rename_all = "snake_case")]
pub enum FlowTransport {
    #[default]
    Tcp,
    LosslessUnicast,
}

/// The traffic specification for a user-space TCP flow.
#[derive(Serialize, Deserialize, PartialEq, Debug, Clone)]
pub struct Flow {
    pub controller_id: Option<i32>,
    pub src_node_id: usize,
    pub dst_node_id: usize,
    #[serde(default)]
    pub route_id: Option<usize>,
    pub flow_spec: FlowSpec,
}

/// The specification of a user-space TCP flow.
#[derive(Serialize, PartialEq, Debug, Clone, Copy)]
pub struct FlowSpec {
    pub flow_len: FlowLen,
    #[serde(default)]
    pub flow_rate: Option<usize>, // bytes per second
    #[serde(default)]
    pub flow_weight: Option<usize>,
    #[serde(default)]
    pub transport: FlowTransport,
}

impl<'de> Deserialize<'de> for FlowSpec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct FlowSpecSerde {
            flow_len: FlowLen,
            #[serde(default)]
            flow_rate: Option<usize>,
            #[serde(default)]
            flow_weight: Option<usize>,
            #[serde(default)]
            transport: FlowTransport,
        }

        let helper = FlowSpecSerde::deserialize(deserializer)?;
        let spec = FlowSpec {
            flow_len: helper.flow_len,
            flow_rate: helper.flow_rate,
            flow_weight: helper.flow_weight,
            transport: helper.transport,
        };
        spec.validate().map_err(de::Error::custom)?;
        Ok(spec)
    }
}

#[derive(Debug)]
pub enum FlowSpecValidationError {
    DurationMissingRate,
}

impl fmt::Display for FlowSpecValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FlowSpecValidationError::DurationMissingRate => {
                write!(f, "duration-based flows require flow_rate (bytes/sec)")
            }
        }
    }
}

impl std::error::Error for FlowSpecValidationError {}

impl FlowSpec {
    pub fn validate(&self) -> Result<(), FlowSpecValidationError> {
        match self.flow_len {
            FlowLen::Duration(_)
                if self.flow_rate.is_none()
                    && matches!(self.transport, FlowTransport::LosslessUnicast) =>
            {
                Err(FlowSpecValidationError::DurationMissingRate)
            }
            _ => Ok(()),
        }
    }
}

/// The length of a user-space TCP flow, specified either by the number of bytes or by the duration of the flow.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum FlowLen {
    Bytes(usize),
    Duration(f64),
}

impl FlowLen {
    pub fn exceeded(&self, sent_size: u64, start_time: std::time::Instant) -> bool {
        match *self {
            FlowLen::Bytes(size) => sent_size >= size as u64,
            FlowLen::Duration(duration) => start_time.elapsed().as_secs_f64() >= duration,
        }
    }
}

impl Hash for FlowLen {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            FlowLen::Bytes(size) => {
                0u8.hash(state);
                size.hash(state);
            }
            FlowLen::Duration(duration) => {
                1u8.hash(state);
                duration.to_bits().hash(state);
            }
        }
    }
}

/// The specification of a token bucket traffic shaper.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenBucketSpec {
    pub rate: usize,
    pub bucket_size: usize,
}

/// Types of messages from the controller to the dataplane.
#[derive(Serialize, Deserialize, PartialEq, Debug)]
#[serde(tag = "type")]
pub enum ControllerToDataplane {
    StartUp {
        node_id: usize,
        #[serde(with = "ip_ser")]
        net_mask: Ipv4Addr,
        #[serde(with = "ip_ser")]
        virtual_base_addr: Ipv4Addr,
        #[serde(with = "ip_ser")]
        user_space_base_addr: Ipv4Addr,
        #[serde(with = "ip_ser")]
        external_base_addr: Ipv4Addr,
        /// The port for max mode and the SOCKS5 proxy. With 0, nodes do not listen for them.
        max_server_port: u16,
        protocol: Protocol,
        scheduler_type: SchedulingDiscipline,
        node_spec: NodeSpec,
        quic: Option<QuicCertificates>,
        /// The port for lossless transfers beside WireGuard links. Without one, nodes do not
        /// listen for them. Older nodes refuse the extra field.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        transfer_port: Option<u16>,
        /// Older nodes refuse the extra field, so they can't join with encryption by mistake.
        /// Without a value, links are encrypted. Fields travel by position. Whoever sends one
        /// must send a `transfer_port`, even 0.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wireguard_encryption: Option<bool>,
        /// The node through which Tailscale clients reach the others. Every number from
        /// `first_client` on belongs to a client. Whoever sends one must send both fields above.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entry: Option<usize>,
        /// The UDP port for Tailscale clients. Only the entry gets it. Without one, clients use
        /// the number of the link port. Whoever sends one must send all three fields above.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entry_port: Option<u16>,
    },
    AddNode {
        remote_node_id: usize,
        remote_addr: String,
        /// Only for a receiver that sent its own `node_key`. Older nodes refuse the extra field.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tunnel: Option<TunnelPeer>,
    },
    /// The address that `AddNode` would carry, for a node that this one need not connect to now.
    AddNodeAddress {
        remote_node_id: usize,
        remote_addr: String,
        /// Only for a receiver that sent its own `node_key`. Older nodes refuse the extra field.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tunnel: Option<TunnelPeer>,
    },
    InstallRoutes {
        routes: Vec<RoutingTableEntry>,
    },
    SetLinkRate {
        node_id: usize,
        spec: TokenBucketSpec,
    },
    AddFlows {
        flows: Vec<Flow>,
    },
    /// Signals that the controller has seen every expected dataplane node.
    TopologyReady,
    GroupCreated {
        group_id: GroupId,
        #[serde(with = "ip_ser")]
        group_ip: Ipv4Addr,
        src_node_id: usize,
    },
    /// The controller did not carry out a group call. Only for nodes with `reads_refusals`.
    GroupRefused {
        call: GroupCall,
        reason: String,
    },
    InstallGroupDirectory {
        groups: Vec<GroupDirectoryEntry>,
    },
    InstallGroupRoutes {
        group_id: GroupId,
        src_node_id: usize,
        routes: Vec<GroupRoutingTableEntry>,
    },
    /// All Tailscale clients that may use the entry node. A client that is missing has lost
    /// its access.
    SetClients {
        clients: Vec<TailnetClient>,
        /// What each client may reach. None allows all nodes and ports, and a client that is
        /// missing here gets nothing. Nodes from before this field refuse a message with it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        access: Option<Vec<Access>>,
    },
    /// The current choices for the entry and the private ranges of the receiving exit.
    SetExits {
        exits: ExitRoutes,
    },
    /// The servers of the relay through which Tailscale clients without a direct way reach the
    /// entry node. They are tried in this order.
    SetRelay {
        servers: Vec<RelayServer>,
    },
    /// Instructs a node to send probe traffic to a neighbor and measure bandwidth.
    ProbeLink {
        remote_node_id: usize,
        probe_id: u64,
        /// Total bytes of probe data to push through the link.
        probe_bytes: usize,
    },
}

#[derive(Serialize, Deserialize, PartialEq, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct Exit {
    pub node: usize,
    pub to: Vec<String>,
}

#[derive(Serialize, Deserialize, PartialEq, Debug, Clone)]
pub struct ExitDns {
    #[serde(with = "ip_ser")]
    pub resolver: Ipv4Addr,
    /// Longest suffix first, in lower case without the final dot.
    pub names: Vec<(String, Option<usize>)>,
}

#[derive(Deserialize, PartialEq, Debug, Clone, Default)]
pub struct ExitRoutes {
    /// Most specific first. A missing node blocks fallback to a wider prefix.
    pub choices: Vec<(Destination, Option<usize>)>,
    /// Includes exits still carrying older connections after a table edit.
    pub connected: Vec<usize>,
    #[serde(default)]
    pub private: Vec<Destination>,
    #[serde(default)]
    pub dns: Option<ExitDns>,
    /// A relay can invent a stream. Only an entry configured for splitting needs this at an exit.
    #[serde(default)]
    pub split_tcp: bool,
}

// Compact MessagePack is positional. Omit an empty private list only when
// nothing follows it, so older lists keep their original encoding.
impl Serialize for ExitRoutes {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let fields = if self.split_tcp {
            5
        } else if self.dns.is_some() {
            4
        } else {
            2 + usize::from(!self.private.is_empty())
        };
        let mut s = serializer.serialize_struct("ExitRoutes", fields)?;
        s.serialize_field("choices", &self.choices)?;
        s.serialize_field("connected", &self.connected)?;
        if fields >= 3 {
            s.serialize_field("private", &self.private)?;
        }
        if fields >= 4 {
            s.serialize_field("dns", &self.dns)?;
        }
        if self.split_tcp {
            s.serialize_field("split_tcp", &true)?;
        }
        s.end()
    }
}

impl ExitRoutes {
    pub fn choice(&self, ip: Ipv4Addr) -> Option<usize> {
        self.choices.iter().find(|(range, _)| range.contains(ip))?.1
    }

    pub fn names(&self) -> &[(String, Option<usize>)] {
        self.dns.as_ref().map_or(&[], |dns| &dns.names)
    }

    fn matching_name(&self, name: &str) -> Option<&(String, Option<usize>)> {
        self.names().iter().find(|(suffix, _)| {
            name.strip_suffix(suffix.as_str())
                .is_some_and(|prefix| prefix.is_empty() || prefix.ends_with('.'))
        })
    }

    pub fn named_choice(&self, ip: Ipv4Addr, name: &str) -> Option<usize> {
        if Destination::INTERNET.contains(ip)
            && let Some((_, node)) = self.matching_name(name)
        {
            return *node;
        }
        self.choice(ip)
    }

    pub fn resolver_choice(&self, name: &str) -> Option<usize> {
        let resolver = self.dns.as_ref()?.resolver;
        match self.matching_name(name) {
            Some((_, None)) => None,
            Some((_, node)) if !resolver.is_private() => *node,
            _ => self.choice(resolver),
        }
    }

    pub fn permits(&self, ip: Ipv4Addr) -> bool {
        !ip.is_private() || self.private.iter().any(|d| d.contains(ip))
    }
}

/// A Tailscale client as the entry node sees it.
#[derive(Serialize, Deserialize, PartialEq, Debug, Clone)]
pub struct TailnetClient {
    pub number: usize,
    pub node_key: String,
    /// A new one means that the client has restarted and lost its sessions.
    pub disco_key: Option<String>,
    pub endpoint: Option<String>,
}

#[derive(Serialize, Deserialize, PartialEq, Debug, Clone)]
pub struct RelayServer {
    /// The name in the certificate.
    pub name: String,
    /// The name or the IP address to dial.
    pub address: String,
    pub port: u16,
    /// The SHA-256 hash of the certificate. Without one, a public authority must have signed it.
    pub pin: Option<[u8; 32]>,
}

/// The nodes that clients with the same rules share a grant with.
#[derive(Serialize, Deserialize, PartialEq, Debug, Clone, Default)]
pub struct Access {
    pub clients: Vec<usize>,
    /// Sorted by number, without overlaps.
    pub nodes: Vec<NodeAccess>,
    /// Services these clients may open on the Internet. None grants no access.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub internet: Option<Vec<(u8, u16, u16)>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub private: Vec<PrivateAccess>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Debug, Clone)]
pub struct PrivateAccess {
    pub range: Destination,
    pub services: Vec<(u8, u16, u16)>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Debug, Clone)]
pub struct NodeAccess {
    pub first: usize,
    pub last: usize,
    /// The IP protocol with its first and last port. Without any, only the nodes may open
    /// connections, and the clients answer.
    pub services: Vec<(u8, u16, u16)>,
}

/// Routing table entry: route_id → next_hop, with source and destination node IDs.
#[derive(Serialize, Deserialize, PartialEq, Debug, Clone)]
pub struct RoutingTableEntry {
    pub route_id: usize,
    pub next_hops: Vec<usize>,
    pub src_node_id: usize,
    pub dst_node_id: usize,
    #[serde(
        default = "default_route_forwarding_mode",
        deserialize_with = "deserialize_forward_mode"
    )]
    pub forward_mode: RouteForwardingMode,
}

#[cfg(test)]
mod tests {
    use super::{ControllerToDataplane, DataplaneToController, GroupCall, Metric, TunnelPeer};

    #[test]
    fn the_internet_excludes_private_special_and_all_three_node_networks() {
        let public = |ip: &str| {
            super::is_internet(
                ip.parse().unwrap(),
                [255, 255, 255, 0].into(),
                [
                    [8, 1, 2, 0].into(),
                    [8, 1, 3, 0].into(),
                    [8, 1, 4, 9].into(),
                ],
            )
        };
        for ip in [
            "0.255.255.255",
            "10.1.2.3",
            "100.64.0.0",
            "100.127.255.255",
            "127.0.0.1",
            "168.63.129.16",
            "169.254.169.254",
            "172.16.0.0",
            "172.31.255.255",
            "192.0.0.0",
            "192.0.0.9",
            "192.0.0.255",
            "192.168.5.4",
            "224.0.0.0",
            "239.255.255.255",
            "240.0.0.0",
            "255.255.255.255",
            "8.1.2.20",
            "8.1.3.80",
            "8.1.4.2",
        ] {
            assert!(!public(ip), "{ip}");
        }
        for ip in [
            "9.9.9.9",
            "8.1.5.0",
            "100.63.255.255",
            "100.128.0.0",
            "168.63.129.15",
            "168.63.129.17",
            "172.15.255.255",
            "172.32.0.0",
            "191.255.255.255",
            "192.0.1.0",
            "192.0.2.1",
            "198.51.100.5",
            "203.0.113.9",
            "223.255.255.255",
        ] {
            assert!(public(ip), "{ip}");
        }
    }

    #[test]
    fn the_entry_receives_a_list_of_exits_with_their_destinations() {
        let expected = serde_json::json!({
            "type": "SetExits",
            "exits": {
                "choices": [
                    [{"network":[10,20,0,0], "mask":[255,255,0,0]}, null],
                    [{"network":[0,0,0,0], "mask":[0,0,0,0]}, 4]
                ],
                "connected": [4, 6]
            }
        });
        let message: ControllerToDataplane = serde_json::from_value(expected.clone()).unwrap();
        let bytes = rmp_serde::to_vec(&message).unwrap();
        let decoded: ControllerToDataplane = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), expected);
    }

    #[test]
    fn the_entry_receives_names_even_without_private_routes() {
        let mut expected = serde_json::json!({
            "choices": [], "connected": [4],
            "dns": {
                "resolver": [203, 0, 113, 53],
                "names": [["www.example.org", null], ["example.org", 4]]
            }
        });
        for private in [false, true] {
            if private {
                expected["private"] =
                    serde_json::json!([{"network":[10,20,0,0], "mask":[255,255,0,0]}]);
            }
            let exits: super::ExitRoutes = serde_json::from_value(expected.clone()).unwrap();
            let bytes = rmp_serde::to_vec(&exits).unwrap();
            let decoded: super::ExitRoutes = rmp_serde::from_slice(&bytes).unwrap();
            assert_eq!(
                serde_json::to_value(&decoded).unwrap()["dns"],
                expected["dns"]
            );
            assert_eq!(exits, decoded);
        }
    }

    #[test]
    fn only_an_explicit_split_grant_survives_the_exit_list_round_trip() {
        for split in [false, true] {
            let mut list = serde_json::json!({"choices": [], "connected": []});
            if split {
                list["split_tcp"] = true.into();
            }
            let exits: super::ExitRoutes = serde_json::from_value(list).unwrap();
            let bytes = rmp_serde::to_vec(&exits).unwrap();
            let copy: super::ExitRoutes = rmp_serde::from_slice(&bytes).unwrap();
            assert_eq!(copy, exits);
            assert_eq!(
                serde_json::json!(copy)["split_tcp"].as_bool(),
                split.then_some(true)
            );
            if !split {
                assert_eq!(bytes, [0x92, 0x90, 0x90]);
            }
        }
    }

    #[test]
    fn names_win_on_whole_labels_only_for_public_addresses() {
        let exits: super::ExitRoutes = serde_json::from_value(serde_json::json!({
            "choices": [
                [{"network":[203,0,113,1], "mask":[255,255,255,255]}, 4],
                [{"network":[10,20,0,0], "mask":[255,255,0,0]}, 7],
                [{"network":[0,0,0,0], "mask":[0,0,0,0]}, 3]
            ],
            "connected": [3,4,5,6,7],
            "dns": {"resolver": [203,0,113,53], "names": [
                ["lost.example.org", null], ["img.example.org", 6], ["example.org", 5]
            ]}
        }))
        .unwrap();
        let public = [203, 0, 113, 1].into();
        for (name, node) in [
            ("example.org", Some(5)),
            ("www.example.org", Some(5)),
            ("myexample.org", Some(4)),
            ("example.org.uk", Some(4)),
            ("a.img.example.org", Some(6)),
            ("lost.example.org", None),
            ("a.lost.example.org", None),
        ] {
            assert_eq!(exits.named_choice(public, name), node, "{name}");
            assert_eq!(exits.named_choice([10, 20, 1, 1].into(), name), Some(7));
            assert_eq!(exits.named_choice([10, 21, 1, 1].into(), name), None);
            assert_eq!(exits.named_choice([169, 254, 169, 254].into(), name), None);
        }
    }

    #[test]
    fn internet_services_follow_node_grants_without_changing_old_access_bytes() {
        use super::{Access, NodeAccess};
        let grants = vec![NodeAccess {
            first: 2,
            last: 4,
            services: vec![(17, 53, 53)],
        }];
        let old = rmp_serde::to_vec(&(&[32769], &grants)).unwrap();
        let decoded: Access = rmp_serde::from_slice(&old).unwrap();
        assert_eq!(rmp_serde::to_vec(&decoded).unwrap(), old);
        let services = [(6, 80, 443)];
        let new = rmp_serde::to_vec(&(&[32769], &grants, services)).unwrap();
        let decoded: Access = rmp_serde::from_slice(&new).unwrap();
        assert_eq!(rmp_serde::to_vec(&decoded).unwrap(), new);
    }

    #[test]
    fn a_grant_for_only_a_private_service_retains_its_range_and_ports() {
        let range: super::Destination = "10.20.0.0/16".parse().unwrap();
        let old = rmp_serde::to_vec(&(
            &[32769],
            &[] as &[super::NodeAccess],
            &[] as &[(u8, u16, u16)],
            [(range, [(6, 443, 443)])],
        ))
        .unwrap();
        let decoded: super::Access = rmp_serde::from_slice(&old).unwrap();
        assert_eq!(rmp_serde::to_vec(&decoded).unwrap(), old);
    }

    #[test]
    fn a_node_appends_its_consent_only_when_it_allows_exit_traffic() {
        let old = ("StartUp", "lan", "a", "b", 4, [1], (), "key", true);
        let mut bytes = rmp_serde::to_vec(&old).unwrap();
        for allowed in [false, true] {
            if allowed {
                bytes[0] += 1;
                bytes.push(0xc3); // MessagePack true
            }
            let decoded: DataplaneToController = rmp_serde::from_slice(&bytes).unwrap();
            assert_eq!(rmp_serde::to_vec(&decoded).unwrap(), bytes);
        }
    }

    #[test]
    fn messages_without_keys_keep_their_old_bytes_and_only_new_nodes_accept_a_peer_key() {
        use serde::{Deserialize, Serialize};
        #[derive(Serialize, Deserialize, Debug, PartialEq)]
        #[serde(tag = "type")]
        enum Old {
            AddNode {
                remote_node_id: usize,
                remote_addr: String,
            },
        }
        let add = |tunnel| ControllerToDataplane::AddNode {
            remote_node_id: 2,
            remote_addr: "192.0.2.2:1".into(),
            tunnel,
        };
        let old = rmp_serde::to_vec(&Old::AddNode {
            remote_node_id: 2,
            remote_addr: "192.0.2.2:1".into(),
        })
        .unwrap();
        assert_eq!(rmp_serde::to_vec(&add(None)).unwrap(), old);
        let decode = |bytes: &[u8]| rmp_serde::from_slice::<ControllerToDataplane>(bytes);
        assert_eq!(decode(&old).unwrap(), add(None));

        let keyed = add(Some(TunnelPeer {
            node_key: format!("nodekey:{}", "ab".repeat(32)),
            virtual_addr: [10, 0, 0, 2].into(),
            user_space_addr: [192, 168, 0, 2].into(),
        }));
        let bytes = rmp_serde::to_vec(&keyed).unwrap();
        assert_eq!(decode(&bytes).unwrap(), keyed);
        assert!(rmp_serde::from_slice::<Old>(&bytes).is_err());
    }

    #[test]
    fn a_client_list_without_rules_keeps_its_old_bytes_and_an_older_node_refuses_rules() {
        use super::{Access, NodeAccess, TailnetClient};
        use serde::{Deserialize, Serialize};
        #[derive(Serialize, Deserialize, Debug)]
        #[serde(tag = "type")]
        enum Old {
            SetClients { clients: Vec<TailnetClient> },
        }
        let clients = vec![TailnetClient {
            number: 32_769,
            node_key: "nodekey:ab".into(),
            disco_key: None,
            endpoint: None,
        }];
        let list = |access| ControllerToDataplane::SetClients {
            clients: clients.clone(),
            access,
        };
        let old = rmp_serde::to_vec(&Old::SetClients {
            clients: clients.clone(),
        });
        let old = old.unwrap();
        assert_eq!(rmp_serde::to_vec(&list(None)).unwrap(), old);
        let decode = |bytes: &[u8]| rmp_serde::from_slice::<ControllerToDataplane>(bytes).unwrap();
        assert_eq!(decode(&old), list(None));

        let rules = list(Some(vec![Access {
            private: vec![],
            internet: None,
            clients: vec![32_769],
            nodes: vec![NodeAccess {
                first: 3,
                last: 3,
                services: vec![(6, 443, 443)],
            }],
        }]));
        let bytes = rmp_serde::to_vec(&rules).unwrap();
        assert_eq!(decode(&bytes), rules);
        assert!(rmp_serde::from_slice::<Old>(&bytes).is_err());
    }

    #[test]
    fn refusals_survive_the_wire_and_an_older_startup_does_not_ask_for_them() {
        for call in [GroupCall::Create("a".into()), GroupCall::Join(7)] {
            let reason = "no".into();
            let refused = ControllerToDataplane::GroupRefused { call, reason };
            let bytes = rmp_serde::to_vec(&refused).unwrap();
            let decoded: ControllerToDataplane = rmp_serde::from_slice(&bytes).unwrap();
            assert_eq!(decoded, refused);
        }
        for reads in [false, true] {
            let startup = DataplaneToController::StartUp {
                private_network_name: String::new(),
                private_network_addr: String::new(),
                public_network_addr: String::new(),
                node_id: Some(1),
                tls_key: Vec::new(),
                invite: None,
                node_key: Some("key".into()),
                reads_refusals: reads,
                allow_exit: false,
            };
            let bytes = rmp_serde::to_vec(&startup).unwrap();
            // The type and seven fields, as before the new one.
            assert_eq!(bytes[0], 0x98 + u8::from(reads));
            assert!(matches!(
                rmp_serde::from_slice(&bytes).unwrap(),
                DataplaneToController::StartUp { node_key: Some(_), reads_refusals, .. }
                    if reads_refusals == reads
            ));
        }
    }

    #[test]
    fn a_startup_reply_with_encryption_and_no_transfer_port_looks_as_before() {
        use super::*;
        for (transfer_port, wireguard_encryption, entry, entry_port, extra) in [
            (None, None, None, None, 0),
            (Some(8082), None, None, None, 1),
            (Some(0), Some(false), None, None, 2),
            (Some(8082), Some(false), None, None, 2),
            (Some(0), Some(true), Some(7), None, 3),
            (Some(0), Some(true), Some(7), Some(8083), 4),
        ] {
            let startup = ControllerToDataplane::StartUp {
                node_id: 1,
                net_mask: Ipv4Addr::new(255, 255, 0, 0),
                virtual_base_addr: Ipv4Addr::new(10, 0, 0, 0),
                user_space_base_addr: Ipv4Addr::new(192, 168, 0, 0),
                external_base_addr: Ipv4Addr::new(172, 16, 8, 3),
                max_server_port: 0,
                protocol: Protocol::WireGuard,
                scheduler_type: SchedulingDiscipline::Fifo,
                node_spec: NodeSpec {
                    node_id: 1,
                    operating_mode: OperatingMode::Normal,
                    split_tcp: SplitTcp::Off,
                },
                quic: None,
                transfer_port,
                wireguard_encryption,
                entry,
                entry_port,
            };
            let bytes = rmp_serde::to_vec(&startup).unwrap();
            // The type and ten fields, as before the new ones.
            assert_eq!(bytes[0], 0x9b + extra);
            let decoded: ControllerToDataplane = rmp_serde::from_slice(&bytes).unwrap();
            assert_eq!(decoded, startup);
        }
    }

    #[test]
    fn link_protocols_travel_as_their_names() {
        use super::Protocol::{Quic, Tcp, WireGuard};
        for (protocol, name) in [(Tcp, "tcp"), (Quic, "quic"), (WireGuard, "wireguard")] {
            let bytes = rmp_serde::to_vec(&protocol).unwrap();
            assert_eq!(bytes, rmp_serde::to_vec(name).unwrap());
        }
    }

    #[test]
    fn metric_timestamp_stays_an_rfc3339_string_on_the_wire() {
        let timestamp = "1970-01-01T00:00:01.123456789Z";
        let wire = rmp_serde::to_vec(&([0u8; 16], 1, 2, 64, timestamp)).unwrap();
        let metric: Metric = rmp_serde::from_slice(&wire).unwrap();

        assert_eq!(metric.time_read.unix_timestamp_nanos(), 1_123_456_789);
        assert_eq!(rmp_serde::to_vec(&metric).unwrap(), wire);
        assert_eq!(
            serde_json::to_value(metric).unwrap()["time_read"],
            timestamp
        );
    }

    #[test]
    fn dataplane_to_controller_rejects_removed_lossless_stats_variant() {
        let payload = serde_json::json!({
            "type": "LosslessStats",
            "stats": {
                "session_id": 7,
                "node_id": 1,
                "role": "sender",
                "bytes": 1024,
                "chunks": 8,
                "resends": 0,
                "repairs": 2,
                "fec_used": 1,
                "ts_ms": 12345
            }
        });

        let decoded = serde_json::from_value::<DataplaneToController>(payload);

        assert!(
            decoded.is_err(),
            "the controller message surface should not accept removed lossless session stats"
        );
    }
}
