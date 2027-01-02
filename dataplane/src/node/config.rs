use std::ffi::OsString;
use std::net::Ipv4Addr;
use std::sync::Arc;

use tokio_tungstenite::tungstenite::{Error, Message};

use clap_serde_derive::ClapSerde;
use clap_serde_derive::clap;
use clap_serde_derive::clap::error::ErrorKind;
use clap_serde_derive::clap::{CommandFactory, FromArgMatches, Parser, parser::ValueSource};
use network_interface::{Addr, NetworkInterface, NetworkInterfaceConfig};
use serde::Deserialize;
use serde::de::Deserializer;
use tracing::{error, info, warn};

use nextmini_messages::{
    ControllerToDataplane, INVALID, InviteProof, OperatingMode, Protocol, SchedulingDiscipline,
    SplitTcp, TokenBucketSpec, config_diagnostic, first_client,
};

use crate::node::scheduler::drop::DropStrategy;
use crate::node::{FlowId, FlowIdExt, MAX_MTU, NodeId, NodeIdExt};

/// A WireGuard link has no send buffer or stream behind its queue, so the bursts of all flows must
/// fit into the queue.
pub(crate) const WIREGUARD_QUEUE: usize = 4000;

/// The choice of congestion control algorithm in QUIC. Only BBR and CUBIC are supported by s2n-quic.
#[derive(Clone, Copy, Default, Debug, PartialEq, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum CongestionControl {
    Bbr,
    #[default]
    Cubic,
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LosslessRuntimeSessionMode {
    #[default]
    Plain,
    Fec,
    Cloudcast,
}

fn normalized_address(value: &str) -> String {
    let address = value.trim();
    if address.is_empty() || address.contains("://") {
        address.to_owned()
    } else {
        format!("ws://{address}")
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(try_from = "String")]
pub struct Invite {
    pub pin: [u8; 32],
    pub proof: InviteProof,
}

impl TryFrom<String> for Invite {
    type Error = &'static str;

    fn try_from(line: String) -> Result<Self, Self::Error> {
        let invalid = "invalid invite, copy the whole line from controller invite";
        let (hash, proof) = line
            .strip_prefix("nminvite-")
            .and_then(|s| s.split_once('-'))
            .ok_or(invalid)?;
        let mut pin = [0; 32];
        hex::decode_to_slice(hash, &mut pin).map_err(|_| invalid)?;
        if proof.len() != 64 || !proof.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(invalid);
        }
        Ok(Self {
            pin,
            proof: InviteProof(proof.to_ascii_lowercase()),
        })
    }
}

#[derive(Parser)]
#[command(author, version, about)]
pub struct Args {
    /// The address of the controller to connect to (e.g., 128.100.100.128:3000).
    #[arg(value_name = "CONTROLLER_ADDR")]
    pub controller_addr_override: Option<String>,

    /// The path to the configuration file.
    #[arg(
        short,
        long,
        help = "Configuration file (defaults to config.toml if present)"
    )]
    pub config_path: Option<String>,

    /// All other configuration options for the dataplane node.
    #[clap(flatten)]
    pub args: <LocalConfig as ClapSerde>::Opt,

    /// Run this program and its arguments in each Linux network namespace (n_nodes > 1).
    #[arg(last = true, value_name = "PROGRAM")]
    pub program: Vec<OsString>,
}

// Keep the original settings, including the invite, out of the runtime config's debug output.
pub type NamespaceProgram = (Vec<OsString>, toml::Table);

pub struct QuicIdentity {
    pub key: String,
    pub chain: nextmini_messages::QuicCertificates,
}

impl std::fmt::Debug for QuicIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[redacted]")
    }
}

/// Configuration options for the dataplane, read from a configuration file or from the command-line.
#[derive(ClapSerde, Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LocalConfig {
    /// The server address.
    #[default("".to_string())]
    #[arg(long)]
    pub controller_addr: String,

    #[default(None)]
    #[arg(skip)]
    pub invite: Option<Invite>,

    /// Timeout (ms) for establishing the initial WebSocket connection to the controller.
    #[default(5000)]
    #[arg(skip)]
    pub controller_connect_timeout_ms: u64,

    /// The path of the configuration file.
    /// This is used to remember which config file produced this configuration so namespace children can reuse it.
    #[default("".to_string())]
    #[serde(skip)]
    #[arg(skip)]
    pub config_path: String,

    /// The name of the private network this node might share with other nodes. This is used to identify
    /// nodes on the same network. Not specifying this field will cause the node to connect to other nodes
    /// via the public network addresses only.
    #[default("".to_string())]
    #[arg(long)]
    pub private_network_name: String,

    /// The name of the local network interface to use for communicating between nodes on the same subnet.
    #[default("eth0".to_string())]
    #[arg(long)]
    pub private_network_interface: String,

    /// The port to use for communicating between nodes on the same network.
    #[default("8080".to_string())]
    #[arg(long)]
    pub private_network_port: String,

    /// The name of the local network interface to use for communciating with nodes from a different subnet.
    #[default("eth0".to_string())]
    #[arg(long)]
    pub public_network_interface: String,

    /// The port to use for communicating with nodes from a different subnet.
    #[default("8080".to_string())]
    #[arg(long)]
    pub public_network_port: String,

    /// Port for max mode or split TCP and their SOCKS5 listeners. Zero disables them.
    #[default(8081)]
    #[arg(skip)]
    #[serde(skip)]
    pub max_server_port: u16,

    /// UDP port for lossless transfers beside WireGuard links. Zero turns them off.
    #[default(0)]
    #[arg(skip)]
    #[serde(skip)]
    pub transfer_port: u16,

    /// Only an experiment turns it off. WireGuard links then carry readable packets.
    #[default(true)]
    #[arg(skip)]
    #[serde(skip)]
    pub wireguard_encryption: bool,

    /// The node through which Tailscale clients reach the others.
    #[arg(skip)]
    #[serde(skip)]
    pub entry: Option<NodeId>,

    /// The entry's UDP port for clients, if they do not use the port of the links.
    #[arg(skip)]
    #[serde(skip)]
    pub entry_port: Option<u16>,

    /// The owner of this node agrees to forward client traffic to the Internet.
    #[default(false)]
    #[arg(skip)]
    pub allow_exit: bool,

    #[default(0)]
    #[arg(long)]
    pub node_id: NodeId,

    /// The node ID offset added to computed node IDs for namespace mode to avoid clashes across VMs.
    #[default(0)]
    #[arg(long)]
    pub node_id_offset: usize,

    /// If true, enable IPv4 forwarding on the host, writes /proc/sys/net/ipv4/ip_forward=1.
    #[default(false)]
    #[arg(long)]
    pub auto_enable_ip_forward: bool,

    /// If true, add FORWARD rules between the namespace bridge and the outbound interface.
    #[default(false)]
    #[arg(long)]
    pub auto_add_forward_rules: bool,

    /// If true, add a MASQUERADE rule for the namespace subnet on the outbound interface.
    #[default(false)]
    #[arg(long)]
    pub auto_add_nat: bool,

    /// Enables the kernel-backed local interface (TUN). Disable when embedding the dataplane in-process.
    #[default(true)]
    #[arg(long)]
    pub enable_local_interface: bool,

    /// The interval at which metrics are collected and sent to the controller.
    #[default(5)]
    #[arg(long)]
    pub metrics_collection_interval: u64,

    /// The total number of dataplane nodes deployed.
    #[default(1)]
    #[arg(long)]
    pub n_nodes: usize,

    /// The number of local TUN queues to use to send and receive packets.
    #[default(1)]
    #[arg(long)]
    pub num_tun_queues: usize,

    /// The number of packet processors to use to process packets. Recommended to use a larger number on a machine
    /// with multiple cores for greater throughput. Use the number of CPU cores if set to 0.
    #[default(0)]
    #[arg(long)]
    pub num_packet_processors: usize,

    /// The capacity for all channels between actors.
    #[default(1000)]
    #[arg(long)]
    pub channel_capacity: usize,

    /// Pending packet capacity in front of each link in fan-out mode. It has an effect only with
    /// `channel_backpressure`, as nothing waits for a full scheduler otherwise.
    /// When omitted, this inherits `channel_capacity`.
    ///
    /// This capacity applies once per neighbor. Increasing it adds buffering on top of the
    /// scheduler channel and queue, and delays the `WouldBlock` feedback that drives sender
    /// tree-switching. Experiments should set it explicitly when that tradeoff matters.
    #[default(None)]
    #[arg(long)]
    pub fanout_pending_capacity: Option<usize>,

    /// The address of the local network interface to use for communicating between nodes on the same subnet.
    #[default("".to_string())]
    #[arg(long)]
    pub private_network_addr: String,

    /// The address of the network interface to use for communciating with nodes over the public Internet.
    #[default("".to_string())]
    #[arg(long)]
    pub public_network_addr: String,

    /// The name of the local TUN interface.
    #[default("utun".to_string())]
    #[arg(long)]
    pub tun_interface_name: String,

    /// The MTU of the tun interface, from 68 to 65535, or to 9000 on WireGuard links. Without a value
    /// it is 1280 on WireGuard links and 1400 on others. A larger value reduces CPU load when transmitting large files, but increases the cost of retransmission.
    #[default(None)]
    #[arg(long)]
    pub mtu: Option<i32>,

    /// How this node sends over QUIC: on links, in split TCP and in transfers.
    #[default(Default::default())]
    #[arg(long, value_enum)]
    pub quic_congestion_control: CongestionControl,

    /// The local network address.
    #[default(default_local_address())]
    #[arg(skip)]
    #[serde(skip)]
    pub local_address: Ipv4Addr,

    /// The tun virtual base network address from the controller.
    #[default(default_virtual_base_addr())]
    #[arg(skip)]
    #[serde(skip)]
    pub virtual_base_addr: Ipv4Addr,

    /// The user-space network address.
    #[default(default_user_space_address())]
    #[arg(skip)]
    #[serde(skip)]
    pub user_space_address: Ipv4Addr,

    /// The user-space base network address.
    #[default(default_user_space_base_addr())]
    #[arg(skip)]
    #[serde(skip)]
    pub user_space_base_addr: Ipv4Addr,

    /// The external base network address.
    #[default(default_external_base_addr())]
    #[arg(skip)]
    pub external_base_addr: Ipv4Addr,

    /// The local network mask.
    #[default(default_netmask())]
    #[arg(skip)]
    pub local_netmask: Ipv4Addr,

    /// The link protocol: TCP, QUIC or WireGuard.
    #[default(Protocol::Tcp)]
    #[arg(skip)]
    #[serde(skip)]
    pub protocol: Protocol,

    #[default(None)]
    #[arg(skip)]
    #[serde(skip)]
    pub quic: Option<Arc<QuicIdentity>>,

    /// The scheduling discipline.
    #[default(SchedulingDiscipline::Fifo)]
    #[arg(skip)]
    #[serde(skip)]
    pub scheduler_type: SchedulingDiscipline,

    /// The capacity of each scheduler queue. Without a value it is 4000 packets on WireGuard links
    /// and 1000 on others.
    #[default(None)]
    #[arg(long)]
    pub queue_capacity: Option<usize>,

    /// The drop strategy for the scheduler.
    #[default(DropStrategy::TailDrop)]
    #[arg(long, value_enum)]
    pub scheduler_drop_strategy: DropStrategy,

    /// The operating mode.
    #[default(OperatingMode::Normal)]
    #[arg(skip)]
    #[serde(skip)]
    pub operating_mode: OperatingMode,

    /// The controller selects which nodes offer the split TCP proxy.
    #[default(SplitTcp::Off)]
    #[arg(skip)]
    #[serde(skip)]
    pub split_tcp: SplitTcp,

    /// If true, dataplane packet channels apply backpressure instead of
    /// dropping when full. When false (default), channels use try_send().
    #[default(false)]
    #[arg(long)]
    pub channel_backpressure: bool,

    /// The user space client port automatically assigned by dataplane.
    #[default(45535)]
    #[arg(long)]
    pub user_space_client_port: u16,

    /// The user space server port automatically assigned by dataplane.
    #[default(8888)]
    #[arg(long)]
    pub user_space_server_port: u16,

    /// The linux bridge name for namespace isolation.
    #[default("isobr0".to_string())]
    #[arg(skip)]
    pub bridge_name: String,

    /// The IPv4 address to assign to the bridge.
    #[default("172.16.8.1".to_string())]
    #[arg(skip)]
    pub bridge_ip: String,

    /// The subnet mask length (CIDR) associated with `bridge_ip`.
    #[default(16)]
    #[arg(skip)]
    pub subnet: u8,

    /// Amount of time to wait (ms) between node creation in namespace mode.
    #[default(50)]
    #[arg(skip)]
    pub interval_between_spawn: u64,

    /// Maximum time to wait (ms) for a veth interface to establish carrier in namespace mode.
    #[default(20000)]
    #[arg(skip)]
    pub carrier_max_wait_ms: u64,

    /// Poll interval (ms) for carrier checks in namespace mode.
    #[default(100)]
    #[arg(skip)]
    pub carrier_poll_interval_ms: u64,

    /// Additional delay after spawning child before starting handshake (ms) in namespace mode.
    #[default(150)]
    #[arg(skip)]
    pub child_start_delay_ms: u64,

    /// Timeout (ms) for parent waiting on child network setup handshake in namespace mode.
    #[default(25000)]
    #[arg(skip)]
    pub handshake_timeout_ms: u64,

    /// Settings of the lossless transfers that this node sends.
    #[default(Default::default())]
    #[arg(skip)]
    pub lossless_runtime_config: LosslessConfig,

    /// Optional namespace-backed lossless integration-test harness settings.
    #[default(Default::default())]
    #[arg(skip)]
    pub integration_test: IntegrationTestConfig,
}

impl LocalConfig {
    pub(super) fn controller_url(&self) -> Result<url::Url, String> {
        let url = url::Url::parse(&self.controller_addr)
            .map_err(|e| format!("invalid controller_addr: {e}"))?;
        match url.scheme() {
            "wss" if self.invite.is_none() => {
                Err("wss:// requires an invite in the node file for TLS".into())
            }
            "ws" | "wss" => Ok(url),
            _ => Err("controller_addr must use ws://, wss:// or host:port".into()),
        }
    }

    fn parse_file(input: &str) -> Result<Self, String> {
        let mut config = toml::from_str::<<Self as ClapSerde>::Opt>(input)
            .map(Self::from)
            .map_err(|e| {
                let hint = if e.message().contains("`fec_enabled`") {
                    ". Write session_mode = \"fec\" for coded blocks. Otherwise remove the line"
                } else if e.message().contains("`peer_report_timeout_ms`") {
                    ". Remove the line, it had no effect"
                } else {
                    ""
                };
                config_diagnostic(input, e.span(), e.message()) + hint
            })?;
        if !config.controller_addr.is_empty() {
            config.normalize_controller_addr();
            config.controller_url()?;
        }
        config.check_mtu()?;
        #[cfg(not(feature = "python-extension"))]
        if config.integration_test.enabled {
            return Err("[integration_test] enabled = true needs a binary with the test harness. Build it with `cargo build --release -p nextmini --features python-extension`.".into());
        }
        Ok(config)
    }

    /// The TUN device takes a `u16`, so another value would silently become a different MTU.
    fn check_mtu(&self) -> Result<(), String> {
        // The smallest and largest IPv4 packet sizes.
        match self.mtu {
            Some(mtu) if !(68..=i32::from(u16::MAX)).contains(&mtu) => {
                Err(format!("mtu = {mtu} is outside 68 to 65535"))
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn check_exit(&self) -> Result<(), String> {
        if !self.allow_exit {
            return Ok(());
        }
        if !cfg!(target_os = "linux") {
            return Err("An exit needs Linux. Run it on Linux or remove allow_exit.".into());
        }
        if !self.enable_local_interface || self.num_tun_queues == 0 {
            return Err(
                "An exit needs enable_local_interface = true and at least one TUN queue.".into(),
            );
        }
        // Linux can expand %d, and a trailing + matches several interfaces in iptables.
        let name = &self.tun_interface_name;
        if !(1..=15).contains(&name.len())
            || matches!(name.as_str(), "." | "..")
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        {
            return Err(
                "Set tun_interface_name to a fixed name of up to 15 characters, such as nm0."
                    .into(),
            );
        }
        // Rules for a live interface may belong to another running exit.
        let devices =
            NetworkInterface::show().map_err(|e| format!("Cannot list interfaces: {e}"))?;
        if devices.iter().any(|dev| dev.name == *name) {
            return Err(format!(
                "Interface {name} is in use. Choose a free tun_interface_name."
            ));
        }
        Ok(())
    }

    /// Beside WireGuard links, only transfers and split TCP use QUIC.
    pub(crate) fn uses_quic(&self) -> bool {
        match self.protocol {
            Protocol::Quic => true,
            Protocol::WireGuard => self.transfer_port != 0 || self.max_server_port != 0,
            Protocol::Tcp => false,
        }
    }

    /// Says what is missing if this network can't carry lossless transfers.
    pub fn check_transfers(&self) -> Result<(), String> {
        match self.protocol {
            Protocol::WireGuard if self.transfer_port == 0 => Err(
                "Lossless transfers beside WireGuard links need `transfer_port` in the controller's configuration".into(),
            ),
            _ => Ok(()),
        }
    }

    /// The default depends on the link protocol, which the controller chooses.
    pub fn mtu(&self) -> u16 {
        match (self.mtu, &self.protocol) {
            (Some(mtu), _) => mtu as u16,
            (None, Protocol::WireGuard) => 1280,
            (None, _) => 1400,
        }
    }

    pub fn queue_capacity(&self) -> usize {
        self.queue_capacity.unwrap_or(match self.protocol {
            Protocol::WireGuard => WIREGUARD_QUEUE,
            _ => 1000,
        })
    }

    #[cfg(feature = "python-extension")]
    #[allow(dead_code)]
    pub fn from_toml_str(toml_str: &str) -> Result<Self, String> {
        let mut config = Self::parse_file(toml_str)?;
        if config.controller_addr.is_empty() {
            return Err("missing controller_addr".into());
        }
        config.normalize();
        Ok(config)
    }

    /// Returns the normalized per-neighbor fan-out pending capacity.
    pub fn effective_fanout_pending_capacity(&self) -> usize {
        self.fanout_pending_capacity
            .unwrap_or(self.channel_capacity)
            .max(1)
    }

    /// Whether Tailscale clients reach the network through this node.
    pub(crate) fn is_entry(&self) -> bool {
        self.entry == Some(self.node_id)
    }

    /// The number of the Tailscale client with this address, on a network with an entry node.
    pub fn client(&self, ip: Ipv4Addr) -> Option<NodeId> {
        self.entry?;
        let first = first_client(self.local_netmask);
        let number = ip.to_bits().checked_sub(self.virtual_base_addr.to_bits())? as NodeId;
        (first..2 * first).contains(&number).then_some(number)
    }

    /// Converts IP address to node ID, supporting both TUN and user space networks.
    /// Packets for a Tailscale client go to the entry node.
    pub fn ip_to_node_id(&self, ip: Ipv4Addr) -> NodeId {
        if let (Some(entry), Some(_)) = (self.entry, self.client(ip)) {
            return entry;
        }
        let ip_addr = u32::from(ip);
        let netmask = u32::from(self.local_netmask);

        let tun_base = u32::from(self.virtual_base_addr);
        let user_space_base = u32::from(self.user_space_base_addr);
        let external_base = u32::from(self.external_base_addr);

        match ip_addr & netmask {
            subnet if subnet == (tun_base & netmask) && ip_addr >= tun_base => {
                (ip_addr - tun_base) as NodeId
            }
            subnet if subnet == (user_space_base & netmask) && ip_addr >= user_space_base => {
                (ip_addr - user_space_base) as NodeId
            }
            // binds the external client/server address to the node ID
            subnet if subnet == (external_base & netmask) && ip_addr >= external_base => {
                (ip_addr - external_base) as NodeId
            }
            _ => INVALID,
        }
    }

    pub(crate) fn is_internet(&self, ip: Ipv4Addr) -> bool {
        nextmini_messages::is_internet(
            ip,
            self.local_netmask,
            [
                self.virtual_base_addr,
                self.user_space_base_addr,
                self.external_base_addr,
            ],
        )
    }

    pub(crate) fn to_internet(&self, id: FlowId) -> bool {
        self.allow_exit && self.client(id.src_ip()).is_some() && self.is_internet(id.dst_ip())
    }

    /// At an exit, the same two nodes belong in the path and in the flow report.
    pub fn try_extract_node_ids_from_flow(&self, flow_id: FlowId) -> Option<(NodeId, NodeId)> {
        let src_ip = flow_id.src_ip();
        let dst_ip = flow_id.dst_ip();
        let src_node_id = self.ip_to_node_id(src_ip);
        let dst_node_id = self.ip_to_node_id(dst_ip);

        if src_node_id != INVALID && dst_node_id != INVALID {
            Some((src_node_id, dst_node_id))
        } else if self.to_internet(flow_id) {
            Some((src_node_id, self.node_id))
        } else if self.allow_exit && self.client(dst_ip).is_some() && self.is_internet(src_ip) {
            Some((self.node_id, dst_node_id))
        } else {
            None
        }
    }

    fn from_args(mut args: Args) -> Result<(Self, Option<NamespaceProgram>), String> {
        let path = args.config_path.as_deref().unwrap_or("config.toml");
        let content = match std::fs::read_to_string(path) {
            Ok(content) => content,
            Err(e) if args.config_path.is_none() && e.kind() == std::io::ErrorKind::NotFound => {
                String::new()
            }
            Err(e) => return Err(format!("Cannot read configuration file {path}: {e}")),
        };
        let mut config = Self::parse_file(&content).map_err(|e| format!("{path}: {e}"))?;
        // Check each address with the file's invite, even if another flag overrides it.
        let addresses = [
            args.args.controller_addr.take(),
            args.controller_addr_override,
        ];
        config = config.merge(&mut args.args);
        config.check_mtu()?;
        let program = if args.program.is_empty() {
            None
        } else {
            if config.n_nodes <= 1 {
                return Err("Running a program after -- requires n_nodes > 1".into());
            }
            let template = toml::from_str(&content)
                .map_err(|_| format!("Cannot prepare namespace configs from {path}"))?;
            Some((args.program, template))
        };
        for addr in addresses.into_iter().flatten() {
            config.controller_addr = normalized_address(&addr);
            config.controller_url()?;
        }
        if config.controller_addr.is_empty() {
            return Err(format!(
                "{path}: missing controller_addr. Supply a controller address in the file or on the command line."
            ));
        }
        config.config_path = path.to_owned();
        config.normalize();
        Ok((config, program))
    }

    pub fn from_cli() -> (Self, Option<NamespaceProgram>) {
        let mut command = Args::command();
        let matches = command.get_matches_mut();
        let args = Args::from_arg_matches(&matches).unwrap_or_else(|e| e.exit());
        if !args.program.is_empty() {
            for arg in command.get_arguments() {
                let id = arg.get_id().as_str();
                match id {
                    "controller_addr_override" | "config_path" | "program" => {}
                    "controller_addr" | "n_nodes" | "node_id_offset" => {}
                    "auto_enable_ip_forward" | "auto_add_forward_rules" | "auto_add_nat" => {}
                    _ if matches.value_source(id) == Some(ValueSource::CommandLine) => {
                        let message = format!(
                            "{arg} is a node option. With --, set it in the configuration file."
                        );
                        clap::Error::raw(ErrorKind::ArgumentConflict, message).exit();
                    }
                    _ => {}
                }
            }
        } else if std::env::args_os().next_back() == Some("--".into()) {
            // Clap treats a bare separator as if it had been omitted.
            let message = "Expected a program after -- (requires n_nodes > 1)";
            clap::Error::raw(ErrorKind::MissingRequiredArgument, message).exit();
        }
        let (mut config, program) = Self::from_args(args)
            .unwrap_or_else(|message| clap::Error::raw(ErrorKind::ValueValidation, message).exit());
        config.populate_runtime_defaults();
        (config, program)
    }

    /// Normalizes user-provided values that have runtime validity constraints.
    pub fn normalize(&mut self) {
        self.normalize_controller_addr();
        self.fanout_pending_capacity = Some(self.effective_fanout_pending_capacity());
    }

    fn normalize_controller_addr(&mut self) {
        self.controller_addr = normalized_address(&self.controller_addr);
    }

    /// Populates runtime-derived defaults such as interface addresses when they are missing.
    pub fn populate_runtime_defaults(&mut self) {
        // sets the private ipv4 address of the network interface for the private network
        // Defined by RFC 1918, private IP addresses fall within the following ranges:
        // 10.0.0.0 - 10.255.255.255 (10.0.0.0/8)
        // 172.16.0.0 - 172.31.255.255 (172.16.0.0/12)
        // 192.168.0.0 - 192.168.255.255 (192.168.0.0/16)
        if self.private_network_addr.is_empty() {
            let itf_name = self.private_network_interface.clone();

            // retrieves a list of all private network interfaces available on the system
            let network_interfaces = NetworkInterface::show().expect(
                "Failed to get the network interfaces. This is like due to the lack of privileges.",
            );

            let mut ipv4addr = String::new();

            // iterates over the list of network interfaces to find the one matching the specified name,
            // such as 'eth0'
            for itf in network_interfaces.iter() {
                if itf.name == itf_name {
                    // for the matching interface, iterates over its associated addresses, looking for an
                    // ipv4 address
                    for addr in itf.addr.iter() {
                        if let Addr::V4(ipv4) = addr {
                            ipv4addr = ipv4.ip.to_string();
                        }
                    }
                }
            }

            // obtains the ipv4 address of the dataplane node
            self.private_network_addr = ipv4addr;

            if self.node_id == 0 && self.n_nodes == 1 {
                // Computes node_id from private_network_addr using external_base_addr for external
                // client/server deployments. Only do this when the real IP shares the same prefix
                // as external_base_addr; otherwise the subtraction underflows and produces a huge ID.
                if let Ok(real_ip) = self.private_network_addr.parse::<Ipv4Addr>() {
                    let ip = u32::from(real_ip);
                    let base = u32::from(self.external_base_addr);
                    let netmask = u32::from(self.local_netmask);

                    let same_subnet = (ip & netmask) == (base & netmask);
                    if same_subnet && ip >= base {
                        let computed_node_id = (ip - base) as NodeId;
                        if computed_node_id != 0 {
                            self.node_id = computed_node_id;
                            info!(
                                "From real IP {} using external_base_addr, node_id is: {}.",
                                self.private_network_addr, self.node_id
                            );
                        }
                    } else if !same_subnet {
                        warn!(
                            "Real IP {} does not match external_base_addr {} under netmask {}; \
                            leaving node_id unset. Set node_id explicitly if needed.",
                            real_ip, self.external_base_addr, self.local_netmask
                        );
                    } else {
                        warn!(
                            "Real IP {} is lower than external_base_addr {} under netmask {}; \
                            leaving node_id unset. Set node_id explicitly if needed.",
                            real_ip, self.external_base_addr, self.local_netmask
                        );
                    }
                } else if !self.private_network_addr.is_empty() {
                    error!(
                        "Failed to parse private_network_addr as Ipv4Addr: {}.",
                        self.private_network_addr
                    );
                }
            }
        }

        // sets the ipv4 address of the network interface for the public network
        if self.public_network_addr.is_empty() {
            let itf_name = self.public_network_interface.clone();

            // retrieves a list of all public network interfaces available on the system
            let network_interfaces = NetworkInterface::show().expect(
                "Failed to get the network interfaces. This is like due to the lack of privileges.",
            );

            let mut ipv4addr = String::new();

            // iterates over the list of network interfaces to find the one matching the specified name,
            // such as 'eth0'
            for itf in network_interfaces.iter() {
                if itf.name == itf_name {
                    // for the matching interface, iterates over its associated addresses, looking for an
                    // ipv4 address
                    for addr in itf.addr.iter() {
                        if let Addr::V4(ipv4) = addr {
                            ipv4addr = ipv4.ip.to_string();
                        }
                    }
                }
            }

            self.public_network_addr = ipv4addr;
        }

        // sets the number of packet processors to the number of threads if it is 0
        if self.num_packet_processors == 0 {
            self.num_packet_processors =
                std::thread::available_parallelism().map_or(1, usize::from);
        }
    }

    /// Applies the controller's start-up reply. Any other message is an error, because a node
    /// without the controller's settings would run with the wrong address and protocol.
    pub fn update(&mut self, response: Result<Message, Error>) -> Result<(), String> {
        match response {
            Ok(Message::Binary(data)) => {
                let controller_response =
                    match rmp_serde::from_slice::<ControllerToDataplane>(&data) {
                        Ok(response) => response,
                        Err(e) => {
                            return Err(format!("cannot parse the controller's reply: {e}"));
                        }
                    };

                match controller_response {
                    ControllerToDataplane::StartUp {
                        node_id,
                        net_mask,
                        virtual_base_addr,
                        user_space_base_addr,
                        external_base_addr,
                        max_server_port,
                        protocol,
                        scheduler_type,
                        node_spec,
                        transfer_port,
                        wireguard_encryption,
                        entry,
                        entry_port,
                        ..
                    } => {
                        let wireguard_encryption = wireguard_encryption.unwrap_or(true);
                        if node_spec.operating_mode == OperatingMode::Max
                            && protocol != Protocol::Tcp
                        {
                            return Err(format!(
                                "the controller asks for max mode with {protocol:?} links. Max mode needs protocol = \"tcp\"."
                            ));
                        }
                        if node_spec.split_tcp != SplitTcp::Off
                            && !matches!(protocol, Protocol::Quic | Protocol::WireGuard)
                        {
                            return Err(format!(
                                "the controller asks for split TCP with {protocol:?} links. Split TCP needs protocol = \"quic\" or \"wireguard\"."
                            ));
                        }
                        if node_spec.split_tcp == SplitTcp::All {
                            let problem = match (self.enable_local_interface, self.num_tun_queues) {
                                _ if !cfg!(target_os = "linux") => {
                                    "only on Linux. Set split_tcp = \"proxy\""
                                }
                                (false, _) => {
                                    "only with a TUN interface. Set enable_local_interface = true here, or split_tcp = \"off\""
                                }
                                (_, 2..) => {
                                    "with one TUN queue only. Set num_tun_queues = 1 here, or split_tcp = \"off\""
                                }
                                _ => "",
                            };
                            if !problem.is_empty() {
                                return Err(format!(
                                    "the controller asks for split_tcp = \"all\", which works {problem} for node {node_id} in the controller's configuration."
                                ));
                            }
                        }
                        if protocol == Protocol::WireGuard {
                            if self.channel_backpressure {
                                return Err("channel_backpressure = true cannot work on WireGuard links. Remove the line.".into());
                            }
                            if let Some(mtu) = self.mtu.filter(|mtu| *mtu > MAX_MTU as i32) {
                                return Err(format!(
                                    "mtu = {mtu} is above the {MAX_MTU} bytes that WireGuard links carry."
                                ));
                            }
                            // Without keys, a neighbour knows this node only by one address.
                            if !wireguard_encryption
                                && self.private_network_port != self.public_network_port
                            {
                                return Err("wireguard_encryption = false needs the same private_network_port and public_network_port.".into());
                            }
                        }
                        for (name, port) in [
                            ("private_network_port", &self.private_network_port),
                            ("public_network_port", &self.public_network_port),
                        ] {
                            if protocol == Protocol::Quic
                                && entry_port.is_some_and(|p| port.parse() == Ok(p))
                            {
                                return Err(format!(
                                    "{name} and the controller's tailnet.entry_port are both {port}. Use two different ports."
                                ));
                            }
                        }
                        self.node_id = node_id;
                        self.protocol = protocol;
                        self.local_netmask = net_mask;
                        // sets three base addresses for the node
                        self.virtual_base_addr = virtual_base_addr;
                        self.user_space_base_addr = user_space_base_addr;
                        self.external_base_addr = external_base_addr;
                        // calculates the local, user space and external addresses for the node
                        self.local_address = node_id.ip_addr(virtual_base_addr, net_mask);
                        self.user_space_address = node_id.ip_addr(user_space_base_addr, net_mask);
                        self.max_server_port = max_server_port;
                        self.transfer_port = transfer_port.unwrap_or(0);
                        self.wireguard_encryption = wireguard_encryption;
                        self.entry = entry;
                        self.entry_port = entry_port;
                        self.scheduler_type = scheduler_type;
                        self.operating_mode = node_spec.operating_mode;
                        self.split_tcp = node_spec.split_tcp;
                    }

                    other => {
                        return Err(format!(
                            "expected StartUp from the controller, got {other:?}"
                        ));
                    }
                }
            }
            Ok(other) => {
                return Err(format!(
                    "expected StartUp from the controller, got {other:?}"
                ));
            }
            Err(e) => return Err(format!("cannot receive the controller's reply: {e}")),
        }
        Ok(())
    }
}

/// Settings of the lossless transfers that this node sends.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LosslessConfig {
    /// Default data block size in bytes.
    pub default_block_size: usize,

    /// Records held for each outgoing transfer hop before its reader waits.
    /// Without a value, the kind of transfer and its record size decide.
    #[serde(deserialize_with = "queue_records")]
    pub queue_records: Option<usize>,

    /// `plain` sends blocks on one tree, `fec` sends RaptorQ symbols across trees, and
    /// `cloudcast` stripes plain blocks across trees.
    pub session_mode: LosslessRuntimeSessionMode,

    /// Optional token-bucket for data pacing (bytes/sec, bucket size bytes).
    pub data_bucket: Option<TokenBucketSpec>,

    /// Time (ms) to wait at the start until every receiver is ready.
    pub ready_grace_ms: u64,

    /// Number of source symbols in each coded block.
    pub fec_default_symbols_per_block: u32,

    /// Tree IDs used for FEC symbol striping.
    pub fec_default_tree_ids: Vec<u16>,

    /// Optional tree weights used by Cloudcast striping.
    pub fec_default_tree_weights: Vec<f64>,

    /// Number of Cloudcast stripes/partitions used to quantize tree weights.
    pub cloudcast_stripes: usize,

    /// Explicit Cloudcast stripe-to-tree table. Entry `i` is the tree used by stripe `i`.
    pub cloudcast_stripe_tree_ids: Vec<u16>,
}

fn queue_records<'de, D: Deserializer<'de>>(d: D) -> Result<Option<usize>, D::Error> {
    match usize::deserialize(d)? {
        n @ 1..=256 => Ok(Some(n)),
        _ => Err(serde::de::Error::custom(
            "queue_records must be from 1 to 256",
        )),
    }
}

impl Default for LosslessConfig {
    fn default() -> Self {
        Self {
            default_block_size: 8500,
            queue_records: None,
            session_mode: LosslessRuntimeSessionMode::Plain,
            data_bucket: None,
            ready_grace_ms: 15_000,
            fec_default_symbols_per_block: 32,
            fec_default_tree_ids: vec![0],
            fec_default_tree_weights: Vec::new(),
            cloudcast_stripes: 0,
            cloudcast_stripe_tree_ids: Vec::new(),
        }
    }
}

#[allow(dead_code)]
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IntegrationTreeConfig {
    pub tree_id: usize,
    #[serde(deserialize_with = "deserialize_edge_pairs")]
    pub edges: Vec<(u32, u32)>,
}

#[allow(dead_code)]
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IntegrationTestConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub case_name: String,
    #[serde(default)]
    pub group_label: String,
    #[serde(default)]
    pub source_node_id: usize,
    #[serde(default)]
    pub receiver_ids: Vec<usize>,
    #[serde(default)]
    pub artifact_dir: String,
    #[serde(default)]
    pub payload_path: String,
    #[serde(default)]
    pub synthetic_payload: bool,
    #[serde(default)]
    pub payload_size: u64,
    #[serde(default = "default_integration_group_timeout_ms")]
    pub group_timeout_ms: u64,
    #[serde(default = "default_integration_receive_timeout_ms")]
    pub receive_timeout_ms: u64,
    #[serde(default = "default_integration_poll_interval_ms")]
    #[allow(dead_code)]
    pub poll_interval_ms: u64,
    #[serde(default)]
    pub block_size: usize,
    #[serde(default)]
    pub trees: Vec<IntegrationTreeConfig>,
}

#[allow(dead_code)]
impl IntegrationTestConfig {
    pub fn is_receiver(&self, node_id: usize) -> bool {
        self.receiver_ids.contains(&node_id)
    }

    pub fn role_for_node(&self, node_id: usize) -> Option<IntegrationNodeRole> {
        if !self.enabled {
            return None;
        }

        if node_id == self.source_node_id {
            return Some(IntegrationNodeRole::Source);
        }

        if self.is_receiver(node_id) {
            return Some(IntegrationNodeRole::Receiver);
        }

        Some(IntegrationNodeRole::Router)
    }
}

#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntegrationNodeRole {
    Source,
    Receiver,
    Router,
}

fn default_integration_group_timeout_ms() -> u64 {
    120_000
}

fn default_integration_receive_timeout_ms() -> u64 {
    600_000
}

fn default_integration_poll_interval_ms() -> u64 {
    200
}

fn deserialize_edge_pairs<'de, D>(deserializer: D) -> Result<Vec<(u32, u32)>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum EdgeRepr {
        EdgePairs(Vec<Vec<u32>>),
        NodeSequence(Vec<u32>),
    }

    let repr = EdgeRepr::deserialize(deserializer)?;
    match repr {
        EdgeRepr::EdgePairs(edge_pairs) => {
            let mut edges = Vec::with_capacity(edge_pairs.len());
            for pair in edge_pairs {
                if pair.len() != 2 {
                    return Err(serde::de::Error::custom(
                        "Each edge must have exactly two nodes.",
                    ));
                }
                edges.push((pair[0], pair[1]));
            }
            Ok(edges)
        }
        EdgeRepr::NodeSequence(nodes) => {
            if nodes.len() < 2 {
                return Err(serde::de::Error::custom(
                    "Route must have at least two nodes.",
                ));
            }
            Ok(nodes
                .windows(2)
                .map(|window| (window[0], window[1]))
                .collect())
        }
    }
}

fn default_local_address() -> Ipv4Addr {
    Ipv4Addr::new(10, 0, 0, 1)
}

fn default_virtual_base_addr() -> Ipv4Addr {
    Ipv4Addr::new(10, 0, 0, 0)
}

fn default_user_space_address() -> Ipv4Addr {
    Ipv4Addr::new(192, 168, 0, 1)
}

fn default_user_space_base_addr() -> Ipv4Addr {
    Ipv4Addr::new(192, 168, 0, 0)
}

fn default_external_base_addr() -> Ipv4Addr {
    Ipv4Addr::new(172, 16, 8, 3)
}

fn default_netmask() -> Ipv4Addr {
    Ipv4Addr::new(255, 255, 255, 0)
}

#[cfg(test)]
pub(crate) fn test_signer() -> rcgen::CertifiedIssuer<'static, rcgen::KeyPair> {
    use rcgen::*;
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params
        .distinguished_name
        .push(DnType::CommonName, "Test signer");
    params.not_before = date_time_ymd(1970, 1, 1);
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    CertifiedIssuer::self_signed(params, key).unwrap()
}

#[cfg(test)]
pub(crate) fn test_identity(
    signer: &rcgen::CertifiedIssuer<'_, rcgen::KeyPair>,
    id: usize,
) -> QuicIdentity {
    use rcgen::*;
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let mut params = CertificateParams::new(vec![format!("node-{id}")]).unwrap();
    params.not_before = date_time_ymd(1970, 1, 1);
    QuicIdentity {
        key: key.serialize_pem(),
        chain: nextmini_messages::QuicCertificates {
            signer: signer.pem(),
            certificate: params.signed_by(&key, signer).unwrap().pem(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::Args;
    use super::{
        IntegrationNodeRole, IntegrationTestConfig, LocalConfig, LosslessConfig,
        LosslessRuntimeSessionMode, deserialize_edge_pairs,
    };
    use clap::Parser;
    use clap_serde_derive::ClapSerde;
    use serde::Deserialize;
    use std::net::Ipv4Addr;

    #[test]
    fn an_exit_requires_linux_and_a_single_named_tun_device() {
        let mut config = LocalConfig::default();
        config.check_exit().unwrap();
        config.allow_exit = true;
        if cfg!(target_os = "linux") {
            config.check_exit().unwrap();
            for name in [
                "",
                "nm+",
                "nm%d",
                "nm0 nm1",
                "more_than_fifteen_bytes",
                "lo",
            ] {
                config.tun_interface_name = name.into();
                assert!(
                    config
                        .check_exit()
                        .unwrap_err()
                        .contains("tun_interface_name")
                );
            }
            config.tun_interface_name = "nm0".into();
            config.enable_local_interface = false;
            assert!(
                config
                    .check_exit()
                    .unwrap_err()
                    .contains("enable_local_interface")
            );
        } else {
            assert!(config.check_exit().unwrap_err().contains("Linux"));
        }
    }

    #[test]
    fn a_node_can_opt_in_to_forwarding_exit_traffic() {
        assert!(!LocalConfig::parse_file("").unwrap().allow_exit);
        assert!(
            LocalConfig::parse_file("allow_exit = true")
                .unwrap()
                .allow_exit
        );
        assert!(LocalConfig::parse_file("allow_exit = 'yes'").is_err());
    }

    fn start(
        protocol: super::Protocol,
        node_spec: nextmini_messages::NodeSpec,
    ) -> Result<super::LocalConfig, String> {
        start_with(super::LocalConfig::default(), protocol, node_spec)
    }

    fn start_with(
        mut config: super::LocalConfig,
        protocol: super::Protocol,
        node_spec: nextmini_messages::NodeSpec,
    ) -> Result<super::LocalConfig, String> {
        use super::*;

        let reply = ControllerToDataplane::StartUp {
            node_id: 1,
            net_mask: Ipv4Addr::new(255, 255, 0, 0),
            virtual_base_addr: Ipv4Addr::new(10, 0, 0, 0),
            user_space_base_addr: Ipv4Addr::new(192, 168, 0, 0),
            external_base_addr: Ipv4Addr::new(172, 16, 8, 3),
            max_server_port: 8081,
            protocol,
            scheduler_type: SchedulingDiscipline::Fifo,
            node_spec,
            quic: None,
            transfer_port: Some(8082),
            wireguard_encryption: Some(config.wireguard_encryption),
            entry: config.entry,
            entry_port: config.entry_port,
        };
        let reply = Message::binary(rmp_serde::to_vec(&reply).unwrap());
        config.update(Ok(reply))?;
        Ok(config)
    }

    #[test]
    fn refuses_max_mode_with_links_other_than_tcp() {
        use super::*;

        let normal = toml::from_str("node_id = 1").unwrap();
        let max = toml::from_str("node_id = 1\noperating_mode = 'max'").unwrap();
        for protocol in [Protocol::Quic, Protocol::WireGuard] {
            start(protocol.clone(), normal).unwrap();
            let error = start(protocol, max).unwrap_err();
            assert!(error.contains("protocol = \"tcp\""), "{error}");
        }
        start(Protocol::Tcp, max).unwrap();
    }

    #[test]
    fn wireguard_has_its_own_defaults_and_refuses_what_its_links_cannot_do() {
        use super::*;
        let normal = toml::from_str("node_id = 1").unwrap();
        let start = |settings: &str, protocol| {
            start_with(LocalConfig::parse_file(settings).unwrap(), protocol, normal)
        };
        assert_eq!(start("", Protocol::WireGuard).unwrap().mtu(), 1280);
        assert_eq!(start("", Protocol::Quic).unwrap().mtu(), 1400);
        for (toml, protocol, capacity) in [
            ("", Protocol::WireGuard, 4000),
            ("", Protocol::Quic, 1000),
            ("queue_capacity = 5", Protocol::WireGuard, 5),
        ] {
            let config = start(toml, protocol).unwrap();
            assert_eq!(config.queue_capacity(), capacity);
        }
        for (settings, reason) in [
            ("mtu = 9001", "9000"),
            ("channel_backpressure = true", "channel_backpressure"),
        ] {
            start(settings, Protocol::Quic).unwrap();
            let error = start(settings, Protocol::WireGuard).unwrap_err();
            assert!(error.contains(reason), "{error}");
        }
        start("mtu = 9000", Protocol::WireGuard).unwrap();
        let mut two_ports = LocalConfig::parse_file("public_network_port = '1'").unwrap();
        start_with(two_ports.clone(), Protocol::WireGuard, normal).unwrap();
        two_ports.wireguard_encryption = false; // The controller sends the same value.
        let error = start_with(two_ports, Protocol::WireGuard, normal).unwrap_err();
        assert!(error.contains("the same private_network_port"), "{error}");
        // On QUIC links the clients of the entry need a third port.
        let mut entry = LocalConfig::parse_file("public_network_port = '1'").unwrap();
        entry.entry = Some(1);
        for (port, name) in [
            (9, None),
            (8080, Some("private_network_port")),
            (1, Some("public_network_port")),
        ] {
            entry.entry_port = Some(port);
            start_with(entry.clone(), Protocol::Tcp, normal).unwrap();
            let error = start_with(entry.clone(), Protocol::Quic, normal).err();
            let expected = name.map(|name| {
                format!("{name} and the controller's tailnet.entry_port are both {port}. Use two different ports.")
            });
            assert_eq!(error, expected);
        }
    }

    #[test]
    fn accepts_split_tcp_only_with_quic_or_wireguard_in_the_startup_reply() {
        use super::*;

        let proxy = toml::from_str("node_id = 1\nsplit_tcp = 'proxy'").unwrap();
        let error = start(Protocol::Tcp, proxy).unwrap_err();
        assert!(error.contains("protocol = \"quic\""), "{error}");
        for protocol in [Protocol::Quic, Protocol::WireGuard] {
            let config = start(protocol, proxy).unwrap();
            assert_eq!(config.split_tcp, SplitTcp::Proxy);
            assert_eq!(config.transfer_port, 8082);
        }
    }

    #[test]
    fn splits_every_connection_only_with_one_tun_queue_on_linux() {
        use super::*;

        let all = toml::from_str("node_id = 1\nsplit_tcp = 'all'").unwrap();
        let config = |enable_local_interface, num_tun_queues| LocalConfig {
            enable_local_interface,
            num_tun_queues,
            ..Default::default()
        };
        let error = start(Protocol::Tcp, all).unwrap_err();
        assert!(error.contains("protocol = \"quic\""), "{error}");
        for protocol in [Protocol::Quic, Protocol::WireGuard] {
            let started = start_with(config(true, 1), protocol.clone(), all);
            if !cfg!(target_os = "linux") {
                assert!(started.unwrap_err().contains("only on Linux"));
                continue;
            }
            assert_eq!(started.unwrap().split_tcp, SplitTcp::All);
            for (config, hint) in [
                (config(false, 1), "Set enable_local_interface = true"),
                (config(true, 4), "Set num_tun_queues = 1"),
            ] {
                let error = start_with(config, protocol.clone(), all).unwrap_err();
                assert!(
                    error.contains("split_tcp = \"all\"") && error.contains(hint),
                    "{error}"
                );
            }
        }
    }

    #[test]
    fn rejects_unknown_dataplane_settings_at_every_level() {
        for input in [
            "mtuu = 9000",
            "[integration_test]\nreceived_ids = [1]",
            "[[integration_test.trees]]\ntree_id = 0\nedges = [1, 2]\ntypo = 1",
            "[lossless_runtime_config]\ndefault_block_size = 8500\nfec_enable = true",
            "[lossless_runtime_config]\ndefault_block_size = 8500\ndata_bucket = { rate = 5, bucket_size = 4, typo = 1 }",
        ] {
            assert!(
                toml::from_str::<<LocalConfig as ClapSerde>::Opt>(input).is_err(),
                "accepted {input}"
            );
        }
    }

    #[test]
    fn rejects_invalid_or_ineffective_dataplane_settings() {
        for input in [
            "[lossless_runtime_config]\nqueue_records = 0",
            "[lossless_runtime_config]\nqueue_records = 257",
            "protocol = 'quic'",
            "scheduler_type = 'wrr'",
            "restart_on_disconnect = true",
            "operating_mode = 'max'",
            "split_tcp = 'proxy'",
            "max_server_port = 0",
            "transfer_port = 8082",
            "flow = []",
            "local_address = '10.0.0.1'",
            "virtual_base_addr = '10.0.0.0'",
            "user_space_address = '192.168.0.1'",
            "user_space_base_addr = '192.168.0.0'",
            "external_base_address = '172.16.8.3'",
        ] {
            assert!(
                toml::from_str::<<LocalConfig as ClapSerde>::Opt>(input).is_err(),
                "accepted {input}"
            );
        }
    }

    #[test]
    fn namespace_program_arguments_do_not_override_node_options() {
        let args = Args::try_parse_from([
            "nextmini",
            "--n-nodes",
            "3",
            "localhost",
            "--",
            "python",
            "worker.py",
            "--n-nodes",
            "1",
        ])
        .unwrap();
        let (config, program) = LocalConfig::from_args(args).unwrap();
        assert_eq!(
            program.unwrap().0,
            ["python", "worker.py", "--n-nodes", "1"]
        );
        assert_eq!(config.n_nodes, 3);
        assert_eq!(config.controller_addr, "ws://localhost");
        assert!(Args::try_parse_from(["nextmini", "localhost", "program"]).is_err());
    }

    #[test]
    fn refuses_an_mtu_outside_what_ipv4_allows() {
        use super::*;

        for mtu in [-1, 0, 67, 65_536] {
            let error = LocalConfig::parse_file(&format!("mtu = {mtu}")).unwrap_err();
            assert!(error.contains("mtu"), "{error}");
        }
        for mtu in [68, 65_535] {
            let config = LocalConfig::parse_file(&format!("mtu = {mtu}")).unwrap();
            assert_eq!(i32::from(config.mtu()), mtu);
        }
        assert_eq!(LocalConfig::parse_file("").unwrap().mtu(), 1400);
        // The flag replaces the file's value after the file has been read.
        let args = Args::try_parse_from(["nextmini", "--mtu", "66936", "localhost"]).unwrap();
        let error = LocalConfig::from_args(args).unwrap_err();
        assert!(error.contains("mtu"), "{error}");
    }

    #[test]
    fn single_node_rejects_a_program_after_the_separator() {
        let args = Args::try_parse_from(["nextmini", "localhost", "--", "true"]).unwrap();
        let error = LocalConfig::from_args(args).unwrap_err();
        assert!(error.contains("n_nodes"), "{error}");
    }

    #[test]
    fn rejects_ineffective_dataplane_flags() {
        for (flag, value) in [
            ("--invite", "private"),
            ("--protocol", "quic"),
            ("--split-tcp", "proxy"),
            ("--scheduler-type", "wrr"),
            ("--restart-on-disconnect", "true"),
        ] {
            assert!(
                Args::try_parse_from(["nextmini", flag, value]).is_err(),
                "accepted {flag}"
            );
        }
    }

    #[test]
    fn wss_without_an_invite_fails_for_both_address_flags() {
        for args in [
            vec!["nextmini", "wss://controller.example"],
            vec!["nextmini", "--controller-addr", "wss://controller.example"],
            vec![
                "nextmini",
                "--controller-addr",
                "wss://controller.example",
                "localhost",
            ],
        ] {
            let parsed = Args::try_parse_from(args).unwrap();
            let error = LocalConfig::from_args(parsed).unwrap_err();
            assert!(error.contains("wss://") && error.contains("TLS"), "{error}");
            assert!(error.contains("invite"));
            assert!(!error.contains("controller.example"));
        }
    }

    #[test]
    fn plain_override_cannot_hide_wss_without_an_invite() {
        let path = std::env::temp_dir().join(format!("node-wss-{}.toml", std::process::id()));
        std::fs::write(&path, "controller_addr = 'wss://controller.example'").unwrap();
        let args =
            Args::try_parse_from(["nextmini", "-c", path.to_str().unwrap(), "localhost"]).unwrap();
        let result = LocalConfig::from_args(args);
        std::fs::remove_file(path).unwrap();
        assert!(result.is_err_and(|error| error.contains("invite")));
    }

    #[test]
    fn a_misplaced_invite_stays_out_of_config_errors() {
        let part = "cd".repeat(32);
        let line = format!("nminvite-{part}-{part}");
        for input in [
            format!("invite = {line}"),
            format!("{line} = true"),
            format!("[{line}]"),
        ] {
            let error = LocalConfig::parse_file(&input).unwrap_err();
            assert!(!error.contains(&part));
        }
    }

    #[test]
    fn explicit_config_path_is_required_even_with_an_address_override() {
        let path =
            std::env::temp_dir().join(format!("missing-nextmini-{}.toml", std::process::id()));
        let file = path.to_str().unwrap();
        let args = Args::try_parse_from(["nextmini", "--config-path", file, "localhost"]).unwrap();
        let error = LocalConfig::from_args(args).unwrap_err();
        assert!(error.contains(file), "{error}");
    }

    #[test]
    fn reports_the_file_line_and_unknown_dataplane_key() {
        let path =
            std::env::temp_dir().join(format!("invalid-nextmini-{}.toml", std::process::id()));
        let file = path.to_str().unwrap();
        std::fs::write(
            &path,
            "node_id = 1\n[lossless_runtime_config]\nfec_enable = true",
        )
        .unwrap();
        let args = Args::try_parse_from(["nextmini", "--config-path", file, "localhost"]).unwrap();
        let result = LocalConfig::from_args(args);
        std::fs::remove_file(&path).unwrap();
        let error = result.unwrap_err();
        assert!(
            error.contains(file) && error.contains("line 3") && error.contains("fec_enable"),
            "{error}"
        );
    }

    #[test]
    fn integration_test_rejects_removed_session_ports() {
        for key in ["src_port", "dst_port"] {
            let error =
                toml::from_str::<IntegrationTestConfig>(&format!("{key} = 1234")).unwrap_err();
            assert!(error.to_string().contains(key));
        }
    }

    #[test]
    fn removed_lossless_settings_say_what_to_write_instead() {
        for (setting, hint) in [
            ("fec_enabled = true", "session_mode = \"fec\""),
            ("fec_enabled = false", "session_mode = \"fec\""),
            ("peer_report_timeout_ms = 15000", "Remove the line"),
        ] {
            let input = format!("[lossless_runtime_config]\n{setting}");
            let error = LocalConfig::parse_file(&input).unwrap_err();
            let name = setting.split(' ').next().unwrap();
            assert!(
                error.contains("line 2") && error.contains(name) && error.contains(hint),
                "{error}"
            );
        }
        let error = LocalConfig::parse_file("[lossless_runtime_config]\nfec_enable = 1");
        assert!(!error.unwrap_err().contains("session_mode = "));
    }

    #[test]
    fn partial_lossless_config_inherits_field_defaults() {
        let config: <LocalConfig as ClapSerde>::Opt =
            toml::from_str("[lossless_runtime_config]\nsession_mode = 'fec'").unwrap();
        let lossless = LocalConfig::from(config).lossless_runtime_config;
        assert_eq!(lossless.session_mode, LosslessRuntimeSessionMode::Fec);
        assert_eq!(
            lossless.default_block_size,
            LosslessConfig::default().default_block_size
        );
    }

    #[cfg(not(feature = "python-extension"))]
    #[test]
    fn refuses_the_integration_test_without_its_harness() {
        let error = LocalConfig::parse_file("[integration_test]\nenabled = true").unwrap_err();
        assert!(error.contains("--features python-extension"), "{error}");
        assert!(LocalConfig::parse_file("[integration_test]\nenabled = false").is_ok());
    }

    #[cfg(feature = "python-extension")]
    #[test]
    fn python_configuration_requires_an_invite_for_wss() {
        let error = LocalConfig::from_toml_str("controller_addr = 'wss://controller.example'")
            .unwrap_err()
            .to_string();
        assert!(error.contains("wss://") && error.contains("TLS"), "{error}");
        assert!(error.contains("invite"));
        let part = "ab".repeat(32);
        let input = format!(
            "controller_addr = 'wss://controller.example'\ninvite = 'nminvite-{part}-{part}'"
        );
        let config = LocalConfig::from_toml_str(&input).unwrap();
        assert!(!format!("{config:?}").contains(&part));
    }

    #[test]
    fn file_invites_are_validated_and_redacted_with_address_overrides() {
        let part = "cd".repeat(32);
        for line in [
            format!("wrong-{part}-{part}"),
            format!("nminvite-short-{part}"),
            format!("nminvite-{part}-!{part}"),
            format!("nminvite-{part}-{}", "z".repeat(64)),
        ] {
            let error = LocalConfig::parse_file(&format!("invite = '{line}'")).unwrap_err();
            assert!(error.contains("invite") && !error.contains(&part));
        }
        let path = std::env::temp_dir().join(format!("node-invite-{}.toml", std::process::id()));
        std::fs::write(&path, format!("invite = 'nminvite-{part}-{part}'")).unwrap();
        let args = Args::try_parse_from([
            "nextmini",
            "-c",
            path.to_str().unwrap(),
            "wss://controller.example",
        ])
        .unwrap();
        let result = LocalConfig::from_args(args);
        std::fs::remove_file(path).unwrap();
        let (config, _) = result.unwrap();
        assert!(!format!("{config:?}").contains(&part));
    }

    #[test]
    fn quic_defaults_to_cubic_and_accepts_bbr() {
        use super::CongestionControl::{Bbr, Cubic};

        let config = LocalConfig::parse_file("").unwrap();
        assert_eq!(config.quic_congestion_control, Cubic);

        let file = LocalConfig::parse_file("quic_congestion_control = 'bbr'").unwrap();
        assert_eq!(file.quic_congestion_control, Bbr);
        let mut cli = Args::try_parse_from(["nextmini", "--quic-congestion-control=bbr"]).unwrap();
        assert_eq!(config.merge(&mut cli.args).quic_congestion_control, Bbr);
    }

    #[test]
    fn fanout_pending_capacity_defaults_to_channel_capacity() {
        let cfg = LocalConfig {
            channel_capacity: 37,
            ..Default::default()
        };

        assert_eq!(cfg.effective_fanout_pending_capacity(), 37);
    }

    #[test]
    fn fanout_pending_capacity_accepts_an_explicit_value() {
        let cfg = LocalConfig {
            fanout_pending_capacity: Some(11),
            ..Default::default()
        };

        assert_eq!(cfg.effective_fanout_pending_capacity(), 11);
    }

    #[test]
    fn fanout_pending_capacity_is_clamped_to_one() {
        let mut cfg = LocalConfig {
            channel_capacity: 0,
            fanout_pending_capacity: Some(0),
            ..Default::default()
        };

        cfg.normalize();

        assert_eq!(cfg.fanout_pending_capacity, Some(1));
        assert_eq!(cfg.effective_fanout_pending_capacity(), 1);
    }

    #[test]
    fn normalize_controller_addr_prepends_ws_scheme_when_missing() {
        let mut cfg = LocalConfig {
            controller_addr: "127.0.0.1:3000".to_string(),
            ..Default::default()
        };

        cfg.normalize_controller_addr();
        assert_eq!(cfg.controller_addr, "ws://127.0.0.1:3000");
    }

    #[test]
    fn normalize_controller_addr_keeps_existing_scheme() {
        let mut cfg = LocalConfig {
            controller_addr: "wss://controller.example:3000".to_string(),
            ..Default::default()
        };

        cfg.normalize_controller_addr();
        assert_eq!(cfg.controller_addr, "wss://controller.example:3000");
    }

    #[test]
    fn ip_to_node_id_returns_invalid_when_ip_below_external_base() {
        let cfg = LocalConfig::default();
        let ip = Ipv4Addr::new(172, 16, 8, 2); // below default external_base_addr (172.16.8.3)
        assert_eq!(cfg.ip_to_node_id(ip), nextmini_messages::INVALID);
    }

    #[test]
    fn client_addresses_lead_to_the_entry_node_only_on_a_network_that_has_one() {
        let normal = toml::from_str("node_id = 1").unwrap();
        for entry in [None, Some(3)] {
            let config = LocalConfig {
                entry,
                ..Default::default()
            };
            let config = start_with(config, super::Protocol::WireGuard, normal).unwrap();
            for number in [2, 32_767, 32_768, 65_534] {
                let ip = Ipv4Addr::from_bits(config.virtual_base_addr.to_bits() + number);
                let number = number as usize;
                let client = entry.is_some() && number >= 32_768;
                assert_eq!(config.client(ip), client.then_some(number));
                assert_eq!(config.ip_to_node_id(ip), if client { 3 } else { number });
            }
            let outside = Ipv4Addr::from_bits(config.virtual_base_addr.to_bits() + 65_536);
            assert_eq!(config.client(outside), None);
            assert_eq!(config.client([192, 168, 200, 1].into()), None);
        }
    }

    #[test]
    fn lossless_defaults_keep_fec_opt_in_and_explicit() {
        let cfg = LocalConfig::default();
        let lossless = cfg.lossless_runtime_config;

        assert_eq!(lossless.default_block_size, 8500);
        assert_eq!(lossless.queue_records, None);
        assert_eq!(lossless.ready_grace_ms, 15_000);
        assert_eq!(lossless.session_mode, LosslessRuntimeSessionMode::Plain);
        assert_eq!(lossless.fec_default_symbols_per_block, 32);
        assert_eq!(lossless.fec_default_tree_ids, vec![0]);
        assert!(lossless.fec_default_tree_weights.is_empty());
    }

    #[test]
    fn lossless_fec_defaults_are_not_canonicalized() {
        let cfg = LosslessConfig {
            fec_default_symbols_per_block: 0,
            fec_default_tree_ids: vec![5, 1, 5, 3],
            fec_default_tree_weights: vec![2.0, 1.0],
            ..Default::default()
        };

        assert_eq!(cfg.fec_default_symbols_per_block, 0);
        assert_eq!(cfg.fec_default_tree_ids, vec![5, 1, 5, 3]);
        assert_eq!(cfg.fec_default_tree_weights, vec![2.0, 1.0]);
    }

    #[test]
    fn lossless_cloudcast_mode_parses_from_config() {
        #[derive(Deserialize)]
        struct Wrapper {
            lossless_runtime_config: LosslessConfig,
        }

        let parsed: Wrapper = toml::from_str(
            r#"
            [lossless_runtime_config]
            default_block_size = 8192
            session_mode = "cloudcast"
            fec_default_tree_ids = [0, 3]
            fec_default_tree_weights = [2.5, 1.0]
            cloudcast_stripes = 8
            cloudcast_stripe_tree_ids = [0, 0, 0, 0, 0, 3, 3, 3]
            "#,
        )
        .expect("cloudcast lossless runtime config should parse");

        assert_eq!(
            parsed.lossless_runtime_config.session_mode,
            LosslessRuntimeSessionMode::Cloudcast
        );
        assert_eq!(
            parsed.lossless_runtime_config.fec_default_tree_weights,
            vec![2.5, 1.0]
        );
        assert_eq!(parsed.lossless_runtime_config.cloudcast_stripes, 8);
        assert_eq!(
            parsed.lossless_runtime_config.cloudcast_stripe_tree_ids,
            vec![0, 0, 0, 0, 0, 3, 3, 3]
        );
    }

    #[test]
    fn integration_test_role_infers_source_receiver_and_router() {
        let cfg = IntegrationTestConfig {
            enabled: true,
            source_node_id: 1,
            receiver_ids: vec![4, 5],
            ..Default::default()
        };

        assert_eq!(cfg.role_for_node(1), Some(IntegrationNodeRole::Source));
        assert_eq!(cfg.role_for_node(4), Some(IntegrationNodeRole::Receiver));
        assert_eq!(cfg.role_for_node(2), Some(IntegrationNodeRole::Router));
    }

    #[test]
    fn integration_tree_edges_accept_edge_pairs() {
        #[derive(Deserialize)]
        struct Wrapper {
            #[serde(deserialize_with = "deserialize_edge_pairs")]
            edges: Vec<(u32, u32)>,
        }

        let parsed: Wrapper =
            toml::from_str("edges = [[1, 2], [2, 4], [2, 5]]").expect("tree edges should parse");
        assert_eq!(parsed.edges, vec![(1, 2), (2, 4), (2, 5)]);
    }
}
