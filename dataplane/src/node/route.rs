use ahash::AHashMap;
use smallvec::SmallVec;
use std::hash::{DefaultHasher, Hasher};
use std::net::Ipv4Addr;
use tracing::debug;

use nextmini_messages::{
    GroupDirectoryEntry, GroupId, GroupRoutingTableEntry, INVALID, MAX_WIRE_ID,
    RouteForwardingMode, RoutingTableEntry,
};

use crate::node::config::LocalConfig;
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::flow;
use crate::node::header::{CONTROL, Header, IPV4, LOSSLESS, MAX_HOPS, WIREGUARD};
use crate::node::packet::{Envelope, Packet};
use crate::node::{FlowId, FlowIdExt, NodeId};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RouteKey {
    Unicast(NodeId, NodeId),
    Multicast {
        src_node_id: NodeId,
        group_id: GroupId,
        tree_id: Option<u16>,
    },
}

impl RouteKey {
    fn endpoints(self) -> (NodeId, usize) {
        match self {
            Self::Unicast(src, dst) => (src, dst),
            Self::Multicast {
                src_node_id,
                group_id,
                ..
            } => (src_node_id, group_id),
        }
    }
}

/// The routing table in the dataplane.
#[derive(Clone)]
pub struct RoutingTable {
    /// Local node ID
    pub local_id: NodeId,

    pub(super) config: LocalConfig,

    /// Route key (unicast/multicast) -> available route IDs
    available_routes: AHashMap<RouteKey, Vec<usize>>,

    paths: AHashMap<usize, RouteHops>,
    group_dir: AHashMap<Ipv4Addr, GroupId>,
    group_addresses: AHashMap<GroupId, Ipv4Addr>,
    cache: AHashMap<FlowId, Selection>,
}

#[derive(Clone, Copy)]
struct Selection {
    number: usize,
    label: u64,
}

fn flow_label(flow_id: FlowId) -> u64 {
    let mut hash = DefaultHasher::new();
    hash.write(&flow_id.to_be_bytes());
    hash.finish()
}

impl Selection {
    fn new(number: usize, flow_id: FlowId) -> Self {
        Self {
            number,
            label: flow_label(flow_id),
        }
    }
}

const INLINE_HOPS: usize = 4;
pub type HopBuffer = SmallVec<NodeId, INLINE_HOPS>;

#[derive(Clone)]
struct RouteHops {
    key: RouteKey,
    nodes: Vec<NodeId>,
    mode: RouteForwardingMode,
}

impl RouteHops {
    fn for_label(&self, route_id: usize, label: u64) -> Result<HopBuffer, String> {
        if self.nodes.contains(&INVALID) {
            return Err(format!("Route {} invalid at this node", route_id));
        }
        // A unicast DAG can branch, but only multicast should duplicate a packet.
        if self.mode == RouteForwardingMode::Unicast && self.nodes.len() > 1 {
            let index = (label % self.nodes.len() as u64) as usize;
            return Ok(HopBuffer::from(&self.nodes[index..=index]));
        }
        Ok(HopBuffer::from(self.nodes.as_slice()))
    }
}

impl RoutingTable {
    /// Creates a routing table for the provided local configuration.
    pub fn new(config: LocalConfig) -> Self {
        Self {
            available_routes: AHashMap::default(),
            paths: AHashMap::default(),
            group_dir: AHashMap::default(),
            group_addresses: AHashMap::default(),
            local_id: config.node_id,
            config,
            cache: AHashMap::default(),
        }
    }

    /// Installs all the unicast routes received from the controller.
    pub fn install_routes(&mut self, routes: Vec<RoutingTableEntry>) {
        // drop cached selections so flows can pick up the refreshed routing set
        self.cache.clear();

        self.available_routes
            .retain(|key, _| matches!(key, RouteKey::Multicast { .. }));
        self.paths
            .retain(|_, path| matches!(path.key, RouteKey::Multicast { .. }));

        for route in routes {
            let key = RouteKey::Unicast(route.src_node_id, route.dst_node_id);
            self.available_routes
                .entry(key)
                .or_default()
                .push(route.route_id);

            debug!(
                "RoutingTable: Installed route {} (node {} → node {}), next hops: {:?}, mode: {:?}.",
                route.route_id,
                route.src_node_id,
                route.dst_node_id,
                route.next_hops,
                route.forward_mode
            );
            self.paths.insert(
                route.route_id,
                RouteHops {
                    key,
                    nodes: route.next_hops,
                    mode: route.forward_mode,
                },
            );
        }
    }

    /// Installs or refreshes the multicast group directory.
    pub fn install_group_directory(&mut self, groups: Vec<GroupDirectoryEntry>) {
        self.group_dir.clear();
        self.group_addresses.clear();
        for entry in groups {
            self.group_dir.insert(entry.group_ip, entry.group_id);
            self.group_addresses.insert(entry.group_id, entry.group_ip);
        }
    }

    /// Installs multicast routing information for a specific (src, group) pair.
    pub fn install_group_routes(
        &mut self,
        group_id: GroupId,
        src_node_id: NodeId,
        routes: Vec<GroupRoutingTableEntry>,
    ) {
        let key = |tree_id| RouteKey::Multicast {
            src_node_id,
            group_id,
            tree_id,
        };
        self.available_routes.retain(|k, _| {
            !matches!(k,
                RouteKey::Multicast { src_node_id: src, group_id: group, .. }
                if *src == src_node_id && *group == group_id
            )
        });
        self.paths.retain(|_, path| {
            !matches!(path.key,
                RouteKey::Multicast { src_node_id: src, group_id: group, .. }
                if src == src_node_id && group == group_id
            )
        });

        // An unspecified tree follows the lowest installed tree, even without tree zero.
        if let Some(first) = routes.iter().min_by_key(|route| route.tree_id) {
            self.available_routes
                .insert(key(None), vec![first.route_id]);
        }
        for route in routes {
            let tree = key(Some(route.tree_id));
            self.available_routes.insert(tree, vec![route.route_id]);
            self.paths.insert(
                route.route_id,
                RouteHops {
                    key: tree,
                    nodes: route.next_hops,
                    mode: RouteForwardingMode::Multicast,
                },
            );
        }
    }

    /// Builds the routing key for a flow, incorporating multicast groups when applicable.
    fn key_for_flow(&self, flow_id: FlowId, tree_id: Option<u16>) -> Option<RouteKey> {
        if flow_id == flow::INVALID_FLOW_ID {
            return None;
        }

        let dst_ip = flow_id.dst_ip();
        if let Some(&group_id) = self.group_dir.get(&dst_ip) {
            let src_node = self.config.ip_to_node_id(flow_id.src_ip());
            if src_node == INVALID {
                return None;
            }
            return Some(RouteKey::Multicast {
                src_node_id: src_node,
                group_id,
                tree_id,
            });
        }

        self.config
            .try_extract_node_ids_from_flow(flow_id)
            .map(|(src_node, dst_node)| RouteKey::Unicast(src_node, dst_node))
    }

    fn select_route_for_key(&self, key: &RouteKey, flow_id: FlowId) -> Option<usize> {
        let ids = self.available_routes.get(key)?;
        if let [id] = ids[..] {
            return Some(id);
        }

        // Rendezvous hashing keeps the winning route when other candidates
        // are absent or the controller installs them in a different order.
        ids.iter().copied().max_by_key(|&id| {
            let mut hash = DefaultHasher::new();
            hash.write(&flow_id.to_be_bytes());
            hash.write(&(id as u64).to_be_bytes());
            (hash.finish(), id)
        })
    }

    fn address(&self, base: Ipv4Addr, node: NodeId) -> Result<Ipv4Addr, &'static str> {
        let base = u32::from(base);
        u32::try_from(node)
            .ok()
            .and_then(|n| base.checked_add(n))
            .filter(|ip| (ip ^ base) & u32::from(self.config.local_netmask) == 0)
            .map(Ipv4Addr::from)
            .ok_or("node outside its subnet")
    }

    /// A relay sees only the end nodes. The label tells their flows apart in its queues.
    pub(crate) fn sealed_flow_id(&self, header: Header) -> Result<FlowId, &'static str> {
        let address = |id: u32| self.address(self.config.virtual_base_addr, id as usize);
        let (src, dst) = (address(header.source)?, address(header.destination)?);
        Ok(Packet::lossless_flow_id(src, dst, header.label))
    }

    /// Whether a sealed packet came along an installed path that ends at this node.
    pub(crate) fn ends_here(&self, header: Header) -> bool {
        self.lookup(header).is_ok_and(|path| {
            path.key == RouteKey::Unicast(header.source as usize, self.local_id)
                && path.nodes == [self.local_id]
        })
    }

    /// A path for handshakes and keepalives to a node behind a relay. Their label is zero, so
    /// every node follows the first branch.
    pub(crate) fn control_path(
        &self,
        to: NodeId,
        usable: impl Fn(NodeId) -> bool,
    ) -> Option<(Header, NodeId)> {
        let numbers = self
            .available_routes
            .get(&RouteKey::Unicast(self.local_id, to))?;
        let mut paths = numbers.iter().filter_map(|&number| {
            let choice = Selection { number, label: 0 };
            let (header, hops) = self.source_hops(choice, WIREGUARD).ok()?;
            Some((header, *hops.first()?))
        });
        paths.find(|&(_, hop)| usable(hop))
    }

    /// The caller can supply a TUN address. Metrics and controller flow pins
    /// always use the user-space addresses of the installed endpoints.
    fn lossless_flow_id(&self, key: RouteKey, session: u64) -> Result<FlowId, &'static str> {
        let addr = |node| self.address(self.config.user_space_base_addr, node);
        let (src, dst) = match key {
            RouteKey::Unicast(src, dst) => (src, addr(dst)?),
            RouteKey::Multicast {
                src_node_id,
                group_id,
                ..
            } => (
                src_node_id,
                *self.group_addresses.get(&group_id).ok_or("unknown group")?,
            ),
        };
        Ok(Packet::lossless_flow_id(addr(src)?, dst, session))
    }

    pub(crate) fn choose_path(
        &mut self,
        flow_id: FlowId,
        tree_id: Option<u16>,
        flowstats_reporter: Option<&FlowStatsReporterHandle>,
    ) -> Result<(Header, HopBuffer), String> {
        let key = self
            .key_for_flow(flow_id, tree_id)
            .ok_or("Unable to build route key for flow")?;
        let choice = self.select(flow_id, key, flowstats_reporter)?;
        self.source_hops(choice, IPV4)
    }

    pub(crate) fn choose_exit_path(
        &mut self,
        flow_id: FlowId,
        exit: NodeId,
    ) -> Result<(Header, HopBuffer), String> {
        let choice = self.select(flow_id, RouteKey::Unicast(self.local_id, exit), None)?;
        self.source_hops(choice, IPV4)
    }

    pub(crate) fn choose_lossless_path(
        &mut self,
        flow_id: &mut FlowId,
        tree_id: Option<u16>,
    ) -> Result<(Header, HopBuffer), String> {
        let key = self
            .key_for_flow(*flow_id, tree_id)
            .ok_or("unknown session endpoints")?;
        let session = *flow_id as u64;
        *flow_id = self.lossless_flow_id(key, session)?;
        // Session IDs are opaque. Their high bits are never TCP port numbers.
        let mut choice = self.select(*flow_id, key, None)?;
        choice.label = session;
        self.source_hops(choice, LOSSLESS)
    }

    fn source_hops(&self, choice: Selection, kind: u16) -> Result<(Header, HopBuffer), String> {
        let path = self
            .paths
            .get(&choice.number)
            .ok_or_else(|| format!("No next hops found for route {}", choice.number))?;
        let (source, destination) = path.key.endpoints();
        if !(1..=MAX_WIRE_ID).contains(&choice.number)
            || source > MAX_WIRE_ID
            || destination > MAX_WIRE_ID
        {
            return Err(format!(
                "Invalid path {} from {source} to {destination}",
                choice.number
            ));
        }
        let header = Header {
            kind,
            path: choice.number as u32,
            hops: MAX_HOPS,
            source: source as u32,
            destination: destination as u32,
            label: choice.label,
        };
        Ok((header, path.for_label(choice.number, choice.label)?))
    }

    /// Incoming traffic has already been assigned a path. Never consult the
    /// local flow cache here, even if the controller has replaced that path.
    pub(crate) fn follow(
        &self,
        header: Header,
        flow_id: &mut FlowId,
    ) -> Result<HopBuffer, &'static str> {
        if header.path == 0 || !matches!(header.kind, IPV4 | LOSSLESS | WIREGUARD) {
            return Err("invalid packet path");
        }
        let path = self.lookup(header)?;
        if header.kind == WIREGUARD {
            // Only the WireGuard task may take a message that ends here, to open it.
            let RouteKey::Unicast(_, dst) = path.key else {
                return Err("sealed packet on a multicast path");
            };
            if dst == self.local_id || path.nodes.contains(&self.local_id) {
                return Err("sealed packet outside WireGuard");
            }
            *flow_id = self.sealed_flow_id(header)?;
        }
        if header.kind == LOSSLESS {
            *flow_id = self.lossless_flow_id(path.key, header.label)?;
        }
        path.for_label(header.path as usize, header.label)
            .map_err(|_| "invalid next hop")
    }

    fn lookup(&self, header: Header) -> Result<&RouteHops, &'static str> {
        let number = header.path as usize;
        let path = self.paths.get(&number).ok_or("unknown path")?;
        if path.key.endpoints() != (header.source as usize, header.destination as usize) {
            return Err("wrong path endpoints");
        }
        if path.nodes.is_empty() {
            return Err("empty path");
        }
        Ok(path)
    }

    pub(crate) fn external_server(&self, header: Header, id: FlowId, next: NodeId) -> bool {
        let base = self.config.external_base_addr.to_bits();
        next == header.destination as usize
            && base.checked_add(header.destination) == Some(id.dst_ip().to_bits())
            && self.matches_inner(header, id)
    }

    pub(crate) fn matches_inner(&self, header: Header, flow_id: FlowId) -> bool {
        let Some(path) = self.paths.get(&(header.path as usize)) else {
            return false;
        };
        let tree = match path.key {
            RouteKey::Unicast(..) => None,
            RouteKey::Multicast { tree_id, .. } => tree_id,
        };
        if self.key_for_flow(flow_id, tree) == Some(path.key) {
            return true;
        }
        // Only the entry's WireGuard owner knows the selected exit. Preserve
        // the checked path source for its final decision on a reply.
        matches!(path.key, RouteKey::Unicast(_, dst) if dst == self.local_id)
            && self.config.is_entry()
            && self.config.client(flow_id.dst_ip()).is_some()
            && self.config.is_outside(flow_id.src_ip())
    }

    fn select(
        &mut self,
        flow_id: FlowId,
        key: RouteKey,
        flowstats_reporter: Option<&FlowStatsReporterHandle>,
    ) -> Result<Selection, String> {
        if matches!(key, RouteKey::Unicast(_, _))
            && let Some(&choice) = self.cache.get(&flow_id)
        {
            return Ok(choice);
        }
        let number = self.select_route_for_key(&key, flow_id).ok_or_else(|| match key {
            RouteKey::Multicast { src_node_id, group_id, tree_id: Some(tree_id) } => format!(
                "Unknown multicast tree route for src_node_id={src_node_id}, group_id={group_id}, tree_id={tree_id}"
            ),
            RouteKey::Multicast { src_node_id, group_id, tree_id: None } => format!(
                "Unknown multicast control tree route for src_node_id={src_node_id}, group_id={group_id}"
            ),
            RouteKey::Unicast(_, _) => "No route ids available for route key".to_string(),
        })?;
        let choice = Selection::new(number, flow_id);
        // Nothing here sees a client's flow end. Its choice is the same for every packet.
        let client = |ip| self.config.client(ip).is_some();
        if client(flow_id.src_ip()) || client(flow_id.dst_ip()) {
            return Ok(choice);
        }
        self.report_route_assignment(flow_id, number, flowstats_reporter);
        if matches!(key, RouteKey::Unicast(_, _)) {
            self.cache.insert(flow_id, choice);
        }
        Ok(choice)
    }

    /// Pins the source choice until the next table installation. Every relay follows that number.
    pub fn pin_route_for_flow(&mut self, flow_id: FlowId, route_id: usize) -> Result<(), String> {
        // Validate route exists
        let next_hops = self
            .paths
            .get(&route_id)
            .ok_or_else(|| format!("Route {} not found in routing table", route_id))?;

        if self.key_for_flow(flow_id, None) != Some(next_hops.key) {
            return Err(format!(
                "Route {route_id} has different endpoints from flow {flow_id:032x}"
            ));
        }
        if next_hops.nodes.is_empty() {
            return Err(format!("Route {} has no next hops", route_id));
        }

        if next_hops.nodes.contains(&INVALID) {
            return Err(format!("Route {} contains invalid next hops", route_id));
        }

        // Pre-populate cache - flow will hit cache on first packet
        self.cache
            .insert(flow_id, Selection::new(route_id, flow_id));
        debug!("Pinned route {} for flow {:032x}", route_id, flow_id);

        Ok(())
    }

    /// Emits a route-assignment notification to the controller when appropriate.
    fn report_route_assignment(
        &self,
        flow_id: FlowId,
        route_id: usize,
        flowstats_reporter: Option<&FlowStatsReporterHandle>,
    ) {
        let Some(flowstats_reporter) = flowstats_reporter else {
            return;
        };

        let src_node_id = self.config.ip_to_node_id(flow_id.src_ip());
        if src_node_id == INVALID {
            return;
        }

        // only reports for app flows (not user space flows)
        // user space flows use a dedicated server port (check both directions)
        let is_app_flow = flow_id.dst_port() != self.config.user_space_server_port
            && flow_id.src_port() != self.config.user_space_server_port;

        debug!(
            "Route selection: flow_id={:?}, src_node={}, local_id={}, is_app_flow={}, route={}",
            flow_id, src_node_id, self.local_id, is_app_flow, route_id
        );

        if src_node_id == self.local_id && is_app_flow {
            flowstats_reporter.report_route_assigned(flow_id, route_id);
            debug!(
                "Reported route assignment: flow_id={:?}, route_id={}",
                flow_id, route_id
            );
        }
    }

    /// A connection has one next hop even on a route with several sinks.
    pub(crate) fn opening(
        &mut self,
        flow_id: FlowId,
        origin: Envelope,
        flowstats_reporter: Option<&FlowStatsReporterHandle>,
    ) -> Result<(Header, NodeId), String> {
        let (mut header, hops) = match origin {
            Envelope::Link(h) => (h, self.lookup(h)?.for_label(h.path as usize, h.label)?),
            Envelope::Exit(exit) => self.choose_exit_path(flow_id, exit)?,
            Envelope::Local => self.choose_path(flow_id, None, flowstats_reporter)?,
        };
        if hops.is_empty() {
            return Err("No next hop(s) available.".into());
        }
        header.kind = CONTROL;
        Ok((header, hops[(header.label % hops.len() as u64) as usize]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::config::LocalConfig;

    fn make_flow_id(src_ip: Ipv4Addr, dst_ip: Ipv4Addr, src_port: u16, dst_port: u16) -> FlowId {
        ((u32::from(src_ip) as u128) << 96)
            | ((u32::from(dst_ip) as u128) << 64)
            | ((src_port as u128) << 48)
            | ((dst_port as u128) << 32)
    }

    fn make_config(node_id: NodeId) -> LocalConfig {
        LocalConfig {
            node_id,
            ..Default::default()
        }
    }

    #[test]
    fn returns_multicast_next_hops_from_group_routes() {
        let config = make_config(2);
        let mut table = RoutingTable::new(config.clone());

        let group_ip = Ipv4Addr::new(10, 0, 0, 200);
        table.install_group_directory(vec![GroupDirectoryEntry {
            group_id: 7,
            group_ip,
        }]);

        table.install_group_routes(
            7,
            1,
            vec![GroupRoutingTableEntry {
                route_id: 10_000_100,
                tree_id: 0,
                next_hops: vec![3, 4],
                src_node_id: 1,
                group_id: 7,
            }],
        );

        let flow_id = make_flow_id(
            Ipv4Addr::new(10, 0, 0, 1),
            group_ip,
            1234,
            config.user_space_server_port,
        );

        let (_, hops) = table
            .choose_path(flow_id, None, None)
            .expect("multicast next hops should be available");

        assert_eq!(&hops[..], &[3, 4]);
    }

    #[test]
    fn reinstalling_group_routes_updates_the_default_and_removes_old_trees() {
        let config = make_config(2);
        let mut table = RoutingTable::new(config.clone());

        let group_ip = Ipv4Addr::new(10, 0, 0, 180);
        table.install_group_directory(vec![GroupDirectoryEntry {
            group_id: 9,
            group_ip,
        }]);

        let flow_id = make_flow_id(
            Ipv4Addr::new(10, 0, 0, 1),
            group_ip,
            4321,
            config.user_space_server_port,
        );

        table.install_group_routes(
            9,
            1,
            vec![
                GroupRoutingTableEntry {
                    route_id: 10_000_101,
                    tree_id: 2,
                    next_hops: vec![5],
                    src_node_id: 1,
                    group_id: 9,
                },
                GroupRoutingTableEntry {
                    route_id: 10_000_102,
                    tree_id: 7,
                    next_hops: vec![8],
                    src_node_id: 1,
                    group_id: 9,
                },
            ],
        );

        let (header, first) = table
            .choose_path(flow_id, None, None)
            .expect("initial multicast hop");
        assert_eq!(&first[..], &[5]);
        assert_eq!(header.path, 10_000_101);

        table.install_group_routes(
            9,
            1,
            vec![
                GroupRoutingTableEntry {
                    route_id: 10_000_103,
                    tree_id: 5,
                    next_hops: vec![6],
                    src_node_id: 1,
                    group_id: 9,
                },
                GroupRoutingTableEntry {
                    route_id: 10_000_102,
                    tree_id: 7,
                    next_hops: vec![9],
                    src_node_id: 1,
                    group_id: 9,
                },
            ],
        );
        assert!(table.choose_path(flow_id, Some(2), None).is_err());

        let (header, updated) = table
            .choose_path(flow_id, None, None)
            .expect("updated multicast hop");
        assert_eq!(&updated[..], &[6]);
        assert_eq!(header.path, 10_000_103);
    }

    #[test]
    fn multicast_lookup_without_tree_zero_uses_smallest_installed_tree() {
        let config = make_config(2);
        let mut table = RoutingTable::new(config.clone());

        let group_ip = Ipv4Addr::new(10, 0, 0, 183);
        table.install_group_directory(vec![GroupDirectoryEntry {
            group_id: 14,
            group_ip,
        }]);

        table.install_group_routes(
            14,
            1,
            vec![
                GroupRoutingTableEntry {
                    route_id: 10_000_104,
                    tree_id: 5,
                    next_hops: vec![50],
                    src_node_id: 1,
                    group_id: 14,
                },
                GroupRoutingTableEntry {
                    route_id: 10_000_105,
                    tree_id: 1,
                    next_hops: vec![10],
                    src_node_id: 1,
                    group_id: 14,
                },
                GroupRoutingTableEntry {
                    route_id: 10_000_106,
                    tree_id: 3,
                    next_hops: vec![30],
                    src_node_id: 1,
                    group_id: 14,
                },
            ],
        );

        let flow_id = make_flow_id(
            Ipv4Addr::new(10, 0, 0, 1),
            group_ip,
            4324,
            config.user_space_server_port,
        );

        let (header, hops) = table
            .choose_path(flow_id, None, None)
            .expect("multicast control-tree lookup should resolve");
        assert_eq!(&hops[..], &[10]);
        assert_eq!(header.path, 10_000_105);
    }

    #[test]
    fn multicast_lookup_respects_explicit_tree_id() {
        let config = make_config(2);
        let mut table = RoutingTable::new(config.clone());

        let group_ip = Ipv4Addr::new(10, 0, 0, 181);
        table.install_group_directory(vec![GroupDirectoryEntry {
            group_id: 12,
            group_ip,
        }]);

        table.install_group_routes(
            12,
            1,
            vec![
                GroupRoutingTableEntry {
                    route_id: 10_000_107,
                    tree_id: 0,
                    next_hops: vec![5],
                    src_node_id: 1,
                    group_id: 12,
                },
                GroupRoutingTableEntry {
                    route_id: 10_000_108,
                    tree_id: 1,
                    next_hops: vec![6, 7],
                    src_node_id: 1,
                    group_id: 12,
                },
            ],
        );

        let flow_id = make_flow_id(
            Ipv4Addr::new(10, 0, 0, 1),
            group_ip,
            4322,
            config.user_space_server_port,
        );

        let (header, default_tree_hops) = table
            .choose_path(flow_id, None, None)
            .expect("default tree should resolve");
        assert_eq!(&default_tree_hops[..], &[5]);
        assert_eq!(header.path, 10_000_107);

        let (_, explicit_tree_hops) = table
            .choose_path(flow_id, Some(1), None)
            .expect("explicit tree should resolve");
        assert_eq!(&explicit_tree_hops[..], &[6, 7]);
    }

    #[test]
    fn multicast_lookup_hard_fails_on_unknown_tree() {
        let config = make_config(2);
        let mut table = RoutingTable::new(config.clone());

        let group_ip = Ipv4Addr::new(10, 0, 0, 182);
        table.install_group_directory(vec![GroupDirectoryEntry {
            group_id: 13,
            group_ip,
        }]);

        table.install_group_routes(
            13,
            1,
            vec![GroupRoutingTableEntry {
                route_id: 10_000_109,
                tree_id: 0,
                next_hops: vec![9],
                src_node_id: 1,
                group_id: 13,
            }],
        );

        let flow_id = make_flow_id(
            Ipv4Addr::new(10, 0, 0, 1),
            group_ip,
            4323,
            config.user_space_server_port,
        );

        let err = table
            .choose_path(flow_id, Some(3), None)
            .expect_err("unknown tree must hard fail");
        assert!(
            err.contains("Unknown multicast tree route"),
            "expected hard drop reason, got {err}"
        );
    }

    fn unicast_flow(port: u16) -> FlowId {
        make_flow_id(
            Ipv4Addr::new(10, 0, 0, 1),
            Ipv4Addr::new(10, 0, 0, 5),
            port,
            5000,
        )
    }

    fn unicast_route(route_id: usize, next_hops: Vec<NodeId>) -> RoutingTableEntry {
        RoutingTableEntry {
            route_id,
            src_node_id: 1,
            dst_node_id: 5,
            next_hops,
            forward_mode: RouteForwardingMode::Unicast,
        }
    }

    #[test]
    fn a_pin_must_match_both_flow_endpoints() {
        let mut table = RoutingTable::new(make_config(1));
        table.install_routes(vec![unicast_route(12, vec![2])]);
        for (src, dst) in [(3, 5), (1, 4)] {
            let id = make_flow_id([10, 0, 0, src].into(), [10, 0, 0, dst].into(), 1, 2);
            assert!(table.pin_route_for_flow(id, 12).is_err());
            assert!(!table.cache.contains_key(&id));
        }
    }

    #[test]
    fn a_transfer_uses_user_space_addresses_and_its_pinned_path_at_source_and_relay() {
        let key = 0x0000_ffff_0102_0304;
        let expected = 0xc0a8_0001_c0a8_0005_0000_ffff_0102_0304;
        let mut source = RoutingTable::new(make_config(1));
        source.install_routes(vec![unicast_route(12, vec![2]), unicast_route(13, vec![3])]);
        for (path, hop) in [(12, 2), (13, 3)] {
            source.pin_route_for_flow(expected, path).unwrap();
            // The caller can name the endpoints by their TUN addresses.
            let mut id = Packet::lossless_flow_id([10, 0, 0, 1].into(), [10, 0, 0, 5].into(), key);
            let (header, hops) = source.choose_lossless_path(&mut id, None).unwrap();
            assert_eq!((id, header.path as usize), (expected, path));
            assert_eq!((header.kind, header.label), (LOSSLESS, key));
            assert_eq!(&hops[..], &[hop]);

            let mut relay = RoutingTable::new(make_config(hop));
            relay.install_routes(vec![unicast_route(path, vec![5])]);
            let mut id = 0;
            assert_eq!(&relay.follow(header, &mut id).unwrap()[..], &[5]);
            assert_eq!(id, expected);
        }
    }

    #[test]
    fn unicast_spreads_flows_across_routes_and_keeps_each_on_one_path() {
        let mut table = RoutingTable::new(make_config(1));
        let mut routes: Vec<_> = (2..=4)
            .map(|hop| unicast_route(hop + 10, vec![hop]))
            .collect();
        table.install_routes(routes.clone());
        let mut counts = [0; 3];
        let mut choices = Vec::new();
        for flow in (4000..5000).map(unicast_flow) {
            let (opening, hop) = table.opening(flow, Envelope::Local, None).unwrap();
            let (header, hops) = table.choose_path(flow, None, None).unwrap();
            assert_eq!(opening.path, header.path);
            assert_eq!(opening.label, header.label);
            assert_eq!(&hops[..], &[hop]);
            counts[hop - 2] += 1;
            choices.push((flow, hop));
        }
        assert!(counts.iter().all(|&count| count > 0), "{counts:?}");

        let (flow, hop) = choices[0];
        let pinned = routes.iter().find(|r| r.next_hops[0] != hop).unwrap();
        table.pin_route_for_flow(flow, pinned.route_id).unwrap();
        let (header, hops) = table.choose_path(flow, None, None).unwrap();
        assert_eq!(header.path as usize, pinned.route_id);
        assert_eq!(&hops[..], &pinned.next_hops);

        routes.reverse();
        table.install_routes(routes);
        for (flow, hop) in choices {
            assert_eq!(table.opening(flow, Envelope::Local, None).unwrap().1, hop);
        }
    }

    #[test]
    fn internet_traffic_has_the_entry_and_exit_as_its_path_and_report_endpoints() {
        let config = LocalConfig {
            entry: Some(1),
            virtual_base_addr: [10, 0, 0, 0].into(),
            local_netmask: [255, 255, 0, 0].into(),
            ..make_config(5)
        };
        let client = [10, 0, 128, 1].into();
        let server = [203, 0, 113, 7].into();
        let request = make_flow_id(client, server, 5000, 80);
        let reply = make_flow_id(server, client, 80, 5000);
        let bad = make_flow_id(client, [169, 254, 0, 2].into(), 5000, 80);
        let node = make_flow_id([10, 0, 0, 1].into(), server, 5000, 80);
        let mut entry = RoutingTable::new(LocalConfig {
            node_id: 1,
            ..config.clone()
        });
        entry.install_routes(vec![unicast_route(12, vec![2, 3])]);
        assert!(entry.choose_path(request, None, None).is_err());
        assert!(entry.choose_exit_path(request, 4).is_err());
        let chosen = entry.choose_exit_path(request, 5).unwrap();
        assert_eq!(chosen.0.path, 12);
        assert_eq!(entry.choose_exit_path(request, 5).unwrap(), chosen);
        assert!(entry.cache.is_empty());
        let forward = unicast_route(12, vec![5]);
        let back = RoutingTableEntry {
            src_node_id: 5,
            dst_node_id: 1,
            ..unicast_route(13, vec![2])
        };
        let mut exit = RoutingTable::new(config);
        exit.install_routes(vec![forward, back]);
        let header = Header {
            path: 12,
            source: 1,
            destination: 5,
            ..crate::node::header::TEST_HEADER
        };
        assert!(!exit.matches_inner(header, request));
        assert!(exit.choose_path(reply, None, None).is_err());
        exit.config.allow_exit = true;
        assert!(exit.matches_inner(header, request));
        assert!(!exit.matches_inner(header, reply));
        assert!(!exit.matches_inner(header, bad));
        assert!(!exit.matches_inner(header, node));
        assert_eq!(
            exit.config.try_extract_node_ids_from_flow(request),
            Some((1, 5))
        );
        assert_eq!(
            exit.config.try_extract_node_ids_from_flow(reply),
            Some((5, 1))
        );
        let (header, hops) = exit.choose_path(reply, None, None).unwrap();
        assert_eq!((header.path, header.source, header.destination), (13, 5, 1));
        assert_eq!(&hops[..], &[2]);
        assert!(exit.cache.is_empty());
    }

    #[test]
    fn a_client_flow_keeps_its_path_without_being_stored() {
        let mut table = RoutingTable::new(LocalConfig {
            entry: Some(1),
            virtual_base_addr: [10, 0, 0, 0].into(),
            local_netmask: [255, 255, 0, 0].into(),
            ..make_config(1)
        });
        table.install_routes(vec![
            unicast_route(12, vec![2, 3]),
            unicast_route(13, vec![4]),
        ]);
        let ends = [[10, 0, 128, 1].into(), [10, 0, 0, 5].into()];
        let flow = |port| make_flow_id(ends[0], ends[1], port, 80);
        let mut used = AHashMap::new();
        for id in (4000..5000).map(flow) {
            let first = table.choose_path(id, None, None).unwrap();
            assert_eq!(table.choose_path(id, None, None).unwrap(), first);
            *used.entry(first.1[0]).or_insert(0) += 1;
        }
        assert_eq!(used.len(), 3, "{used:?}");
        assert!(table.cache.is_empty());
        for path in [12, 13] {
            table.pin_route_for_flow(flow(1), path).unwrap();
            let (header, _) = table.choose_path(flow(1), None, None).unwrap();
            assert_eq!(header.path as usize, path);
        }

        // The answers of a node behind the entry.
        let mut table = RoutingTable::new(LocalConfig {
            node_id: 5,
            ..table.config
        });
        let route = |id, hops| RoutingTableEntry {
            src_node_id: 5,
            dst_node_id: 1,
            ..unicast_route(id, hops)
        };
        table.install_routes(vec![route(12, vec![2, 3]), route(13, vec![4])]);
        used.clear();
        for port in 4000..5000 {
            let id = make_flow_id(ends[1], ends[0], 80, port);
            let first = table.choose_path(id, None, None).unwrap();
            assert_eq!(table.choose_path(id, None, None).unwrap(), first);
            *used.entry(first.1[0]).or_insert(0) += 1;
        }
        assert_eq!(used.len(), 3, "{used:?}");
        assert!(table.cache.is_empty());
    }

    #[test]
    fn transit_uses_the_source_route_when_it_has_only_a_subset_of_the_paths() {
        let mut source = RoutingTable::new(make_config(1));
        let mut transit = RoutingTable::new(make_config(6));
        source.install_routes(vec![
            unicast_route(12, vec![2]),
            unicast_route(13, vec![6]),
            unicast_route(14, vec![6]),
        ]);
        transit.install_routes(vec![unicast_route(13, vec![3]), unicast_route(14, vec![4])]);
        let mut used = [false; 2];
        for flow in (4000..5000).map(unicast_flow) {
            let (header, next) = source.opening(flow, Envelope::Local, None).unwrap();
            if next == 6 {
                let (_, hop) = transit.opening(flow, Envelope::Local, None).unwrap();
                assert_eq!(source.cache[&flow].number, hop + 10);
                assert_eq!(header.path as usize, hop + 10);
                let other = if hop == 3 { 14 } else { 13 };
                transit.pin_route_for_flow(flow, other).unwrap();
                let relayed = transit.opening(flow, Envelope::Link(header), None).unwrap();
                assert_eq!(relayed, (header, hop));
                used[hop - 3] = true;
            }
        }
        assert_eq!(used, [true, true]);
    }

    #[test]
    fn branching_route_selects_one_hop_per_unicast_flow_and_all_for_multicast() {
        let mut table = RoutingTable::new(make_config(1));
        let mut route = unicast_route(10, vec![2, 3]);
        table.install_routes(vec![route.clone()]);
        for flow in (4000..4064).map(unicast_flow) {
            let mut hash = DefaultHasher::new();
            hash.write(&flow.to_be_bytes());
            for _ in 0..2 {
                let (header, hops) = table.choose_path(flow, None, None).unwrap();
                assert_eq!(header.label, hash.finish());
                assert_eq!(&hops[..], &[route.next_hops[(hash.finish() % 2) as usize]]);
            }
        }
        route.forward_mode = RouteForwardingMode::Multicast;
        table.install_routes(vec![route]);
        let (_, hops) = table.choose_path(unicast_flow(4000), None, None).unwrap();
        assert_eq!(&hops[..], &[2, 3]);
    }

    #[test]
    fn unicast_lookup_stays_inline() {
        let config = make_config(2);
        let mut table = RoutingTable::new(config.clone());

        table.install_routes(vec![RoutingTableEntry {
            route_id: 10,
            src_node_id: 2,
            dst_node_id: 3,
            next_hops: vec![7],
            forward_mode: RouteForwardingMode::Unicast,
        }]);

        let flow_id = make_flow_id(
            Ipv4Addr::new(10, 0, 0, 2),
            Ipv4Addr::new(10, 0, 0, 3),
            1234,
            config.user_space_server_port + 1,
        );

        let (_, hops) = table
            .choose_path(flow_id, None, None)
            .expect("unicast hop should resolve");

        assert_eq!(&hops[..], &[7]);
        assert!(
            !hops.spilled(),
            "unicast hop allocation escaped inline buffer"
        );

        // ensure cached path also stays inline
        let (_, hops_cached) = table
            .choose_path(flow_id, None, None)
            .expect("cached unicast hop should resolve");

        assert_eq!(&hops_cached[..], &[7]);
        assert!(
            !hops_cached.spilled(),
            "cached unicast hop allocation escaped inline buffer"
        );
    }

    mod multicast_tests {
        use super::*;

        #[test]
        fn install_group_routes_adds_members() {
            let config = make_config(1);
            let mut table = RoutingTable::new(config.clone());

            // Install group directory first
            let group_ip = Ipv4Addr::new(239, 0, 0, 1);
            table.install_group_directory(vec![GroupDirectoryEntry {
                group_id: 1,
                group_ip,
            }]);

            // Install routes for group 1 with two next-hop members
            table.install_group_routes(
                1,
                1,
                vec![GroupRoutingTableEntry {
                    route_id: 10_000_110,
                    tree_id: 0,
                    next_hops: vec![2, 3],
                    src_node_id: 1,
                    group_id: 1,
                }],
            );

            // Verify the route was installed
            let key = RouteKey::Multicast {
                src_node_id: 1,
                group_id: 1,
                tree_id: Some(0),
            };
            assert!(table.available_routes.contains_key(&key));
            assert_eq!(table.available_routes.get(&key).unwrap().len(), 1);
            let number = 10_000_110;
            assert_eq!(table.paths[&number].nodes, [2, 3]);
        }

        #[test]
        fn install_group_routes_replaces_existing_membership() {
            let config = make_config(1);
            let mut table = RoutingTable::new(config.clone());

            let group_ip = Ipv4Addr::new(239, 0, 0, 2);
            table.install_group_directory(vec![GroupDirectoryEntry {
                group_id: 2,
                group_ip,
            }]);

            // Install initial routes
            table.install_group_routes(
                2,
                1,
                vec![GroupRoutingTableEntry {
                    route_id: 10_000_111,
                    tree_id: 0,
                    next_hops: vec![2, 3],
                    src_node_id: 1,
                    group_id: 2,
                }],
            );

            // Update routes with different members
            table.install_group_routes(
                2,
                1,
                vec![GroupRoutingTableEntry {
                    route_id: 10_000_112,
                    tree_id: 1,
                    next_hops: vec![2, 4],
                    src_node_id: 1,
                    group_id: 2,
                }],
            );

            // Old route should be removed
            let old_number = 10_000_111;
            assert!(table.paths.get(&old_number).is_none());

            // New route should be active
            let number = 10_000_112;
            assert_eq!(table.paths[&number].nodes, [2, 4]);

            let key = RouteKey::Multicast {
                src_node_id: 1,
                group_id: 2,
                tree_id: Some(1),
            };
            let route_ids = table.available_routes.get(&key).unwrap();
            assert_eq!(route_ids.len(), 1);
            assert_eq!(route_ids[0], number);
        }

        #[test]
        fn install_group_routes_with_empty_next_hops() {
            let config = make_config(1);
            let mut table = RoutingTable::new(config.clone());

            let group_ip = Ipv4Addr::new(239, 0, 0, 4);
            table.install_group_directory(vec![GroupDirectoryEntry {
                group_id: 4,
                group_ip,
            }]);

            // Install route with no members
            table.install_group_routes(
                4,
                1,
                vec![GroupRoutingTableEntry {
                    route_id: 10_000_113,
                    tree_id: 0,
                    next_hops: vec![],
                    src_node_id: 1,
                    group_id: 4,
                }],
            );

            let flow_id = make_flow_id(
                Ipv4Addr::new(10, 0, 0, 1),
                group_ip,
                6000,
                config.user_space_server_port,
            );

            let (_, hops) = table
                .choose_path(flow_id, None, None)
                .expect("an installed leaf has a path with no next hops");
            assert!(hops.is_empty());
        }

        #[test]
        fn install_group_routes_multiple_groups() {
            let config = make_config(1);
            let mut table = RoutingTable::new(config.clone());

            let group_ip_1 = Ipv4Addr::new(239, 0, 0, 10);
            let group_ip_2 = Ipv4Addr::new(239, 0, 0, 20);

            table.install_group_directory(vec![
                GroupDirectoryEntry {
                    group_id: 10,
                    group_ip: group_ip_1,
                },
                GroupDirectoryEntry {
                    group_id: 20,
                    group_ip: group_ip_2,
                },
            ]);

            // Install routes for group 10
            table.install_group_routes(
                10,
                1,
                vec![GroupRoutingTableEntry {
                    route_id: 10_000_114,
                    tree_id: 0,
                    next_hops: vec![2, 3],
                    src_node_id: 1,
                    group_id: 10,
                }],
            );

            // Install routes for group 20
            table.install_group_routes(
                20,
                1,
                vec![GroupRoutingTableEntry {
                    route_id: 10_000_115,
                    tree_id: 0,
                    next_hops: vec![4, 5],
                    src_node_id: 1,
                    group_id: 20,
                }],
            );

            // Verify both groups are independently routable
            let flow_1 = make_flow_id(
                Ipv4Addr::new(10, 0, 0, 1),
                group_ip_1,
                7000,
                config.user_space_server_port,
            );
            let flow_2 = make_flow_id(
                Ipv4Addr::new(10, 0, 0, 1),
                group_ip_2,
                7001,
                config.user_space_server_port,
            );

            let (_, hops_1) = table.choose_path(flow_1, None, None).unwrap();
            let (_, hops_2) = table.choose_path(flow_2, None, None).unwrap();

            assert_eq!(&hops_1[..], &[2, 3]);
            assert_eq!(&hops_2[..], &[4, 5]);
        }

        #[test]
        fn install_group_directory_replaces_existing() {
            let config = make_config(1);
            let mut table = RoutingTable::new(config);

            let group_ip_old = Ipv4Addr::new(239, 0, 0, 50);
            let group_ip_new = Ipv4Addr::new(239, 0, 0, 51);

            // Install initial directory
            table.install_group_directory(vec![GroupDirectoryEntry {
                group_id: 50,
                group_ip: group_ip_old,
            }]);

            assert_eq!(table.group_dir.get(&group_ip_old), Some(&50));

            // Replace with new directory
            table.install_group_directory(vec![GroupDirectoryEntry {
                group_id: 51,
                group_ip: group_ip_new,
            }]);

            // Old mapping should be gone
            assert_eq!(table.group_dir.get(&group_ip_old), None);
            // New mapping should be present
            assert_eq!(table.group_dir.get(&group_ip_new), Some(&51));
        }

        #[test]
        fn multicast_flow_without_group_directory_returns_error() {
            let config = make_config(1);
            let mut table = RoutingTable::new(config.clone());

            // No group directory installed

            let flow_id = make_flow_id(
                Ipv4Addr::new(10, 0, 0, 1),
                Ipv4Addr::new(239, 0, 0, 99), // Unknown multicast IP
                8000,
                config.user_space_server_port,
            );

            let result = table.choose_path(flow_id, None, None);
            assert!(
                matches!(result, Err(ref msg) if msg.contains("Unable to build route key")),
                "Expected error about missing route key, got {:?}",
                result
            );
        }

        #[test]
        fn multicast_route_key_uses_source_node_and_group_id() {
            let config = make_config(2);
            let mut table = RoutingTable::new(config.clone());

            let group_ip = Ipv4Addr::new(239, 1, 1, 1);
            table.install_group_directory(vec![GroupDirectoryEntry {
                group_id: 100,
                group_ip,
            }]);

            let flow_id = make_flow_id(
                Ipv4Addr::new(10, 0, 0, 1), // Node 1 as source
                group_ip,
                9000,
                config.user_space_server_port,
            );

            let key = table.key_for_flow(flow_id, None);

            assert_eq!(
                key,
                Some(RouteKey::Multicast {
                    src_node_id: 1,
                    group_id: 100,
                    tree_id: None
                })
            );
        }

        #[test]
        fn install_group_routes_multiple_routes_same_group() {
            let config = make_config(1);
            let mut table = RoutingTable::new(config.clone());

            let group_ip = Ipv4Addr::new(239, 2, 2, 2);
            table.install_group_directory(vec![GroupDirectoryEntry {
                group_id: 200,
                group_ip,
            }]);

            // Install multiple routes for the same (src, group) pair
            table.install_group_routes(
                200,
                1,
                vec![
                    GroupRoutingTableEntry {
                        route_id: 10_000_116,
                        tree_id: 1,
                        next_hops: vec![3],
                        src_node_id: 1,
                        group_id: 200,
                    },
                    GroupRoutingTableEntry {
                        route_id: 10_000_117,
                        tree_id: 2,
                        next_hops: vec![4],
                        src_node_id: 1,
                        group_id: 200,
                    },
                ],
            );

            let key = RouteKey::Multicast {
                src_node_id: 1,
                group_id: 200,
                tree_id: Some(1),
            };
            let route_ids = table.available_routes.get(&key).unwrap();
            assert_eq!(route_ids.len(), 1);
            let enc1 = 10_000_116;
            assert_eq!(route_ids[0], enc1);
            let key_tree_2 = RouteKey::Multicast {
                src_node_id: 1,
                group_id: 200,
                tree_id: Some(2),
            };
            let route_ids_tree_2 = table.available_routes.get(&key_tree_2).unwrap();
            assert_eq!(route_ids_tree_2.len(), 1);
            let enc2 = 10_000_117;
            assert_eq!(route_ids_tree_2[0], enc2);
        }

        #[test]
        fn multicast_and_unicast_routes_coexist() {
            let config = make_config(1);
            let mut table = RoutingTable::new(config.clone());

            // Install unicast route
            table.install_routes(vec![RoutingTableEntry {
                route_id: 5000,
                src_node_id: 1,
                dst_node_id: 2,
                next_hops: vec![7],
                forward_mode: RouteForwardingMode::Unicast,
            }]);

            // Install multicast route
            let group_ip = Ipv4Addr::new(239, 5, 5, 5);
            table.install_group_directory(vec![GroupDirectoryEntry {
                group_id: 500,
                group_ip,
            }]);

            table.install_group_routes(
                500,
                1,
                vec![GroupRoutingTableEntry {
                    route_id: 10_000_118,
                    tree_id: 0,
                    next_hops: vec![8, 9],
                    src_node_id: 1,
                    group_id: 500,
                }],
            );

            // Verify unicast flow
            let unicast_flow = make_flow_id(
                Ipv4Addr::new(10, 0, 0, 1),
                Ipv4Addr::new(10, 0, 0, 2),
                10000,
                config.user_space_server_port + 1,
            );
            let (_, unicast_hops) = table.choose_path(unicast_flow, None, None).unwrap();
            assert_eq!(&unicast_hops[..], &[7]);

            // Verify multicast flow
            let multicast_flow = make_flow_id(
                Ipv4Addr::new(10, 0, 0, 1),
                group_ip,
                10001,
                config.user_space_server_port,
            );
            let (_, multicast_hops) = table.choose_path(multicast_flow, None, None).unwrap();
            assert_eq!(&multicast_hops[..], &[8, 9]);
        }

        #[test]
        fn an_opening_picks_one_hop_from_a_multicast_tree() {
            let config = make_config(1);
            let mut table = RoutingTable::new(config.clone());

            let group_ip = Ipv4Addr::new(239, 9, 9, 9);
            table.install_group_directory(vec![GroupDirectoryEntry {
                group_id: 999,
                group_ip,
            }]);

            table.install_group_routes(
                999,
                1,
                vec![GroupRoutingTableEntry {
                    route_id: 10_000_119,
                    tree_id: 0,
                    next_hops: vec![10, 11, 12],
                    src_node_id: 1,
                    group_id: 999,
                }],
            );

            let flow_id = make_flow_id(
                Ipv4Addr::new(10, 0, 0, 1),
                group_ip,
                9999,
                config.user_space_server_port,
            );

            let (_, hop) = table.opening(flow_id, Envelope::Local, None).unwrap();

            // Should pick one of the three
            assert!([10, 11, 12].contains(&hop));
        }

        #[test]
        fn copy_next_hops_rejects_invalid_nodes() {
            let result = RouteHops {
                key: RouteKey::Unicast(1, 2),
                nodes: vec![1, 2, INVALID, 4],
                mode: RouteForwardingMode::Unicast,
            }
            .for_label(123, 1);

            assert!(result.is_err());
            assert!(result.unwrap_err().contains("Route 123 invalid"));
        }

        #[test]
        fn explicit_tree_uses_the_controller_number_for_every_flow() {
            let mut table = RoutingTable::new(make_config(1));
            let key = RouteKey::Multicast {
                src_node_id: 1,
                group_id: 200,
                tree_id: Some(3),
            };
            table.install_group_routes(
                200,
                1,
                vec![GroupRoutingTableEntry {
                    route_id: 10_000_009,
                    tree_id: 3,
                    src_node_id: 1,
                    group_id: 200,
                    next_hops: vec![42],
                }],
            );
            for flow in [1, 2] {
                assert_eq!(table.select_route_for_key(&key, flow), Some(10_000_009));
            }
        }

        #[test]
        fn max_relay_single_hop_uses_the_flow_label() {
            let mut table = RoutingTable::new(make_config(1));
            let mut route = unicast_route(1, vec![3, 4, 5]);
            route.forward_mode = RouteForwardingMode::Multicast;
            table.install_routes(vec![route]);
            for port in 4000..4032 {
                let flow = unicast_flow(port);
                let (header, hops) = table.choose_path(flow, None, None).unwrap();
                let expected = hops[(header.label % 3) as usize];
                assert_eq!(
                    table.opening(flow, Envelope::Local, None).unwrap().1,
                    expected
                );
            }
        }
    }
}
