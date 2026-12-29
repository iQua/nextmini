//! TBP source: the TBP controller and tree
//! oracle, plus the session task that drives the controller over the node's shared data edges.
//!
//! - `TreeSet::Family` (TBP-Family): the family trees travel in the manifest, so the controller's
//!   `Descriptor` actions are no-ops.
//! - `TreeSet::Generated` (TBP-Generated): the manifest advertises `n_max` tree
//!   slots and no trees; the controller generates trees over the full directed overlay and every
//!   `Descriptor` action becomes a `TreeDescriptor` pushed onto the barrier queue of each
//!   first-hop edge before the first symbol of that `(tree, generation)`.

// The controller and oracle keep their full ported API (seeded tree sets, snapshots, accessors
// used by their unit tests); the session layer uses only part of it.
#[allow(dead_code)]
pub(crate) mod arborescence;
#[allow(dead_code)]
pub(crate) mod controller;
#[cfg(test)]
mod oracle_fixtures;
mod session;
#[cfg(test)]
mod tests;

use std::borrow::Cow;
use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use ahash::AHashMap;

use nextmini_messages::lossless_session::{
    LosslessSessionFecMode, LosslessSessionManifest, LosslessSessionMode, LosslessSessionTbpExt,
    TbpTreeEdges, TbpTreeMode,
};

use crate::node::NodeId;
use crate::node::config::{self, LosslessConfig};
use crate::node::session::fast_path::{MAX_TBP_TREE_SLOTS, TbpNodeServices};
use crate::node::session::plan::BlockPlan;
use crate::node::session::runtime::TbpSenderSpec;

use self::controller::{TbpController, TbpTopology, TreeSet, Workload};

pub(crate) use self::session::run;

/// Everything a TBP sender session needs beyond the ordinary [`SenderConfig`]
/// (`crate::node::session::runtime::SenderConfig`).
pub(crate) struct TbpSenderSetup {
    pub(crate) services: TbpNodeServices,
    pub(crate) plan: TbpSessionPlan,
    pub(crate) blocks: BlockPlan,
    /// The session's controller, built (and validated) once at preflight and moved into the
    /// session task.
    pub(crate) controller: TbpController,
    /// A peer silent this long aborts the session (`tbp.peer_stall_timeout_ms`).
    pub(crate) peer_stall_timeout: std::time::Duration,
    pub(crate) stats: Arc<TbpSenderStats>,
}

impl std::fmt::Debug for TbpSenderSetup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TbpSenderSetup")
            .field("services", &self.services)
            .field("plan", &self.plan)
            .field("tree_count", &self.controller.tree_count())
            .field(
                "fifo_cap_symbols",
                &self.controller.params().fifo_cap_symbols,
            )
            .field("peer_stall_timeout", &self.peer_stall_timeout)
            .finish_non_exhaustive()
    }
}

/// Counters of one TBP sender session (exported for tests and the summary log).
#[derive(Debug, Default)]
pub(crate) struct TbpSenderStats {
    /// Event-loop iterations after the startup quorum (each one runs the controller once).
    pub(crate) loop_iterations: AtomicU64,
    pub(crate) manifests_sent: AtomicU64,
    pub(crate) reports_received: AtomicU64,
    /// Reports the controller ignored (stale or duplicate `report_seq`).
    pub(crate) reports_ignored: AtomicU64,
    pub(crate) symbols_assigned: AtomicU64,
    pub(crate) repair_symbols: AtomicU64,
    pub(crate) frames_pushed: AtomicU64,
    pub(crate) cap_hits: AtomicU64,
    pub(crate) below_cap_wakeups: AtomicU64,
    /// Late-binding wake-ups (a source edge's user-space queue fell below the source cap).
    pub(crate) low_water_wakeups: AtomicU64,
    /// Late binding: low-water waits armed on full first-hop queues (each wait ends in a
    /// wakeup, which may be counted under another cause when it coincides with one).
    pub(crate) low_water_armed: AtomicU64,
    pub(crate) encoder_builds: AtomicU64,
    pub(crate) source_done_sent: AtomicU64,
    pub(crate) rounds: AtomicU64,
    pub(crate) control_send_errors: AtomicU64,
    /// Final controller summary: extra symbols sent, the end-game limit (in-flight count at the
    /// sweep), and forced repair symbols requested by `Need` deficits.
    pub(crate) extras: AtomicU64,
    pub(crate) extra_limit: AtomicU64,
    pub(crate) extras_requested: AtomicU64,
    /// TBP-Generated: `TreeDescriptor` frames announced (one per tree activation; each is
    /// pushed onto every first-hop edge of its tree).
    pub(crate) descriptors_sent: AtomicU64,
    /// TBP-Generated controller counters (kept current while the session runs).
    pub(crate) trees_added: AtomicU64,
    pub(crate) trees_retired: AtomicU64,
    pub(crate) trees_replaced: AtomicU64,
    /// Retired slots reused for a new edge set under a new generation.
    pub(crate) slots_recycled: AtomicU64,
    /// Highest slot generation announced.
    pub(crate) max_generation: AtomicU64,
    /// Final `(tree id, S_k)` of every slot that sent symbols (set when the session ends).
    pub(crate) per_tree_sent: std::sync::Mutex<Vec<(u16, u64)>>,
}

/// Node-id level description of one TBP session, validated at preflight.
///
/// Controller indices are dense: node index = position in `overlay`, edge index = position in
/// `edges`, tree slot = position in `slot_ids` (Family: the sorted family tree ids; Generated:
/// `0..n_max`, so a slot's wire tree id is its index).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TbpSessionPlan {
    pub(crate) source: NodeId,
    /// Overlay node ids, sorted and unique (directed-edge endpoints, the source, receivers).
    pub(crate) overlay: Vec<NodeId>,
    /// Receiver node ids, sorted and unique.
    pub(crate) receivers: Vec<NodeId>,
    /// Directed edges `(src, dst)` in edge-index order: the requested edges (first occurrence
    /// wins), then family tree edges that were not requested.
    pub(crate) edges: Vec<(NodeId, NodeId)>,
    /// Family trees `(wire tree id, edge indices)`, sorted by tree id (empty when Generated).
    pub(crate) trees: Vec<(u16, Vec<usize>)>,
    /// Family or Generated.
    pub(crate) tree_mode: TbpTreeMode,
    /// Wire tree id of every controller slot.
    pub(crate) slot_ids: Vec<u16>,
}

impl TbpSessionPlan {
    /// Build and validate the plan for a source at `source`.
    pub(crate) fn new(
        source: NodeId,
        receiver_ids: &[NodeId],
        spec: &TbpSenderSpec,
    ) -> Result<Self, String> {
        let receivers = Self::sorted_receivers(source, receiver_ids)?;
        if spec.family_trees.is_empty() {
            return Err("TBP-Family needs at least one family tree".into());
        }

        let mut edges: Vec<(NodeId, NodeId)> = Vec::new();
        let mut edge_index: AHashMap<(NodeId, NodeId), usize> = AHashMap::new();
        let mut add_edge = |edge: (NodeId, NodeId)| -> Result<usize, String> {
            if edge.0 == edge.1 {
                return Err(format!("self-loop edge {edge:?}"));
            }
            if let Some(&e) = edge_index.get(&edge) {
                return Ok(e);
            }
            edges.push(edge);
            edge_index.insert(edge, edges.len() - 1);
            Ok(edges.len() - 1)
        };
        for &edge in &spec.directed_edges {
            add_edge(edge)?;
        }
        let mut family = spec.family_trees.clone();
        family.sort_by_key(|(tree_id, _)| *tree_id);
        if family.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err("family tree ids must be unique".into());
        }
        let mut trees = Vec::with_capacity(family.len());
        for (tree_id, tree_edges) in &family {
            if tree_edges.is_empty() {
                return Err(format!("family tree {tree_id} has no edges"));
            }
            let mut indices = Vec::with_capacity(tree_edges.len());
            for &edge in tree_edges {
                indices.push(add_edge(edge)?);
            }
            indices.sort_unstable();
            indices.dedup();
            trees.push((*tree_id, indices));
        }

        let slot_ids = trees.iter().map(|(tree_id, _)| *tree_id).collect();
        Self::assemble(
            source,
            receivers,
            edges,
            trees,
            TbpTreeMode::Family,
            slot_ids,
        )
    }

    /// Build and validate a TBP-Generated plan: trees are generated over every requested
    /// directed edge (family trees in the spec are ignored) and `n_max` slots are advertised.
    pub(crate) fn generated(
        source: NodeId,
        receiver_ids: &[NodeId],
        spec: &TbpSenderSpec,
        n_max: usize,
    ) -> Result<Self, String> {
        let receivers = Self::sorted_receivers(source, receiver_ids)?;
        if spec.directed_edges.is_empty() {
            return Err(
                "TBP-Generated needs the full directed overlay (tbp.directed_edges is empty)"
                    .into(),
            );
        }
        if n_max == 0 || n_max > MAX_TBP_TREE_SLOTS {
            return Err(format!(
                "TBP-Generated needs 1 <= n_max <= {MAX_TBP_TREE_SLOTS} tree slots, got {n_max}"
            ));
        }
        let mut edges: Vec<(NodeId, NodeId)> = Vec::with_capacity(spec.directed_edges.len());
        for &edge in &spec.directed_edges {
            if edge.0 == edge.1 {
                return Err(format!("self-loop edge {edge:?}"));
            }
            if !edges.contains(&edge) {
                edges.push(edge);
            }
        }
        let slot_ids = (0..n_max as u16).collect();
        Self::assemble(
            source,
            receivers,
            edges,
            Vec::new(),
            TbpTreeMode::Generated,
            slot_ids,
        )
    }

    fn sorted_receivers(source: NodeId, receiver_ids: &[NodeId]) -> Result<Vec<NodeId>, String> {
        let receivers: Vec<NodeId> = receiver_ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if receivers.is_empty() {
            return Err("a TBP session needs at least one receiver".into());
        }
        if receivers.contains(&source) {
            return Err(format!("the source node {source} cannot be a receiver"));
        }
        Ok(receivers)
    }

    fn assemble(
        source: NodeId,
        receivers: Vec<NodeId>,
        edges: Vec<(NodeId, NodeId)>,
        trees: Vec<(u16, Vec<usize>)>,
        tree_mode: TbpTreeMode,
        slot_ids: Vec<u16>,
    ) -> Result<Self, String> {
        let mut overlay: BTreeSet<NodeId> = receivers.iter().copied().collect();
        overlay.insert(source);
        for &(u, v) in &edges {
            overlay.insert(u);
            overlay.insert(v);
        }
        if let Some(node) = overlay.iter().find(|node| u32::try_from(**node).is_err()) {
            return Err(format!("node id {node} does not fit the wire format"));
        }
        let plan = Self {
            source,
            overlay: overlay.into_iter().collect(),
            receivers,
            edges,
            trees,
            tree_mode,
            slot_ids,
        };
        plan.topology().validate()?;
        Ok(plan)
    }

    pub(crate) fn is_generated(&self) -> bool {
        self.tree_mode == TbpTreeMode::Generated
    }

    /// Dense controller index of `node`.
    pub(crate) fn node_index(&self, node: NodeId) -> Option<usize> {
        self.overlay.binary_search(&node).ok()
    }

    /// The controller topology (indices instead of node ids).
    pub(crate) fn topology(&self) -> TbpTopology {
        let index = |node: NodeId| {
            self.node_index(node)
                .expect("plan nodes are in the overlay")
        };
        TbpTopology {
            nodes: self.overlay.len(),
            source: index(self.source),
            receivers: self.receivers.iter().map(|&r| index(r)).collect(),
            edges: self
                .edges
                .iter()
                .map(|&(u, v)| (index(u), index(v)))
                .collect(),
            trees: self.trees.iter().map(|(_, edges)| edges.clone()).collect(),
        }
    }

    /// Sorted wire tree ids (controller slot order): the manifest's FEC `tree_ids`.
    pub(crate) fn tree_ids(&self) -> Vec<u16> {
        self.slot_ids.clone()
    }

    /// The manifest's TBP extension.
    pub(crate) fn manifest_ext(&self) -> LosslessSessionTbpExt {
        let wire = |node: NodeId| node as u32;
        LosslessSessionTbpExt {
            tree_mode: self.tree_mode,
            overlay_node_ids: self.overlay.iter().map(|&n| wire(n)).collect(),
            receiver_ids: self.receivers.iter().map(|&n| wire(n)).collect(),
            directed_edges: self
                .edges
                .iter()
                .map(|&(u, v)| (wire(u), wire(v)))
                .collect(),
            family_trees: self
                .trees
                .iter()
                .map(|(tree_id, edges)| TbpTreeEdges {
                    tree_id: *tree_id,
                    edges: edges
                        .iter()
                        .map(|&e| (wire(self.edges[e].0), wire(self.edges[e].1)))
                        .collect(),
                })
                .collect(),
        }
    }

    /// Overlay nodes other than the source (the startup quorum and control fan-out).
    pub(crate) fn peers(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.overlay
            .iter()
            .copied()
            .filter(move |&node| node != self.source)
    }
}

/// The controller parameters for the configured TBP parameters and the edge transports' FIFO
/// cap (`tbp.fifo_cap_symbols`, the same cap `push_tbp_symbol` reports against).
///
/// Both structs are destructured / built exhaustively, so a field added to either one fails to
/// compile here instead of silently keeping a default.
pub(crate) fn controller_params(
    p: &config::LosslessTbpParams,
    fifo_cap_symbols: u64,
) -> controller::Params {
    let config::LosslessTbpParams {
        v,
        v_bytes,
        gamma,
        gamma_up,
        beta,
        theta_lo,
        beta_once,
        gain_share,
        gain_depth,
        gain_cong,
        gain_depth_up,
        w_init,
        w_max,
        rtt_init_s,
        report_period_s,
        report_m,
        report_min_s,
        gen_period_s,
        m_gen,
        pend_fraction,
        pend_s,
        eps_h,
        eps_d,
        theta_add,
        idle_s,
        n_max,
        replace_at_cap,
        taper,
        taper_n,
        v_min,
        end_game,
        inbound_backlog,
        dispatch,
        static_weights,
        static_window_symbols,
        price_path,
        source_cap_symbols,
        virtual_queues,
        eps_s,
        path_admission,
        spt_oracle,
        fast_edmonds,
        pend_per_path,
        rtt_age_bound,
        sweep_polish,
        price_delay,
        straggle_frac,
        straggle_lag,
        straggle_catch,
        eg_trees,
        eg_recover,
        eg_rate_hold,
        eg_batch,
        eg_refresh_s,
        eg_rate_tau_s,
        eg_decode,
    } = p.clone();
    controller::Params {
        v,
        v_bytes,
        gamma,
        gamma_up,
        beta,
        theta_lo,
        beta_once,
        gain_share,
        gain_depth,
        gain_cong,
        gain_depth_up,
        w_init,
        w_max,
        rtt_init_s,
        report_period_s,
        report_m,
        report_min_s,
        gen_period_s,
        m_gen,
        pend_fraction,
        pend_s,
        eps_h,
        eps_d,
        theta_add,
        idle_s,
        n_max,
        replace_at_cap,
        taper,
        taper_n,
        v_min,
        end_game,
        fifo_cap_symbols,
        inbound_backlog,
        dispatch,
        static_weights,
        static_window_symbols,
        price_path,
        source_cap_symbols,
        virtual_queues,
        eps_s,
        path_admission,
        spt_oracle,
        fast_edmonds,
        pend_per_path,
        rtt_age_bound,
        sweep_polish,
        price_delay,
        straggle_frac,
        straggle_lag,
        straggle_catch,
        eg_trees,
        eg_recover,
        eg_rate_hold,
        eg_batch,
        eg_refresh_s,
        eg_rate_tau_s,
        eg_decode,
    }
}

/// Build the controller of a TBP session (`TreeSet::Family` or `TreeSet::Generated`).
pub(crate) fn build_controller(
    plan: &TbpSessionPlan,
    params: &config::LosslessTbpParams,
    fifo_cap_symbols: u64,
    total_blocks: u64,
    symbols_per_block: u32,
    symbol_size: usize,
) -> Result<TbpController, String> {
    // Every block, the short last one included, is padded to K source symbols.
    let source_symbols = total_blocks
        .checked_mul(u64::from(symbols_per_block))
        .ok_or("source symbol count overflows u64")?;
    let symbol_bytes = u32::try_from(symbol_size).map_err(|_| "symbol size exceeds u32")?;
    let set = if plan.is_generated() {
        TreeSet::Generated
    } else {
        TreeSet::Family
    };
    let mut ctl_params = controller_params(params, fifo_cap_symbols);
    if params.dispatch.is_static() && plan.is_generated() {
        return Err(format!(
            "dispatch {:?} is a static baseline over the planner's trees and needs TBP-Family",
            params.dispatch
        ));
    }
    // the configured weights are indexed by family tree id; the controller's by slot
    ctl_params.static_weights = match params.dispatch {
        config::TbpDispatch::StaticWeighted => plan
            .slot_ids
            .iter()
            .map(|&tree_id| {
                params
                    .static_weights
                    .get(usize::from(tree_id))
                    .copied()
                    .ok_or_else(|| {
                        format!("static_weights has no weight for family tree {tree_id}")
                    })
            })
            .collect::<Result<_, _>>()?,
        _ => Vec::new(),
    };
    let ctl = TbpController::new(
        &plan.topology(),
        ctl_params,
        set,
        Workload::Object { source_symbols },
        symbols_per_block,
        symbol_bytes,
    )?;
    if plan.is_generated() {
        // some tree must span every receiver, or the first generator call would fail mid-session
        let probe = vec![params.eps_h.max(0.0); plan.edges.len()];
        ctl.oracle().price(&probe, params.eps_d).map_err(|err| {
            format!("no tree over the directed overlay spans every receiver: {err}")
        })?;
    }
    Ok(ctl)
}

/// TBP-Family spec actually used for a request. With family trees it is the request itself.
/// Without any (no `trees` given and none installed for the group), a single-receiver session
/// runs over the shortest directed path `source -> receiver` (BFS over the spec's directed
/// edges) as a one-tree family whose overlay is that path only, so unrelated overlay nodes are
/// not enrolled in the session's startup quorum; several receivers need explicit trees.
pub(crate) fn resolve_family_spec<'a>(
    source: NodeId,
    receiver_ids: &[NodeId],
    spec: &'a TbpSenderSpec,
) -> Result<Cow<'a, TbpSenderSpec>, String> {
    if !spec.family_trees.is_empty() {
        return Ok(Cow::Borrowed(spec));
    }
    let receivers: BTreeSet<NodeId> = receiver_ids.iter().copied().collect();
    let [receiver] = receivers.into_iter().collect::<Vec<_>>()[..] else {
        return Err(format!(
            "TBP-Family needs family trees for {} receivers: pass trees= or install group \
             routes (set_group_routes_multi, then wait_for_group_routes) first",
            receiver_ids.len()
        ));
    };
    let path = shortest_directed_path(source, receiver, &spec.directed_edges).ok_or_else(|| {
        format!(
            "TBP-Family has no family trees and no directed path from {source} to the single \
             receiver {receiver} over {} directed edges",
            spec.directed_edges.len()
        )
    })?;
    Ok(Cow::Owned(TbpSenderSpec {
        directed_edges: path.clone(),
        family_trees: vec![(0, path)],
    }))
}

/// Edges of a shortest (fewest hops) directed path `from -> to` (BFS; ties broken by edge
/// order).
fn shortest_directed_path(
    from: NodeId,
    to: NodeId,
    edges: &[(NodeId, NodeId)],
) -> Option<Vec<(NodeId, NodeId)>> {
    if from == to {
        return None;
    }
    let mut parent: AHashMap<NodeId, NodeId> = AHashMap::new();
    let mut queue = VecDeque::from([from]);
    while let Some(node) = queue.pop_front() {
        for &(u, v) in edges {
            if u != node || v == from || parent.contains_key(&v) {
                continue;
            }
            parent.insert(v, u);
            if v == to {
                let mut path = vec![(u, v)];
                let mut head = u;
                while head != from {
                    let up = parent[&head];
                    path.push((up, head));
                    head = up;
                }
                path.reverse();
                return Some(path);
            }
            queue.push_back(v);
        }
    }
    None
}

/// Preflight of a TBP sender: validate the request, build the TBP manifest and the session
/// setup. Errors are human-readable reasons for `PreflightError::Tbp`.
pub(crate) fn prepare_sender(
    config: &LosslessConfig,
    services: TbpNodeServices,
    spec: Option<&TbpSenderSpec>,
    receiver_ids: &[NodeId],
    block_size: u32,
    plan: BlockPlan,
    total_bytes: u64,
) -> Result<(LosslessSessionManifest, TbpSenderSetup), String> {
    if config.session_mode.is_cloudcast() {
        return Err("TBP cannot run in cloudcast session mode".into());
    }
    let Some(spec) = spec else {
        return Err(
            "TBP is enabled but the sender request carries no TBP spec (directed edges and \
             family trees)"
                .into(),
        );
    };
    if total_bytes == 0 {
        return Err("a TBP session needs a non-empty object".into());
    }
    let symbols_per_block = config.fec_default_symbols_per_block;
    let geometry = plan
        .symbol_geometry(symbols_per_block)
        .map_err(|err| format!("invalid TBP symbol geometry: {err}"))?;
    let session_plan = match config.tbp.tree_mode {
        config::TbpTreeMode::Family => {
            let spec = resolve_family_spec(services.local_node_id, receiver_ids, spec)?;
            TbpSessionPlan::new(services.local_node_id, receiver_ids, &spec)?
        }
        config::TbpTreeMode::Generated => TbpSessionPlan::generated(
            services.local_node_id,
            receiver_ids,
            spec,
            config.tbp.params.n_max,
        )?,
    };
    let manifest = LosslessSessionManifest {
        block_size,
        total_bytes,
        total_blocks: plan.total_blocks(),
        mode: LosslessSessionMode::Fec(LosslessSessionFecMode::new_raptorq(
            symbols_per_block,
            session_plan.tree_ids(),
        )),
        tbp: Some(session_plan.manifest_ext()),
    };
    // Includes the check that the manifest fits one frame.
    manifest
        .validate()
        .map_err(|err| format!("TBP manifest is invalid: {err:?}"))?;
    let controller = build_controller(
        &session_plan,
        &config.tbp.params,
        config.tbp.fifo_cap_symbols,
        plan.total_blocks(),
        symbols_per_block,
        geometry.symbol_size(),
    )?;
    Ok((
        manifest,
        TbpSenderSetup {
            services,
            plan: session_plan,
            blocks: plan,
            controller,
            peer_stall_timeout: std::time::Duration::from_millis(config.tbp.peer_stall_timeout_ms),
            stats: Arc::new(TbpSenderStats::default()),
        },
    ))
}

/// Sender statistics by session id, so end-to-end tests can inspect a session the runtime owns.
#[cfg(test)]
pub(crate) mod test_stats {
    use std::sync::{Arc, LazyLock, Mutex};

    use ahash::AHashMap;

    use super::TbpSenderStats;
    use crate::node::session::api::SessionId;

    static STATS: LazyLock<Mutex<AHashMap<SessionId, Arc<TbpSenderStats>>>> =
        LazyLock::new(Default::default);

    pub(crate) fn register(session_id: SessionId, stats: &Arc<TbpSenderStats>) {
        STATS
            .lock()
            .expect("sender stats registry")
            .insert(session_id, Arc::clone(stats));
    }

    pub(crate) fn take(session_id: SessionId) -> Option<Arc<TbpSenderStats>> {
        STATS
            .lock()
            .expect("sender stats registry")
            .remove(&session_id)
    }
}
