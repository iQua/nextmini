//! Exact tree pricing for TBP's tree generation: the least-cost multicast tree from the
//! source to every receiver of a directed overlay, under per-edge prices plus a
//! receiver-depth penalty `eps_d * sum_{d in R} depth_T(d)`.
//!
//! Two engines, chosen by the receiver count:
//! * `|R| <= dw_max_receivers` (default 12, at most 20): a Dreyfus-Wagner
//!   subset DP with back-pointers, then a shortest-hop spanning arborescence of the DP's
//!   edge union, then pruning. Same arithmetic and the same tie-breaking as the reference
//!   oracle, so answers match it bit for bit.
//! * `|R| > dw_max_receivers`: every subset S of the K reachable non-receiver relays
//!   (K <= 10), an exact Chu-Liu/Edmonds minimum spanning arborescence of
//!   `G[{s} + R + S]` under the surrogate cost `c(u->v) = costs[e] + eps_d * hops_G(s, u)`,
//!   non-receiver leaves pruned, scored by the true objective; the best is returned.
//!   With `eps_d = 0` this is exact; with `eps_d > 0` the depth term is approximated
//!   when choosing each subset's tree (the reported cost is always the true one).
//!
//! A third engine, `price_spt`, returns the shortest-path tree instead: it minimises every
//! root-to-receiver path rather than the edge sum, at any size, in O(|E| log |V|).
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};

/// Largest receiver count the Dreyfus-Wagner engine accepts (as the reference).
pub const DW_HARD_MAX_RECEIVERS: usize = 20;
/// Default receiver count up to which the Dreyfus-Wagner engine is used.
pub const DW_DEFAULT_MAX_RECEIVERS: usize = 12;
/// Largest number of non-receiver relays the subset enumeration accepts.
pub const CLE_MAX_RELAYS: usize = 10;

/// A priced tree: sorted edge indices, true cost, and the sum of receiver depths.
#[derive(Clone, Debug, PartialEq)]
pub struct Answer {
    pub edges: Vec<usize>,
    pub cost: f64,
    pub depth_sum: usize,
}

#[derive(Clone, Copy)]
enum Back {
    None,
    Terminal,
    Split(u32),
    Edge(u32),
}

/// A directed topology and the pricing engines over it.
#[derive(Clone, Debug)]
pub struct TreeOracle {
    nodes: usize,
    source: usize,
    receivers: Vec<usize>,
    edges: Vec<(usize, usize)>,
    is_receiver: Vec<bool>,
    /// Incoming edge indices of each node, ascending.
    in_edges: Vec<Vec<usize>>,
    /// Outgoing edge indices of each node, ascending.
    out_edges: Vec<Vec<usize>>,
    /// Receiver count up to which `price` uses the Dreyfus-Wagner engine.
    dw_max_receivers: usize,
    /// Subset engine: also start from two more trees and improve each by local search
    /// on the true objective (never worse than the plain CLE + hop-surrogate tree).
    cle_polish: bool,
    /// Local search on a tree without relays by sweeps with incremental bookkeeping
    /// (`polish_sweep`) instead of one move per rebuild (`polish`).
    sweep_polish: bool,
    /// Subset engine: minimum arborescences by `edmonds_fast`, O(|arcs| log n), instead of
    /// the contraction recursion `edmonds`, O(n |arcs|). Both are exact; they can differ
    /// only in which of several optimal arborescences they return.
    fast_edmonds: bool,
}

impl TreeOracle {
    /// `edges[e] = (from, to)`; parallel edges are allowed. Every node index must be
    /// below `nodes`. `sweep_polish` and `fast_edmonds` select the faster variants of the
    /// local search and of the minimum arborescence.
    pub fn new(
        nodes: usize,
        source: usize,
        receivers: Vec<usize>,
        edges: Vec<(usize, usize)>,
        sweep_polish: bool,
        fast_edmonds: bool,
    ) -> Result<Self, String> {
        if source >= nodes {
            return Err("oracle source out of range".into());
        }
        let mut is_receiver = vec![false; nodes];
        for &r in &receivers {
            if r >= nodes {
                return Err("oracle receiver out of range".into());
            }
            is_receiver[r] = true;
        }
        let mut in_edges = vec![vec![]; nodes];
        let mut out_edges = vec![vec![]; nodes];
        for (e, &(u, v)) in edges.iter().enumerate() {
            if u >= nodes || v >= nodes {
                return Err(format!("oracle edge {e} out of range"));
            }
            out_edges[u].push(e);
            in_edges[v].push(e);
        }
        Ok(Self {
            nodes,
            source,
            receivers,
            edges,
            is_receiver,
            in_edges,
            out_edges,
            dw_max_receivers: DW_DEFAULT_MAX_RECEIVERS,
            sweep_polish,
            cle_polish: true,
            fast_edmonds,
        })
    }

    pub fn nodes(&self) -> usize {
        self.nodes
    }
    pub fn source(&self) -> usize {
        self.source
    }
    pub fn receivers(&self) -> &[usize] {
        &self.receivers
    }
    pub fn edges(&self) -> &[(usize, usize)] {
        &self.edges
    }
    pub fn dw_max_receivers(&self) -> usize {
        self.dw_max_receivers
    }
    /// Receiver count up to which the Dreyfus-Wagner engine is used (clamped to 20).
    pub fn set_dw_max_receivers(&mut self, n: usize) {
        self.dw_max_receivers = n.min(DW_HARD_MAX_RECEIVERS);
    }
    pub fn cle_polish(&self) -> bool {
        self.cle_polish
    }
    /// `false` gives the plain subset engine: per subset only the CLE tree under the
    /// hop surrogate (default `true`).
    pub fn set_cle_polish(&mut self, on: bool) {
        self.cle_polish = on;
    }
    /// A minimum spanning arborescence by the engine `fast_edmonds` selects.
    fn msa(&self, n: usize, root: usize, arcs: &[(usize, usize, f64)]) -> Option<Vec<usize>> {
        if self.fast_edmonds {
            edmonds_fast(n, root, arcs)
        } else {
            edmonds(n, root, arcs)
        }
    }
    /// Whether the receivers are priced by the Dreyfus-Wagner engine.
    pub fn uses_dw(&self) -> bool {
        self.receivers.len() <= self.dw_max_receivers
    }

    /// Unweighted hop count from the source in the full graph (`usize::MAX` if
    /// unreachable).
    pub fn hops_from_source(&self) -> Vec<usize> {
        let mut dist = vec![usize::MAX; self.nodes];
        dist[self.source] = 0;
        let mut todo = VecDeque::from([self.source]);
        while let Some(u) = todo.pop_front() {
            for &e in &self.out_edges[u] {
                let v = self.edges[e].1;
                if dist[v] == usize::MAX {
                    dist[v] = dist[u] + 1;
                    todo.push_back(v);
                }
            }
        }
        dist
    }

    /// The reachable non-source non-receiver nodes, ascending.
    pub fn relays(&self) -> Vec<usize> {
        let hops = self.hops_from_source();
        (0..self.nodes)
            .filter(|&v| v != self.source && !self.is_receiver[v] && hops[v] != usize::MAX)
            .collect()
    }

    /// Whether `price` can run on this topology at all (receiver and relay limits).
    pub fn check_supported(&self) -> Result<(), String> {
        if self.uses_dw() {
            return Ok(());
        }
        let k = self.relays().len();
        if k > CLE_MAX_RELAYS {
            return Err(format!(
                "tree pricing supports at most {CLE_MAX_RELAYS} relays with more than {} receivers (found {k})",
                self.dw_max_receivers
            ));
        }
        Ok(())
    }

    /// The least-cost tree under `costs` (one per edge, finite, nonnegative) and the
    /// depth penalty `eps_d` per receiver hop.
    pub fn price(&self, costs: &[f64], eps_d: f64) -> Result<Answer, String> {
        if self.uses_dw() {
            self.price_dw(costs, eps_d)
        } else {
            self.price_cle(costs, eps_d)
        }
    }

    /// The shortest-path tree: every receiver on its least-cost path from the source, where
    /// a path costs the sum of `costs` over its edges plus `hop` per edge (ties: fewer
    /// hops, then the lower edge index), non-receiver leaves pruned. Over all trees it
    /// minimises every root-to-receiver path at once, so also the costliest one (the path
    /// price) and the sum over receivers of their path costs. Any number of receivers and
    /// relays, O(|E| log |V|). The reported cost is the usual objective (edge sum plus
    /// `hop` per receiver hop), which this engine does not minimise.
    pub fn price_spt(&self, costs: &[f64], hop: f64) -> Result<Answer, String> {
        if costs.len() != self.edges.len()
            || costs.iter().any(|x| !x.is_finite() || *x < 0.0)
            || !hop.is_finite()
            || hop < 0.0
        {
            return Err("oracle requires nonnegative finite prices".into());
        }
        let n = self.nodes;
        let mut dist = vec![f64::INFINITY; n];
        let mut hops = vec![usize::MAX; n];
        let mut parent: Vec<Option<usize>> = vec![None; n];
        let mut done = vec![false; n];
        dist[self.source] = 0.0;
        hops[self.source] = 0;
        // Distances are finite and nonnegative, so their bit patterns order like them.
        let mut heap = BinaryHeap::from([Reverse((0u64, 0usize, self.source))]);
        while let Some(Reverse((_, _, u))) = heap.pop() {
            if done[u] {
                continue;
            }
            done[u] = true;
            for &e in &self.out_edges[u] {
                let v = self.edges[e].1;
                if done[v] {
                    continue;
                }
                let (d, h) = (dist[u] + costs[e] + hop, hops[u] + 1);
                let better = d < dist[v]
                    || (d == dist[v]
                        && (h < hops[v] || (h == hops[v] && parent[v].is_some_and(|p| e < p))));
                if better {
                    dist[v] = d;
                    hops[v] = h;
                    parent[v] = Some(e);
                    heap.push(Reverse((d.to_bits(), h, v)));
                }
            }
        }
        if self.receivers.iter().any(|&r| parent[r].is_none()) {
            return Err("receivers unreachable".into());
        }
        self.prune(&mut parent);
        self.answer(&parent, costs, hop)
    }

    /// The Dreyfus-Wagner engine, forced.
    pub fn price_dw(&self, costs: &[f64], depth: f64) -> Result<Answer, String> {
        if costs.len() != self.edges.len()
            || costs.iter().any(|x| !x.is_finite() || *x < 0.0)
            || !depth.is_finite()
            || depth < 0.0
            || self.receivers.len() > DW_HARD_MAX_RECEIVERS
        {
            return Err("oracle requires nonnegative finite prices and <=20 receivers".into());
        }
        let n = self.nodes;
        let masks = 1usize << self.receivers.len();
        let mut dp = vec![f64::INFINITY; masks * n];
        let mut back = vec![Back::None; masks * n];
        for (i, &r) in self.receivers.iter().enumerate() {
            dp[(1 << i) * n + r] = 0.0;
            back[(1 << i) * n + r] = Back::Terminal;
        }
        let mut settled = vec![false; n];
        for mask in 1..masks {
            let base = mask * n;
            let mut a = (mask - 1) & mask;
            while a > 0 {
                let b = mask ^ a;
                if a < b {
                    for v in 0..n {
                        let c = dp[a * n + v] + dp[b * n + v];
                        if c < dp[base + v] {
                            dp[base + v] = c;
                            back[base + v] = Back::Split(a as u32);
                        }
                    }
                }
                a = (a - 1) & mask;
            }
            // Multi-source reverse Dijkstra: shared prefix pays edge cost once,
            // and one depth unit for each terminal in this subset.
            settled.iter_mut().for_each(|s| *s = false);
            let terminals = mask.count_ones() as f64;
            for _ in 0..n {
                let v = (0..n)
                    .filter(|&v| !settled[v])
                    .min_by(|&a, &b| dp[base + a].total_cmp(&dp[base + b]))
                    .unwrap();
                if !dp[base + v].is_finite() {
                    break;
                }
                settled[v] = true;
                // Ascending edge index, as the reference's scan of all edges.
                for &e in &self.in_edges[v] {
                    let u = self.edges[e].0;
                    if !settled[u] {
                        let c = dp[base + v] + costs[e] + depth * terminals;
                        if c < dp[base + u] {
                            dp[base + u] = c;
                            back[base + u] = Back::Edge(e as u32);
                        }
                    }
                }
            }
        }
        let optimum = dp[(masks - 1) * n + self.source];
        if !optimum.is_finite() {
            return Err("receivers unreachable".into());
        }
        let mut union = vec![false; self.edges.len()];
        let mut stack = vec![(masks - 1, self.source)];
        while let Some((mask, v)) = stack.pop() {
            match back[mask * n + v] {
                Back::Terminal => {}
                Back::Split(a) => {
                    let a = a as usize;
                    stack.push((a, v));
                    stack.push((mask ^ a, v));
                }
                Back::Edge(e) => {
                    let e = e as usize;
                    union[e] = true;
                    stack.push((mask, self.edges[e].1));
                }
                Back::None => return Err("missing oracle backpointer".into()),
            }
        }
        // A shortest-hop spanning arborescence of the union never increases any
        // receiver depth or edge cost. Prune every nonterminal leaf afterward.
        let mut dist = vec![usize::MAX; n];
        let mut parent = vec![None; n];
        dist[self.source] = 0;
        let mut todo = VecDeque::from([self.source]);
        while let Some(u) = todo.pop_front() {
            for &e in &self.out_edges[u] {
                let b = self.edges[e].1;
                if union[e] && dist[b] == usize::MAX {
                    dist[b] = dist[u] + 1;
                    parent[b] = Some(e);
                    todo.push_back(b);
                }
            }
        }
        let mut keep = vec![false; self.edges.len()];
        let mut depth_sum = 0;
        for &r in &self.receivers {
            if dist[r] == usize::MAX {
                return Err("oracle reconstruction disconnected".into());
            }
            depth_sum += dist[r];
            let mut v = r;
            while v != self.source {
                let e = parent[v].unwrap();
                keep[e] = true;
                v = self.edges[e].0;
            }
        }
        let edges: Vec<_> = (0..keep.len()).filter(|&e| keep[e]).collect();
        let cost = edges.iter().map(|&e| costs[e]).sum::<f64>() + depth * depth_sum as f64;
        if (cost - optimum).abs() > 1e-7 * (1.0 + optimum) {
            return Err(format!("oracle reconstruction cost {cost} != DP {optimum}"));
        }
        Ok(Answer {
            edges,
            cost,
            depth_sum,
        })
    }

    /// The relay-subset Chu-Liu/Edmonds engine, forced (any receiver count).
    pub fn price_cle(&self, costs: &[f64], eps_d: f64) -> Result<Answer, String> {
        if costs.len() != self.edges.len()
            || costs.iter().any(|x| !x.is_finite() || *x < 0.0)
            || !eps_d.is_finite()
            || eps_d < 0.0
        {
            return Err("oracle requires nonnegative finite prices".into());
        }
        if self.receivers.is_empty() {
            return Err("receivers unreachable".into());
        }
        let n = self.nodes;
        let hops = self.hops_from_source();
        if self.receivers.iter().any(|&r| hops[r] == usize::MAX) {
            return Err("receivers unreachable".into());
        }
        let relays: Vec<usize> = (0..n)
            .filter(|&v| v != self.source && !self.is_receiver[v] && hops[v] != usize::MAX)
            .collect();
        if relays.len() > CLE_MAX_RELAYS {
            return Err(format!(
                "tree pricing supports at most {CLE_MAX_RELAYS} relays with more than {} receivers (found {})",
                self.dw_max_receivers,
                relays.len()
            ));
        }
        let mut best: Option<Answer> = None;
        let mut member = vec![false; n];
        let mut local = vec![usize::MAX; n];
        let mut arcs: Vec<(usize, usize, f64)> = Vec::with_capacity(self.edges.len());
        let mut arc_edge: Vec<usize> = Vec::with_capacity(self.edges.len());
        for subset in 0..(1usize << relays.len()) {
            // The induced subgraph G[{s} + R + S], renumbered in node order.
            member.iter_mut().for_each(|x| *x = false);
            member[self.source] = true;
            for &r in &self.receivers {
                member[r] = true;
            }
            for (i, &v) in relays.iter().enumerate() {
                if subset >> i & 1 == 1 {
                    member[v] = true;
                }
            }
            let mut size = 0;
            for v in 0..n {
                local[v] = if member[v] {
                    size += 1;
                    size - 1
                } else {
                    usize::MAX
                };
            }
            arcs.clear();
            arc_edge.clear();
            for (e, &(u, v)) in self.edges.iter().enumerate() {
                if u == v || v == self.source || local[u] == usize::MAX || local[v] == usize::MAX {
                    continue;
                }
                arcs.push((local[u], local[v], costs[e] + eps_d * hops[u] as f64));
                arc_edge.push(e);
            }
            // The minimum spanning arborescence under the hop surrogate.
            let Some(chosen) = self.msa(size, local[self.source], &arcs) else {
                continue;
            };
            let mut starts = vec![self.parents(chosen.iter().map(|&i| arc_edge[i]))];
            if self.cle_polish {
                // The minimum spanning arborescence under the edge costs alone.
                for (a, &e) in arcs.iter_mut().zip(&arc_edge) {
                    a.2 = costs[e];
                }
                if let Some(chosen) = self.msa(size, local[self.source], &arcs) {
                    starts.push(self.parents(chosen.iter().map(|&i| arc_edge[i])));
                }
                // The cheapest shortest-hop arborescence of the subgraph (every node at
                // its least depth).
                starts.push(self.cheapest_shortest_hop(&member, costs));
            }
            let with_relays = subset != 0;
            let mut trees = Vec::with_capacity(2 * starts.len());
            for start in starts {
                if self.cle_polish && with_relays {
                    // Relays kept while polishing, so receivers may move below them.
                    let mut parent = start.clone();
                    self.polish(&mut parent, costs, eps_d, false);
                    self.prune(&mut parent);
                    self.polish(&mut parent, costs, eps_d, true);
                    trees.push(parent);
                }
                let mut parent = start;
                self.prune(&mut parent);
                if self.cle_polish {
                    if self.sweep_polish && !with_relays {
                        self.polish_sweep(&mut parent, costs, eps_d);
                    } else {
                        self.polish(&mut parent, costs, eps_d, true);
                    }
                }
                trees.push(parent);
            }
            for parent in trees {
                let candidate = self.answer(&parent, costs, eps_d)?;
                let better = match &best {
                    None => true,
                    Some(b) => {
                        candidate.cost < b.cost
                            || (candidate.cost == b.cost
                                && (candidate.edges.len(), &candidate.edges)
                                    < (b.edges.len(), &b.edges))
                    }
                };
                if better {
                    best = Some(candidate);
                }
            }
        }
        best.ok_or_else(|| "receivers unreachable".into())
    }

    /// The parent edge of every node of an arborescence given by its edges.
    fn parents(&self, tree: impl Iterator<Item = usize>) -> Vec<Option<usize>> {
        let mut parent = vec![None; self.nodes];
        for e in tree {
            parent[self.edges[e].1] = Some(e);
        }
        parent
    }

    /// In the subgraph induced by `member`: every member at its least hop count from
    /// the source, each entered by its cheapest edge from the previous layer (ties to
    /// the lower edge index).
    fn cheapest_shortest_hop(&self, member: &[bool], costs: &[f64]) -> Vec<Option<usize>> {
        let n = self.nodes;
        let mut dist = vec![usize::MAX; n];
        dist[self.source] = 0;
        let mut order = vec![self.source];
        let mut i = 0;
        while i < order.len() {
            let u = order[i];
            i += 1;
            for &e in &self.out_edges[u] {
                let v = self.edges[e].1;
                if member[v] && dist[v] == usize::MAX {
                    dist[v] = dist[u] + 1;
                    order.push(v);
                }
            }
        }
        let mut parent: Vec<Option<usize>> = vec![None; n];
        for &v in &order[1..] {
            for &e in &self.in_edges[v] {
                let u = self.edges[e].0;
                if member[u]
                    && dist[u] != usize::MAX
                    && dist[u] + 1 == dist[v]
                    && parent[v].is_none_or(|p| costs[e] < costs[p])
                {
                    parent[v] = Some(e);
                }
            }
        }
        parent
    }

    fn in_tree(&self, parent: &[Option<usize>], v: usize) -> bool {
        v == self.source || parent[v].is_some()
    }

    /// Removes non-receiver leaves repeatedly.
    fn prune(&self, parent: &mut [Option<usize>]) {
        let n = self.nodes;
        let mut children = vec![0usize; n];
        for e in parent.iter().flatten() {
            children[self.edges[*e].0] += 1;
        }
        let mut leaves: Vec<usize> = (0..n)
            .filter(|&v| {
                parent[v].is_some() && children[v] == 0 && !self.is_receiver[v] && v != self.source
            })
            .collect();
        while let Some(v) = leaves.pop() {
            let e = parent[v].take().unwrap();
            let u = self.edges[e].0;
            children[u] -= 1;
            if children[u] == 0 && u != self.source && !self.is_receiver[u] && parent[u].is_some() {
                leaves.push(u);
            }
        }
    }

    /// Local search on the true objective: moves one node (with its subtree) to another
    /// parent in the tree while that lowers the cost by more than rounding; the first
    /// node (in index order) that can improve takes its best move; repeat (pruning
    /// after every move when `prune` is set).
    fn polish(&self, parent: &mut [Option<usize>], costs: &[f64], eps_d: f64, prune: bool) {
        let n = self.nodes;
        let mut children: Vec<Vec<usize>> = vec![vec![]; n];
        let (mut tin, mut tout) = (vec![0usize; n], vec![0usize; n]);
        let (mut depth, mut below) = (vec![0usize; n], vec![0usize; n]);
        for _ in 0..64 * n {
            // Tree structure: preorder intervals, depths, receivers below each node.
            children.iter_mut().for_each(|c| c.clear());
            for (v, p) in parent.iter().enumerate() {
                if let Some(e) = p {
                    children[self.edges[*e].0].push(v);
                }
            }
            let mut clock = 0;
            let mut stack = vec![(self.source, false)];
            depth[self.source] = 0;
            while let Some((v, done)) = stack.pop() {
                if done {
                    tout[v] = clock;
                    below[v] = self.is_receiver[v] as usize
                        + children[v].iter().map(|&c| below[c]).sum::<usize>();
                    continue;
                }
                tin[v] = clock;
                clock += 1;
                stack.push((v, true));
                for &c in &children[v] {
                    depth[c] = depth[v] + 1;
                    stack.push((c, false));
                }
            }
            let mut moved = false;
            for v in 0..n {
                let Some(pe) = parent[v] else {
                    continue;
                };
                let mut best: Option<(f64, usize)> = None;
                for &e in &self.in_edges[v] {
                    let u = self.edges[e].0;
                    if e == pe
                        || u == v
                        || !self.in_tree(parent, u)
                        || (tin[v] <= tin[u] && tin[u] < tout[v])
                    {
                        continue;
                    }
                    let shift = depth[u] as f64 + 1.0 - depth[v] as f64;
                    let delta = costs[e] - costs[pe] + eps_d * below[v] as f64 * shift;
                    let margin = 1e-9 * (1.0 + costs[e] + costs[pe]);
                    if delta < -margin && best.is_none_or(|(d, _)| delta < d) {
                        best = Some((delta, e));
                    }
                }
                if let Some((_, e)) = best {
                    parent[v] = Some(e);
                    moved = true;
                    break;
                }
            }
            if !moved {
                return;
            }
            if prune {
                self.prune(parent);
            }
        }
    }

    /// `polish` for a tree whose nodes are all receivers (nothing to prune), by sweeps:
    /// every node in index order takes its best improving move against the current tree,
    /// whose depths and receiver counts are kept exact incrementally, until a sweep moves
    /// nothing. Like `polish` it ends at a tree that no single move improves, but each
    /// examined edge costs O(depth) (the cycle check walks up from the new parent) and a
    /// move O(depth + subtree), instead of a rebuild of the whole tree per move.
    fn polish_sweep(&self, parent: &mut [Option<usize>], costs: &[f64], eps_d: f64) {
        let n = self.nodes;
        let up = |parent: &[Option<usize>], x: usize| parent[x].map(|e| self.edges[e].0);
        let mut children: Vec<Vec<usize>> = vec![vec![]; n];
        for (v, p) in parent.iter().enumerate() {
            if let Some(e) = p {
                children[self.edges[*e].0].push(v);
            }
        }
        let (mut depth, mut below) = (vec![0usize; n], vec![0usize; n]);
        let mut order = vec![self.source];
        let mut i = 0;
        while i < order.len() {
            let v = order[i];
            i += 1;
            for &c in &children[v] {
                depth[c] = depth[v] + 1;
                order.push(c);
            }
        }
        for &v in order.iter().rev() {
            below[v] =
                self.is_receiver[v] as usize + children[v].iter().map(|&c| below[c]).sum::<usize>();
        }
        for _ in 0..64 * n {
            let mut moved = false;
            for v in 0..n {
                let Some(pe) = parent[v] else {
                    continue;
                };
                let mut best: Option<(f64, usize)> = None;
                for &e in &self.in_edges[v] {
                    let u = self.edges[e].0;
                    if e == pe || u == v || !self.in_tree(parent, u) {
                        continue;
                    }
                    let shift = depth[u] as f64 + 1.0 - depth[v] as f64;
                    let delta = costs[e] - costs[pe] + eps_d * below[v] as f64 * shift;
                    let margin = 1e-9 * (1.0 + costs[e] + costs[pe]);
                    if delta >= -margin || best.is_some_and(|(d, _)| delta >= d) {
                        continue;
                    }
                    // u must not lie below v
                    let mut x = Some(u);
                    while let Some(y) = x
                        && y != v
                    {
                        x = up(parent, y);
                    }
                    if x.is_none() {
                        best = Some((delta, e));
                    }
                }
                let Some((_, e)) = best else {
                    continue;
                };
                let (old, u) = (self.edges[pe].0, self.edges[e].0);
                children[old].retain(|&c| c != v);
                children[u].push(v);
                parent[v] = Some(e);
                let b = below[v];
                let mut x = Some(old);
                while let Some(y) = x {
                    below[y] -= b;
                    x = up(parent, y);
                }
                let mut x = Some(u);
                while let Some(y) = x {
                    below[y] += b;
                    x = up(parent, y);
                }
                let shift = depth[u] as isize + 1 - depth[v] as isize;
                let mut stack = vec![v];
                while let Some(x) = stack.pop() {
                    depth[x] = (depth[x] as isize + shift) as usize;
                    stack.extend(children[x].iter().copied());
                }
                moved = true;
            }
            if !moved {
                return;
            }
        }
    }

    /// The tree's sorted edges, receiver depth sum and true cost.
    fn answer(
        &self,
        parent: &[Option<usize>],
        costs: &[f64],
        eps_d: f64,
    ) -> Result<Answer, String> {
        let n = self.nodes;
        let mut depth_sum = 0;
        for &r in &self.receivers {
            let mut v = r;
            let mut depth = 0;
            while v != self.source {
                let e = parent[v].ok_or("arborescence misses a receiver")?;
                v = self.edges[e].0;
                depth += 1;
                if depth > n {
                    return Err("arborescence has a cycle".into());
                }
            }
            depth_sum += depth;
        }
        let mut edges: Vec<usize> = parent.iter().flatten().copied().collect();
        edges.sort_unstable();
        let cost = edges.iter().map(|&e| costs[e]).sum::<f64>() + eps_d * depth_sum as f64;
        Ok(Answer {
            edges,
            cost,
            depth_sum,
        })
    }
}

/// Minimum-cost spanning arborescence of nodes `0..n` rooted at `root`
/// (Chu-Liu/Edmonds, O(n * |arcs|)). `arcs[i] = (from, to, cost)`. Returns the indices
/// of the `n - 1` chosen arcs (one entering every non-root node), or `None` when some
/// node cannot be reached from the root. Ties go to the lower arc index.
fn edmonds(n: usize, root: usize, arcs: &[(usize, usize, f64)]) -> Option<Vec<usize>> {
    const NONE: usize = usize::MAX;
    let mut best = vec![NONE; n];
    for (i, &(u, v, c)) in arcs.iter().enumerate() {
        if u == v || v == root {
            continue;
        }
        if best[v] == NONE || c < arcs[best[v]].2 {
            best[v] = i;
        }
    }
    if (0..n).any(|v| v != root && best[v] == NONE) {
        return None;
    }
    // Cycles of the cheapest-in-arc graph.
    let mut cycle = vec![NONE; n];
    let mut mark = vec![NONE; n];
    let mut cycles = 0;
    for start in 0..n {
        let mut v = start;
        while v != root && mark[v] == NONE {
            mark[v] = start;
            v = arcs[best[v]].0;
        }
        if v != root && mark[v] == start && cycle[v] == NONE {
            let mut x = v;
            loop {
                cycle[x] = cycles;
                x = arcs[best[x]].0;
                if x == v {
                    break;
                }
            }
            cycles += 1;
        }
    }
    if cycles == 0 {
        return Some((0..n).filter(|&v| v != root).map(|v| best[v]).collect());
    }
    // Contract every cycle into one node; an arc entering a cycle at v is charged
    // its excess over v's cheapest in-arc.
    let mut id = vec![NONE; n];
    let mut next = 0;
    for v in 0..n {
        if cycle[v] == NONE {
            id[v] = next;
            next += 1;
        }
    }
    for v in 0..n {
        if cycle[v] != NONE {
            id[v] = next + cycle[v];
        }
    }
    let m = next + cycles;
    let mut sub = Vec::with_capacity(arcs.len());
    let mut origin = Vec::with_capacity(arcs.len());
    for (i, &(u, v, c)) in arcs.iter().enumerate() {
        if v == root || id[u] == id[v] {
            continue;
        }
        let c = if cycle[v] != NONE {
            c - arcs[best[v]].2
        } else {
            c
        };
        sub.push((id[u], id[v], c));
        origin.push(i);
    }
    let chosen = edmonds(m, id[root], &sub)?;
    // Expand: the arc chosen into a cycle replaces the cycle arc into its head.
    let mut parent = vec![NONE; n];
    for j in chosen {
        let i = origin[j];
        parent[arcs[i].1] = i;
    }
    Some(
        (0..n)
            .filter(|&v| v != root)
            .map(|v| {
                if parent[v] != NONE {
                    parent[v]
                } else {
                    best[v]
                }
            })
            .collect(),
    )
}

/// Minimum-cost spanning arborescence of nodes `0..n` rooted at `root`, as `edmonds`, in
/// O(|arcs| log n): Tarjan's form of Chu-Liu/Edmonds, with the arcs entering each
/// (contracted) node in a skew heap with lazy offsets and the contractions in a union-find
/// that can be rolled back to expand the cycles at the end. Returns one arc index per
/// non-root node in node order, or `None` when some node cannot be reached from the root.
/// Arcs whose reduced costs are exactly equal go to the lower arc index; when several
/// arborescences are optimal it may return a different one from `edmonds`.
fn edmonds_fast(n: usize, root: usize, arcs: &[(usize, usize, f64)]) -> Option<Vec<usize>> {
    const NONE: usize = usize::MAX;
    if n == 0 {
        return Some(vec![]);
    }
    struct Heaps {
        w: Vec<f64>,
        l: Vec<usize>,
        r: Vec<usize>,
        lazy: Vec<f64>,
    }
    impl Heaps {
        fn push_down(&mut self, a: usize) {
            let d = self.lazy[a];
            if d != 0.0 {
                self.w[a] += d;
                if self.l[a] != NONE {
                    self.lazy[self.l[a]] += d;
                }
                if self.r[a] != NONE {
                    self.lazy[self.r[a]] += d;
                }
                self.lazy[a] = 0.0;
            }
        }
        fn merge(&mut self, a: usize, b: usize) -> usize {
            if a == NONE {
                return b;
            }
            if b == NONE {
                return a;
            }
            self.push_down(a);
            self.push_down(b);
            let (a, b) = if (self.w[b], b) < (self.w[a], a) {
                (b, a)
            } else {
                (a, b)
            };
            let m = self.merge(b, self.r[a]);
            self.r[a] = self.l[a];
            self.l[a] = m;
            a
        }
        fn pop(&mut self, a: usize) -> usize {
            self.push_down(a);
            self.merge(self.l[a], self.r[a])
        }
    }
    // union-find by size without path compression, so it can be rolled back
    fn find(up: &[usize], mut x: usize) -> usize {
        while up[x] != NONE {
            x = up[x];
        }
        x
    }
    let m = arcs.len();
    let mut h = Heaps {
        w: arcs.iter().map(|a| a.2).collect(),
        l: vec![NONE; m],
        r: vec![NONE; m],
        lazy: vec![0.0; m],
    };
    let mut heap = vec![NONE; n];
    for (i, &(u, v, _)) in arcs.iter().enumerate() {
        if u != v && v != root {
            heap[v] = h.merge(heap[v], i);
        }
    }
    let mut up = vec![NONE; n];
    let mut size = vec![1usize; n];
    let mut history: Vec<(usize, usize)> = Vec::new(); // (child root, parent root) per union
    let mut seen = vec![NONE; n];
    seen[root] = root;
    let mut path: Vec<(usize, usize)> = Vec::with_capacity(n); // (node, arc chosen into it)
    let mut incoming = vec![NONE; n];
    let mut cycles: Vec<(usize, usize, Vec<usize>)> = Vec::new(); // (node, history len, arcs)
    for s in 0..n {
        let mut u = s;
        path.clear();
        while seen[u] == NONE {
            // the cheapest arc into u from outside it
            let a = loop {
                let top = heap[u];
                if top == NONE {
                    return None;
                }
                h.push_down(top);
                if find(&up, arcs[top].0) == u {
                    heap[u] = h.pop(top);
                    continue;
                }
                break top;
            };
            let w = h.w[a];
            h.lazy[a] -= w;
            heap[u] = h.pop(a);
            path.push((u, a));
            seen[u] = s;
            u = find(&up, arcs[a].0);
            if seen[u] == s {
                // a cycle: contract the path back to u into one node
                let mark = history.len();
                let mut merged = NONE;
                let mut members = Vec::new();
                loop {
                    let (x, ax) = path.pop().unwrap();
                    merged = h.merge(merged, heap[x]);
                    members.push(ax);
                    let (rx, ru) = (find(&up, x), find(&up, u));
                    if rx == ru {
                        break;
                    }
                    let (big, small) = if size[rx] < size[ru] {
                        (ru, rx)
                    } else {
                        (rx, ru)
                    };
                    up[small] = big;
                    size[big] += size[small];
                    history.push((small, big));
                }
                u = find(&up, u);
                heap[u] = merged;
                seen[u] = NONE;
                cycles.push((u, mark, members));
            }
        }
        for &(_, a) in &path {
            incoming[find(&up, arcs[a].1)] = a;
        }
    }
    // Expand the cycles, last contracted first: every cycle arc stands, except the one into
    // the node the cycle was entered at.
    for (u, mark, members) in cycles.into_iter().rev() {
        while history.len() > mark {
            let (small, big) = history.pop().unwrap();
            up[small] = NONE;
            size[big] -= size[small];
        }
        let entry = incoming[u];
        for a in members {
            incoming[find(&up, arcs[a].1)] = a;
        }
        incoming[find(&up, arcs[entry].1)] = entry;
    }
    Some((0..n).filter(|&v| v != root).map(|v| incoming[v]).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// xorshift64*, deterministic.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
        fn unit(&mut self) -> f64 {
            (self.next() >> 11) as f64 / (1u64 << 53) as f64
        }
    }

    struct Graph {
        nodes: usize,
        receivers: Vec<usize>,
        edges: Vec<(usize, usize)>,
        costs: Vec<f64>,
    }

    /// A random directed graph with source 0; costs are integers or reals.
    fn random_graph(rng: &mut Rng, max_nodes: usize, all_receivers: bool) -> Graph {
        let nodes = 2 + rng.below(max_nodes - 1);
        let density = 0.2 + 0.7 * rng.unit();
        let mut edges = vec![];
        for u in 0..nodes {
            for v in 1..nodes {
                if u != v && rng.unit() < density {
                    edges.push((u, v));
                }
            }
        }
        let mut receivers: Vec<usize> = (1..nodes)
            .filter(|_| all_receivers || rng.unit() < 0.6)
            .collect();
        if receivers.is_empty() {
            receivers.push(1 + rng.below(nodes - 1));
        }
        let integer = rng.below(2) == 0;
        let costs = edges
            .iter()
            .map(|_| {
                if integer {
                    rng.below(4) as f64
                } else {
                    rng.unit() * 10.0
                }
            })
            .collect();
        Graph {
            nodes,
            receivers,
            edges,
            costs,
        }
    }

    /// Every out-arborescence rooted at 0 that contains all receivers, by brute force:
    /// each non-root node takes one of its in-edges or stays out.
    fn brute_force(g: &Graph, eps_d: f64) -> Option<f64> {
        let n = g.nodes;
        let mut options: Vec<Vec<Option<usize>>> = vec![vec![None]; n];
        for (e, &(_, v)) in g.edges.iter().enumerate() {
            options[v].push(Some(e));
        }
        let mut choice = vec![0usize; n];
        let mut best: Option<f64> = None;
        loop {
            let parent: Vec<Option<usize>> = (0..n).map(|v| options[v][choice[v]]).collect();
            let mut ok = g.receivers.iter().all(|&r| parent[r].is_some());
            let mut depth_sum = 0;
            for v in 1..n {
                if !ok {
                    break;
                }
                if parent[v].is_none() {
                    continue;
                }
                let (mut x, mut depth) = (v, 0);
                while x != 0 {
                    match parent[x] {
                        Some(e) => x = g.edges[e].0,
                        None => {
                            ok = false;
                            break;
                        }
                    }
                    depth += 1;
                    if depth > n {
                        ok = false;
                        break;
                    }
                }
                if g.receivers.contains(&v) {
                    depth_sum += depth;
                }
            }
            if ok {
                let cost = parent.iter().flatten().map(|&e| g.costs[e]).sum::<f64>()
                    + eps_d * depth_sum as f64;
                if best.is_none_or(|b| cost < b) {
                    best = Some(cost);
                }
            }
            // Next combination.
            let mut i = 1;
            while i < n {
                choice[i] += 1;
                if choice[i] < options[i].len() {
                    break;
                }
                choice[i] = 0;
                i += 1;
            }
            if i == n {
                return best;
            }
        }
    }

    /// The answer is an out-arborescence from the source reaching every receiver,
    /// without non-receiver leaves, and its cost and depth sum are as reported.
    fn check_tree(o: &TreeOracle, a: &Answer, costs: &[f64], eps_d: f64) {
        let mut parent = vec![None; o.nodes];
        let mut children = vec![0; o.nodes];
        for &e in &a.edges {
            let (u, v) = o.edges[e];
            assert!(v != o.source && parent[v].replace(u).is_none(), "{a:?}");
            children[u] += 1;
        }
        let mut depth_sum = 0;
        for &r in &o.receivers {
            let (mut v, mut d) = (r, 0);
            while v != o.source {
                v = parent[v].expect("receiver not reached");
                d += 1;
                assert!(d <= o.nodes, "cycle");
            }
            depth_sum += d;
        }
        for v in 0..o.nodes {
            if parent[v].is_some() && children[v] == 0 {
                assert!(o.is_receiver[v], "non-receiver leaf {v} in {a:?}");
            }
        }
        assert_eq!(depth_sum, a.depth_sum);
        let cost = a.edges.iter().map(|&e| costs[e]).sum::<f64>() + eps_d * depth_sum as f64;
        assert_eq!(cost.to_bits(), a.cost.to_bits());
    }

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() <= 1e-9 * (1.0 + a.abs().max(b.abs()))
    }

    fn e3() -> TreeOracle {
        TreeOracle::new(
            3,
            0,
            vec![1, 2],
            vec![(0, 1), (0, 2), (1, 2), (2, 1)],
            false,
            false,
        )
        .unwrap()
    }

    #[test]
    fn equal_costs_give_the_shallow_star() {
        for force_cle in [false, true] {
            let mut o = e3();
            if force_cle {
                o.set_dw_max_receivers(0);
            }
            let a = o.price(&[1.0; 4], 1.0).unwrap();
            assert_eq!(a.edges, vec![0, 1]);
            assert_eq!(a.depth_sum, 2);
            assert_eq!(a.cost, 4.0);
        }
    }

    #[test]
    fn an_expensive_first_hop_is_routed_around() {
        for force_cle in [false, true] {
            let mut o = e3();
            if force_cle {
                o.set_dw_max_receivers(0);
            }
            // Star: 10 + 1 + 2 = 13; via r2: 1 + 1 + (1 + 2) = 5.
            let a = o.price(&[10.0, 1.0, 1.0, 1.0], 1.0).unwrap();
            assert_eq!(a.edges, vec![1, 3]);
            assert_eq!(a.depth_sum, 3);
            assert_eq!(a.cost, 5.0);
        }
    }

    #[test]
    fn a_cheap_relay_is_used_and_an_unused_relay_is_pruned() {
        // s=0, receivers 1 and 2, relay 3 (cheap), relay 4 (dead end).
        let edges = vec![(0, 1), (0, 2), (0, 3), (3, 1), (3, 2), (3, 4)];
        let costs = [5.0, 5.0, 1.0, 1.0, 1.0, 0.0];
        for force_cle in [false, true] {
            let mut o = TreeOracle::new(5, 0, vec![1, 2], edges.clone(), false, false).unwrap();
            if force_cle {
                o.set_dw_max_receivers(0);
            }
            // eps_d = 0: via relay 3 costs 3 against 10 for the star.
            let a = o.price(&costs, 0.0).unwrap();
            assert_eq!(a.edges, vec![2, 3, 4]);
            assert_eq!(a.cost, 3.0);
            // eps_d = 1: 3 + 4 = 7 against 10 + 2 = 12.
            let a = o.price(&costs, 1.0).unwrap();
            assert_eq!(a.edges, vec![2, 3, 4]);
            assert_eq!((a.cost, a.depth_sum), (7.0, 4));
            check_tree(&o, &a, &costs, 1.0);
        }
    }

    #[test]
    fn unreachable_receivers_and_bad_inputs_are_errors() {
        for force_cle in [false, true] {
            let mut o =
                TreeOracle::new(3, 0, vec![1, 2], vec![(0, 1), (2, 1)], false, false).unwrap();
            if force_cle {
                o.set_dw_max_receivers(0);
            }
            assert!(o.price(&[1.0, 1.0], 1.0).is_err());
            let o = e3();
            assert!(o.price(&[1.0, -1.0, 1.0, 1.0], 1.0).is_err());
            assert!(o.price(&[1.0, f64::NAN, 1.0, 1.0], 1.0).is_err());
            assert!(o.price(&[1.0; 3], 1.0).is_err());
            assert!(o.price(&[1.0; 4], -1.0).is_err());
        }
        assert!(TreeOracle::new(2, 0, vec![1], vec![(0, 2)], false, false).is_err());
        assert!(TreeOracle::new(2, 2, vec![1], vec![], false, false).is_err());
    }

    #[test]
    fn too_many_relays_for_the_subset_engine_is_an_error() {
        // 13 receivers, 11 relays on a path from the source.
        let mut edges = vec![];
        for r in 1..=13 {
            edges.push((0, r));
        }
        for x in 14..25 {
            edges.push((0, x));
        }
        let o = TreeOracle::new(25, 0, (1..=13).collect(), edges, false, false).unwrap();
        assert!(!o.uses_dw());
        assert!(o.check_supported().is_err());
        assert!(o.price(&vec![1.0; o.edges().len()], 1.0).is_err());
    }

    #[test]
    fn dreyfus_wagner_equals_brute_force_on_small_graphs() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        let mut solved = 0;
        for trial in 0..400 {
            let g = random_graph(&mut rng, 6, false);
            let o = TreeOracle::new(
                g.nodes,
                0,
                g.receivers.clone(),
                g.edges.clone(),
                false,
                false,
            )
            .unwrap();
            assert!(o.uses_dw());
            for eps_d in [0.0, 0.5, 1.0] {
                let want = brute_force(&g, eps_d);
                match (o.price(&g.costs, eps_d), want) {
                    (Ok(a), Some(w)) => {
                        assert!(close(a.cost, w), "trial {trial}: {} vs {w}", a.cost);
                        check_tree(&o, &a, &g.costs, eps_d);
                        solved += 1;
                    }
                    (Err(_), None) => {}
                    (got, want) => panic!("trial {trial}: {got:?} vs {want:?}"),
                }
            }
        }
        assert!(solved > 600, "{solved}");
    }

    #[test]
    fn subset_engine_is_exact_without_depth_penalty_on_small_graphs() {
        let mut rng = Rng(0x0123_4567_89ab_cdef);
        let mut solved = 0;
        for trial in 0..400 {
            let g = random_graph(&mut rng, 6, false);
            let want = brute_force(&g, 0.0);
            let want_d = brute_force(&g, 1.0);
            let mut costs_d = vec![];
            for polish in [true, false] {
                let mut o = TreeOracle::new(
                    g.nodes,
                    0,
                    g.receivers.clone(),
                    g.edges.clone(),
                    false,
                    false,
                )
                .unwrap();
                o.set_dw_max_receivers(0);
                o.set_cle_polish(polish);
                assert!(!o.uses_dw());
                match (o.price(&g.costs, 0.0), want) {
                    (Ok(a), Some(w)) => {
                        assert!(close(a.cost, w), "trial {trial}: {} vs {w}", a.cost);
                        check_tree(&o, &a, &g.costs, 0.0);
                        solved += 1;
                    }
                    (Err(_), None) => {}
                    (got, want) => panic!("trial {trial}: {got:?} vs {want:?}"),
                }
                // With a depth penalty the answer is a valid tree, never below the
                // optimum.
                if let (Ok(a), Some(w)) = (o.price(&g.costs, 1.0), want_d) {
                    check_tree(&o, &a, &g.costs, 1.0);
                    assert!(a.cost >= w - 1e-9, "trial {trial}");
                    costs_d.push(a.cost);
                }
            }
            // Polishing never loses against the plain engine.
            if let [polished, plain] = costs_d[..] {
                assert!(polished <= plain, "trial {trial}: {polished} > {plain}");
            }
        }
        assert!(solved > 400, "{solved}");
    }

    /// The cheapest spanning arborescence by brute force over every parent choice.
    fn brute_spanning(n: usize, arcs: &[(usize, usize, f64)]) -> Option<f64> {
        let mut options: Vec<Vec<usize>> = vec![vec![]; n];
        for (i, &(u, v, _)) in arcs.iter().enumerate() {
            if v != 0 && u != v {
                options[v].push(i);
            }
        }
        if (1..n).any(|v| options[v].is_empty()) {
            return None;
        }
        let mut choice = vec![0usize; n];
        let mut best: Option<f64> = None;
        loop {
            let ok = (1..n).all(|v| {
                let (mut x, mut steps) = (v, 0);
                while x != 0 && steps <= n {
                    x = arcs[options[x][choice[x]]].0;
                    steps += 1;
                }
                x == 0
            });
            if ok {
                let cost: f64 = (1..n).map(|v| arcs[options[v][choice[v]]].2).sum();
                if best.is_none_or(|b| cost < b) {
                    best = Some(cost);
                }
            }
            let mut i = 1;
            while i < n {
                choice[i] += 1;
                if choice[i] < options[i].len() {
                    break;
                }
                choice[i] = 0;
                i += 1;
            }
            if i >= n {
                return best;
            }
        }
    }

    /// Checks that `chosen` is a spanning arborescence of `0..n` rooted at `root` over `arcs`,
    /// one arc per non-root node in node order, and returns its cost.
    fn rooted_cost(n: usize, root: usize, arcs: &[(usize, usize, f64)], chosen: &[usize]) -> f64 {
        assert_eq!(chosen.len(), n - 1);
        let mut parent = vec![None; n];
        for (&i, v) in chosen.iter().zip((0..n).filter(|&v| v != root)) {
            let (u, head, _) = arcs[i];
            assert!(u != head && head == v && parent[v].replace(u).is_none());
        }
        for v in 0..n {
            let (mut x, mut steps) = (v, 0);
            while x != root {
                x = parent[x].unwrap();
                steps += 1;
                assert!(steps <= n, "cycle");
            }
        }
        chosen.iter().map(|&i| arcs[i].2).sum()
    }

    fn arborescence_cost(n: usize, arcs: &[(usize, usize, f64)], chosen: &[usize]) -> f64 {
        rooted_cost(n, 0, arcs, chosen)
    }

    #[test]
    fn fast_edmonds_equals_brute_force_and_the_recursion() {
        let mut rng = Rng(0x5eed_f00d_1234_9876);
        let mut solved = 0;
        for trial in 0..3000 {
            // small graphs against brute force, larger ones against the recursion
            let big = trial % 3 == 0;
            let n = if big {
                2 + rng.below(80)
            } else {
                1 + rng.below(6)
            };
            let density = if big {
                2.0 + 6.0 * rng.unit()
            } else {
                0.2 + 0.8 * rng.unit()
            };
            let integer = rng.below(2) == 0;
            let cost = |rng: &mut Rng| {
                if integer {
                    rng.below(3) as f64
                } else {
                    rng.unit()
                }
            };
            let mut arcs = vec![];
            if big {
                // a random out-degree around `density`, self-loops and arcs into the root too
                for u in 0..n {
                    for _ in 0..(density as usize) {
                        let v = rng.below(n);
                        arcs.push((u, v, cost(&mut rng)));
                    }
                }
            } else {
                for u in 0..n {
                    for v in 0..n {
                        for _ in 0..(1 + rng.below(2)) {
                            if u != v && rng.unit() < density {
                                arcs.push((u, v, cost(&mut rng)));
                            }
                        }
                    }
                }
            }
            // the subset engine roots at the source's local index, not always 0
            let root = if big { rng.below(n) } else { 0 };
            let fast = edmonds_fast(n, root, &arcs);
            let slow = edmonds(n, root, &arcs);
            match (&fast, &slow) {
                (Some(f), Some(sl)) => {
                    let (cf, cs) = (
                        rooted_cost(n, root, &arcs, f),
                        rooted_cost(n, root, &arcs, sl),
                    );
                    assert!(close(cf, cs), "trial {trial}: fast {cf} vs recursion {cs}");
                    if !big {
                        let w = brute_spanning(n, &arcs).unwrap();
                        assert!(close(cf, w), "trial {trial}: fast {cf} vs brute force {w}");
                    }
                    solved += 1;
                }
                (None, None) => {}
                _ => panic!("trial {trial}: fast {fast:?} vs recursion {slow:?}"),
            }
        }
        assert!(solved > 1500, "{solved}");
    }

    #[test]
    fn fast_edmonds_unwinds_deeply_nested_cycles() {
        // Each node k > 1 enters 1 cheaply from k and is entered from k - 1 for free, so the
        // cheapest in-arcs close a cycle that the next node encloses again: n - 2 nested
        // contractions. Rooted at 0 and, relabelled, at n - 1.
        for n in [3usize, 10, 100, 1024] {
            for variant in 0..4 {
                let mut arcs = vec![];
                for k in 1..n {
                    let tail = if variant & 1 == 1 { k } else { n - k };
                    arcs.push((0, k, 1e4 + tail as f64));
                }
                for k in 2..n {
                    arcs.push((k - 1, k, 0.0));
                    let w = if variant & 2 == 2 { 0.1 } else { 1.0 };
                    arcs.push((k, 1, k as f64 * w));
                }
                if variant & 2 == 2 {
                    arcs.reverse();
                }
                let swap = |x: usize| {
                    if x == 0 {
                        n - 1
                    } else if x == n - 1 {
                        0
                    } else {
                        x
                    }
                };
                let moved: Vec<_> = arcs
                    .iter()
                    .map(|&(u, v, c)| (swap(u), swap(v), c))
                    .collect();
                for (root, arcs) in [(0, &arcs), (n - 1, &moved)] {
                    let f = edmonds_fast(n, root, arcs).unwrap();
                    let sl = edmonds(n, root, arcs).unwrap();
                    let (cf, cs) = (
                        rooted_cost(n, root, arcs, &f),
                        rooted_cost(n, root, arcs, &sl),
                    );
                    assert!(
                        close(cf, cs),
                        "n {n} variant {variant} root {root}: {cf} vs {cs}"
                    );
                }
            }
        }
    }

    #[test]
    fn fast_edmonds_equals_the_recursion_on_1024_node_overlays() {
        // the scale study's shape: eight source arcs, four in- and out-arcs per receiver,
        // queue-like costs with many ties
        let mut rng = Rng(1024);
        for round in 0..10 {
            let n = 1024;
            let mut arcs = vec![];
            for _ in 0..8 {
                arcs.push((0, 1 + rng.below(n - 1), 0.0));
            }
            for v in 1..n {
                for _ in 0..4 {
                    arcs.push((1 + rng.below(n - 1), v, 0.0));
                }
            }
            for a in arcs.iter_mut() {
                let q = if rng.unit() < 0.5 {
                    0.0
                } else {
                    rng.below(2000) as f64 / 3.0
                };
                a.2 = 1.0 + q + if a.0 == 0 { 256.0 } else { 0.0 };
            }
            match (edmonds_fast(n, 0, &arcs), edmonds(n, 0, &arcs)) {
                (Some(f), Some(sl)) => {
                    let (cf, cs) = (rooted_cost(n, 0, &arcs, &f), rooted_cost(n, 0, &arcs, &sl));
                    assert!(close(cf, cs), "round {round}: {cf} vs {cs}");
                }
                (None, None) => {}
                (f, sl) => panic!("round {round}: {:?} vs {:?}", f.is_some(), sl.is_some()),
            }
        }
    }

    #[test]
    fn fast_edmonds_prices_like_the_recursion_on_a_large_overlay() {
        // 300 receivers, each with four random in-arcs, under queue-like costs (many equal):
        // the subset engine's tree has the same true cost with either arborescence engine.
        let mut rng = Rng(42);
        let n = 301;
        let mut edges = vec![];
        for v in 1..n {
            edges.push((0, v));
            for _ in 0..4 {
                let u = 1 + rng.below(n - 1);
                if u != v {
                    edges.push((u, v));
                }
            }
        }
        let mut slow =
            TreeOracle::new(n, 0, (1..n).collect(), edges.clone(), false, false).unwrap();
        slow.sweep_polish = true;
        let mut fast = slow.clone();
        fast.fast_edmonds = true;
        for round in 0..20 {
            let costs: Vec<f64> = edges
                .iter()
                .map(|&(u, _)| {
                    let q = if rng.unit() < 0.6 {
                        0.0
                    } else {
                        rng.below(64) as f64
                    };
                    1.0 + q + if u == 0 { 256.0 } else { 0.0 }
                })
                .collect();
            let (a, b) = (
                slow.price(&costs, 1.0).unwrap(),
                fast.price(&costs, 1.0).unwrap(),
            );
            // both polish a minimum arborescence; the local search can end at different
            // trees when several are optimal, so compare costs within a small margin
            assert!(
                (a.cost - b.cost).abs() <= 0.02 * a.cost,
                "round {round}: {} vs {}",
                a.cost,
                b.cost
            );
        }
    }

    #[test]
    fn chu_liu_edmonds_equals_brute_force_on_small_graphs() {
        let mut rng = Rng(0xdead_beef_cafe_f00d);
        let mut solved = 0;
        for trial in 0..1500 {
            let n = 1 + rng.below(6);
            let density = 0.2 + 0.8 * rng.unit();
            let integer = rng.below(2) == 0;
            let mut arcs = vec![];
            for u in 0..n {
                for v in 0..n {
                    // Parallel arcs sometimes, to exercise the tie-breaking.
                    for _ in 0..(1 + rng.below(2)) {
                        if u != v && rng.unit() < density {
                            let c = if integer {
                                rng.below(3) as f64
                            } else {
                                rng.unit()
                            };
                            arcs.push((u, v, c));
                        }
                    }
                }
            }
            let got = edmonds(n, 0, &arcs);
            match (got, brute_spanning(n, &arcs)) {
                (Some(chosen), Some(w)) => {
                    assert_eq!(chosen.len(), n - 1);
                    let mut parent = vec![None; n];
                    for &i in &chosen {
                        let (u, v, _) = arcs[i];
                        assert!(v != 0 && parent[v].replace(u).is_none());
                    }
                    for v in 1..n {
                        let (mut x, mut steps) = (v, 0);
                        while x != 0 {
                            x = parent[x].unwrap();
                            steps += 1;
                            assert!(steps <= n, "trial {trial}: cycle");
                        }
                    }
                    let cost: f64 = chosen.iter().map(|&i| arcs[i].2).sum();
                    assert!(close(cost, w), "trial {trial}: {cost} vs {w}");
                    solved += 1;
                }
                (None, None) => {}
                (got, want) => panic!("trial {trial}: {got:?} vs {want:?}"),
            }
        }
        assert!(solved > 800, "{solved}");
    }

    #[test]
    fn zero_cost_complete_graph_with_a_hundred_receivers_picks_the_star() {
        let n = 101;
        let mut edges = vec![];
        for u in 0..n {
            for v in 1..n {
                if u != v {
                    edges.push((u, v));
                }
            }
        }
        let o = TreeOracle::new(n, 0, (1..n).collect(), edges, false, false).unwrap();
        assert!(!o.uses_dw());
        let a = o.price(&vec![0.0; o.edges().len()], 1.0).unwrap();
        assert_eq!(a.edges, (0..100).collect::<Vec<_>>());
        assert!(a.edges.iter().all(|&e| o.edges()[e].0 == 0));
        assert_eq!((a.cost, a.depth_sum), (100.0, 100));
        // eps_h only (every tree pays it per edge): still the star.
        let a = o.price(&vec![1.0; o.edges().len()], 1.0).unwrap();
        assert_eq!(a.edges, (0..100).collect::<Vec<_>>());
        assert_eq!(a.cost, 200.0);
    }

    /// Path cost (edge costs plus `hop` per edge) from the source to every node of a tree.
    fn tree_paths(o: &TreeOracle, a: &Answer, costs: &[f64], hop: f64) -> Vec<Option<f64>> {
        let parent = o.parents(a.edges.iter().copied());
        (0..o.nodes())
            .map(|v| {
                let (mut u, mut c) = (v, 0.0);
                while u != o.source() {
                    let e = parent[u]?;
                    c += costs[e] + hop;
                    u = o.edges()[e].0;
                }
                Some(c)
            })
            .collect()
    }

    #[test]
    fn shortest_path_tree_reaches_every_receiver_at_its_distance() {
        let mut rng = Rng(0x5eed_0005);
        for case in 0..400 {
            let g = random_graph(&mut rng, 9, case % 2 == 0);
            let o = TreeOracle::new(
                g.nodes,
                0,
                g.receivers.clone(),
                g.edges.clone(),
                false,
                false,
            )
            .unwrap();
            let hop = [0.0, 0.5, 2.0][case % 3];
            // Bellman-Ford distances
            let mut dist = vec![f64::INFINITY; g.nodes];
            dist[0] = 0.0;
            for _ in 0..g.nodes {
                for (e, &(u, v)) in g.edges.iter().enumerate() {
                    dist[v] = dist[v].min(dist[u] + g.costs[e] + hop);
                }
            }
            let Ok(a) = o.price_spt(&g.costs, hop) else {
                assert!(g.receivers.iter().any(|&r| dist[r].is_infinite()));
                continue;
            };
            check_tree(&o, &a, &g.costs, hop);
            let paths = tree_paths(&o, &a, &g.costs, hop);
            for &r in &g.receivers {
                assert!(
                    close(paths[r].unwrap(), dist[r]),
                    "case {case}: receiver {r}"
                );
            }
        }
    }

    #[test]
    fn shortest_path_tree_routes_around_a_queue_and_stays_shallow() {
        let o = e3();
        // equal prices: the star, one hop each
        let a = o.price_spt(&[0.0; 4], 1.0).unwrap();
        assert_eq!((a.edges.clone(), a.depth_sum), (vec![0, 1], 2));
        // a queue on 0->1: receiver 1 is reached through 2 instead
        let a = o.price_spt(&[10.0, 0.0, 0.0, 0.0], 1.0).unwrap();
        assert_eq!((a.edges.clone(), a.depth_sum), (vec![1, 3], 3));
        // a queue smaller than the extra hop is not worth avoiding
        let a = o.price_spt(&[0.5, 0.0, 0.0, 0.0], 1.0).unwrap();
        assert_eq!(a.edges, vec![0, 1]);
    }

    #[test]
    fn sweep_polish_ends_at_a_local_optimum_like_polish() {
        let mut rng = Rng(0x5eed_0008);
        let (mut sweep_total, mut polish_total) = (0.0, 0.0);
        for case in 0..300 {
            let g = random_graph(&mut rng, 13, true);
            let mut o = TreeOracle::new(
                g.nodes,
                0,
                g.receivers.clone(),
                g.edges.clone(),
                false,
                false,
            )
            .unwrap();
            o.set_dw_max_receivers(0);
            let eps_d = [0.5, 1.0, 3.0][case % 3];
            let Ok(slow) = o.price(&g.costs, eps_d) else {
                continue;
            };
            o.sweep_polish = true;
            let fast = o.price(&g.costs, eps_d).unwrap();
            check_tree(&o, &fast, &g.costs, eps_d);
            // no single move (v under another tree node u outside its subtree) improves it
            let parent = o.parents(fast.edges.iter().copied());
            for v in 0..g.nodes {
                if parent[v].is_none() {
                    continue;
                }
                for &e in &o.in_edges[v] {
                    let u = g.edges[e].0;
                    if Some(e) == parent[v] || !o.in_tree(&parent, u) {
                        continue;
                    }
                    let mut moved = parent.clone();
                    moved[v] = Some(e);
                    if let Ok(a) = o.answer(&moved, &g.costs, eps_d) {
                        assert!(
                            a.cost >= fast.cost - 1e-9 * (1.0 + a.cost),
                            "case {case}: move {v} under {u}"
                        );
                    }
                }
            }
            sweep_total += fast.cost;
            polish_total += slow.cost;
        }
        // about as good as the one-move-per-rebuild search overall
        assert!(
            sweep_total <= 1.02 * polish_total,
            "{sweep_total} vs {polish_total}"
        );
    }

    #[test]
    #[ignore = "timing only: cargo test --release -- --ignored --nocapture"]
    fn time_the_engines_on_sparse_overlays() {
        for n in [64usize, 256, 1024] {
            let mut rng = Rng(0x5eed_0007);
            let mut edges: Vec<(usize, usize)> = (1..=8).map(|v| (0, v * (n / 9))).collect();
            for _ in 0..4 {
                for u in 1..n {
                    let v = 1 + rng.below(n - 1);
                    if v != u {
                        edges.push((u, v));
                    }
                }
            }
            let o = TreeOracle::new(n, 0, vec![], edges, false, false).unwrap();
            let hops = o.hops_from_source();
            let reach: Vec<usize> = (1..n).filter(|&v| hops[v] != usize::MAX).collect();
            let mut o = TreeOracle::new(n, 0, reach, o.edges().to_vec(), false, false).unwrap();
            let costs: Vec<f64> = (0..o.edges().len()).map(|_| rng.unit() * 100.0).collect();
            for (polish, sweep) in [(true, false), (true, true), (false, false)] {
                o.set_cle_polish(polish);
                o.sweep_polish = sweep;
                let t = std::time::Instant::now();
                let a = o.price(&costs, 1.0).unwrap();
                let max_depth = {
                    let parent = o.parents(a.edges.iter().copied());
                    (0..n)
                        .filter(|&v| parent[v].is_some())
                        .map(|v| {
                            let (mut u, mut d) = (v, 0);
                            while u != 0 {
                                u = o.edges()[parent[u].unwrap()].0;
                                d += 1;
                            }
                            d
                        })
                        .max()
                        .unwrap()
                };
                println!(
                    "n {n} polish {polish}: {:.1} ms, depth_sum {} max depth {max_depth} hops-bound {}",
                    t.elapsed().as_secs_f64() * 1e3,
                    a.depth_sum,
                    hops.iter().filter(|&&h| h != usize::MAX).max().unwrap()
                );
            }
            let t = std::time::Instant::now();
            let a = o.price_spt(&costs, 1.0).unwrap();
            println!(
                "n {n} spt: {:.2} ms depth_sum {}",
                t.elapsed().as_secs_f64() * 1e3,
                a.depth_sum
            );
        }
    }

    #[test]
    fn shortest_path_tree_is_fast_and_shallow_on_a_thousand_nodes() {
        let n = 1024;
        let mut rng = Rng(0x5eed_0006);
        let mut edges: Vec<(usize, usize)> = (1..=8).map(|v| (0, v * 100)).collect();
        for _ in 0..4 {
            for u in 1..n {
                let v = 1 + rng.below(n - 1);
                if v != u {
                    edges.push((u, v));
                }
            }
        }
        let o = TreeOracle::new(n, 0, (1..n).collect(), edges, false, false).unwrap();
        let hops = o.hops_from_source();
        let reach: Vec<usize> = (1..n).filter(|&v| hops[v] != usize::MAX).collect();
        let o = TreeOracle::new(n, 0, reach.clone(), o.edges().to_vec(), false, false).unwrap();
        let costs: Vec<f64> = (0..o.edges().len()).map(|_| rng.unit() * 0.01).collect();
        let start = std::time::Instant::now();
        let a = o.price_spt(&costs, 1.0).unwrap();
        assert!(start.elapsed().as_millis() < 200);
        // near-equal prices: every receiver at its least hop count
        assert_eq!(a.depth_sum, reach.iter().map(|&v| hops[v]).sum::<usize>());
    }

    /// Timing on a real overlay: `TBP_BENCH_GRAPH` names a file "n m" then m lines "u v".
    #[test]
    #[ignore]
    fn bench_large_graph_oracle() {
        let path = std::env::var("TBP_BENCH_GRAPH").unwrap();
        let text = std::fs::read_to_string(path).unwrap();
        let mut it = text.split_whitespace().map(|x| x.parse::<usize>().unwrap());
        let n = it.next().unwrap();
        let m = it.next().unwrap();
        let edges: Vec<(usize, usize)> = (0..m)
            .map(|_| (it.next().unwrap(), it.next().unwrap()))
            .collect();
        let mut slow =
            TreeOracle::new(n, 0, (1..n).collect(), edges.clone(), false, false).unwrap();
        slow.sweep_polish = true;
        let mut fast = slow.clone();
        fast.fast_edmonds = true;
        let mut rng = Rng(7);
        let (mut ts, mut tf, mut es, mut ef) = (0.0, 0.0, 0.0, 0.0);
        let rounds = 20;
        for _ in 0..rounds {
            let costs: Vec<f64> = edges
                .iter()
                .map(|&(u, _)| {
                    let q = if rng.unit() < 0.5 {
                        0.0
                    } else {
                        rng.below(2000) as f64
                    };
                    1.0 + q + if u == 0 { 256.0 } else { 0.0 }
                })
                .collect();
            let arcs: Vec<(usize, usize, f64)> = edges
                .iter()
                .enumerate()
                .map(|(e, uv)| (uv.0, uv.1, costs[e]))
                .collect();
            let t = std::time::Instant::now();
            let a = slow.price(&costs, 1.0).unwrap();
            ts += t.elapsed().as_secs_f64();
            let t = std::time::Instant::now();
            let b = fast.price(&costs, 1.0).unwrap();
            tf += t.elapsed().as_secs_f64();
            let t = std::time::Instant::now();
            let _ = edmonds(n, 0, &arcs).unwrap();
            es += t.elapsed().as_secs_f64();
            let t = std::time::Instant::now();
            let _ = edmonds_fast(n, 0, &arcs).unwrap();
            ef += t.elapsed().as_secs_f64();
            assert!(
                (a.cost - b.cost).abs() <= 0.02 * a.cost,
                "{} vs {}",
                a.cost,
                b.cost
            );
        }
        let ms = |x: f64| 1e3 * x / rounds as f64;
        println!(
            "n {n} m {m}: price {:.3} ms -> {:.3} ms; edmonds {:.3} ms -> {:.3} ms",
            ms(ts),
            ms(tf),
            ms(es),
            ms(ef)
        );
    }
}
