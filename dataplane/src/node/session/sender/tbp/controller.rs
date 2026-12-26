//! The source's TBP rule (window update, assignment, tree generation, the taper and
//! the end-game estimate) as a plain state machine: no I/O and no clock of its own.
//! Time is the sender's monotonic clock in nanoseconds.
//!
//! It follows the reference controller in price mode: lowest price, additive window
//! law, W_min = 0, no compensation, no installation delay, no eviction of draining
//! trees. The deliberate deltas are:
//! * the topology is a plain [`TbpTopology`] and the oracle is
//!   [`super::arborescence::TreeOracle`];
//! * reports carry the reporting node's own monotonic clock (`node_mono_ns`), used
//!   only for that node's rate EWMA interval; report ages and base delays use the
//!   sender's clock at receipt (no cross-machine clock subtraction);
//! * trees live in a bounded set of slots (`max(n_max, initial trees)`); a slot of a
//!   retired tree is recycled for a new edge set with a per-epoch reset that keeps the
//!   cumulative counters (S_k, D-hat_k, r_d[k]) and bumps the slot's `generation`;
//! * descriptors and symbols carry the slot generation;
//! * [`TbpController::request_extras`] queues forced repair symbols for a block.
//!
//! The node that owns a `TbpController` calls, in a loop:
//! 1. [`TbpController::on_report`] for every report received;
//! 2. [`TbpController::set_local_queue`] for every outgoing edge of the source;
//! 3. [`TbpController::tick`], and carries out the returned [`Action`]s in order.
use super::arborescence::TreeOracle;
pub use crate::node::config::TbpDispatch;
use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, VecDeque};

/// Nanoseconds on the sender's monotonic clock.
pub type Nanos = u64;
fn secs(t: Nanos) -> f64 {
    t as f64 / 1e9
}
/// The (m+1)-th largest value (0 if there are at most m).
fn kth_largest(v: &mut [u64], m: usize) -> u64 {
    if v.len() <= m {
        return 0;
    }
    let (_, &mut x, _) = v.select_nth_unstable_by(m, |a, b| b.cmp(a));
    x
}

fn ticks(s: f64) -> Nanos {
    (s * 1e9).round().max(0.0) as Nanos
}

/// Which trees exist.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum TreeSet {
    /// The topology's trees, fixed: never generated, never retired.
    #[default]
    Family,
    /// Start empty; the generator every T_gen; retirement; replacement at the cap.
    Generated,
    /// The topology's trees first, then as `Generated`.
    Seeded,
}

/// The TBP parameters. The defaults are those of the reference controller, except
/// `fifo_cap_symbols`, which the reference takes from its transport configuration
/// (default 1_000_000).
#[derive(Clone, Debug, PartialEq)]
pub struct LosslessTbpParams {
    /// Price target V, symbols.
    pub v: f64,
    /// Byte-denominated target: when set, `v = max(v_bytes / symbol_bytes, 1)`.
    pub v_bytes: Option<u64>,
    pub gamma: f64,
    /// Gain of a window increase (a tree priced below the target); 0 = `gamma`. A smaller
    /// one damps the overshoot of many trees growing at once into the same links, while
    /// windows still shrink at `gamma` when a link slows down.
    pub gamma_up: f64,
    pub beta: f64,
    pub theta_lo: f64,
    /// The `beta` growth of a cheap tree (price below `theta_lo` x target) applies only until
    /// the tree's price first reaches `theta_lo` x target, like slow start at startup; after
    /// that a tree grows by the steering term alone, so trees whose queues have drained do
    /// not all grow multiplicatively at once.
    pub beta_once: bool,
    /// Gain sharing (0 = off): a tree's gain is at most `gain_share / n`, where n is the
    /// most active trees on any of its non-source edges. The queue of a link carried by n
    /// trees moves with the sum of their gains, and a delayed price loop is stable only while
    /// that sum stays below pi/2 (Johari and Tan); a fixed gain per tree breaks this once
    /// many trees share a link. Source edges are left out: their queues are read locally,
    /// without the feedback delay.
    pub gain_share: f64,
    /// Gain by depth (0 = off): a tree's gain is at most `gain_depth / m`, m its depth in
    /// hops. A tree's price sums the queues along its costliest path, so a change of its
    /// window moves the price through every congested hop of that path: the price reacts
    /// up to m times as strongly as one link's queue, and the delayed loop is stable only
    /// while the gain times that sum stays below pi/2 (Johari and Tan). Shallow trees keep
    /// `gamma`; trees many hops deep, as in large overlays, steer more gently.
    pub gain_depth: f64,
    /// Congested hops (0 = off): with `gain_depth`, m counts only the hops whose queue
    /// Q-hat holds at least this many symbols, on the root-to-node path with the most such
    /// hops (m >= 1). An idle link's queue stays empty whatever the window does, so it adds
    /// nothing to the price's sensitivity; a deep tree routed around the congested links
    /// keeps the full gain.
    pub gain_cong: f64,
    /// With `gain_depth`, cap only increases: a tree priced above the target shrinks at
    /// `gamma` whatever its depth. Deep trees oscillate when many of them grow at once into
    /// shared links, so their growth stays gentle; a decrease only drains queues, and a deep
    /// tree through a link that slowed down backs off as fast as a shallow one.
    pub gain_depth_up: bool,
    pub w_init: f64,
    pub w_max: f64,
    pub rtt_init_s: f64,
    /// Report period Delta (used by the nodes).
    pub report_period_s: f64,
    /// Report trigger m: a reported count moved by this many symbols (nodes).
    pub report_m: u64,
    /// Minimum spacing of reports (nodes).
    pub report_min_s: f64,
    /// Generator period T_gen.
    pub gen_period_s: f64,
    /// Trees examined per generator call, m_gen.
    pub m_gen: usize,
    /// delta_pend = pend_fraction * V_eff.
    pub pend_fraction: f64,
    /// Fade time of the pending charge, T_pend.
    pub pend_s: f64,
    pub eps_h: f64,
    pub eps_d: f64,
    pub theta_add: f64,
    /// Idle time before retirement, T_idle.
    pub idle_s: f64,
    /// Cap on active trees, N_max (also the number of generated tree slots).
    pub n_max: usize,
    /// Replacement at the cap: a new tree at the cap retires the tree idle longest.
    pub replace_at_cap: bool,
    /// The taper of the target in object mode, Eq. (taper).
    pub taper: bool,
    pub taper_n: f64,
    pub v_min: f64,
    /// Extra symbols at the end of an object (the end game).
    pub end_game: bool,
    /// The source's hard cap on a first-hop queue, symbols: a tree with a first-hop
    /// queue at the cap is not assigned to.
    pub fifo_cap_symbols: u64,
    /// Add each edge's head-reported unread bytes (`TbpReportIn::in_edges`) to its queue
    /// (default off).
    pub inbound_backlog: bool,
    /// Tree choice: TBP prices, or a static baseline (Family only).
    pub dispatch: TbpDispatch,
    /// `StaticWeighted`: weight of every family tree in slot order.
    pub static_weights: Vec<f64>,
    /// Static baselines: total fixed window, split like the symbols.
    pub static_window_symbols: f64,
    /// Tree price: the costliest path from the source to a receiver (true), or the sum of
    /// the queues of all the tree's edges (false).
    pub price_path: bool,
    /// Late binding (price dispatch only): a tree whose first-hop queue holds this many
    /// symbols is not assigned to, so symbols wait unassigned at the source, where the
    /// choice of tree is still open, rather than committed in a first-hop queue.
    pub source_cap_symbols: u64,
    /// Late binding: price every source edge as if the open window room of the trees that
    /// use it were queued on it (the backlog it would hold without late binding), and count
    /// a tree whose window is open but whose first hop is full as window-limited.
    pub virtual_queues: bool,
    /// Generator: extra cost of a source edge, as a fraction of V_eff (like `pend_fraction`).
    /// Every source edge of a tree is one more copy of each symbol that the source must send;
    /// with no pure relays every spanning tree has the same number of edges, so without it
    /// idle trees all cost the same.
    pub eps_s: f64,
    /// Generator: admit a candidate tree by the price the dispatcher would give it (its
    /// costliest path when `price_path` is on) rather than by the sum over its edges. The
    /// sum grows with the number of receivers; the path price grows with the depth.
    pub path_admission: bool,
    /// Generator: search the shortest-path tree under the same costs (every receiver on its
    /// cheapest path, `eps_h + eps_d` per hop) instead of the least edge sum. It minimises
    /// the path price over all trees, needs no relay limit and takes O(|E| log |V|).
    pub spt_oracle: bool,
    /// Generator: find minimum arborescences in O(|E| log |V|) (Tarjan's form of
    /// Chu-Liu/Edmonds) instead of O(|V| |E|). Exact either way; only the choice among
    /// several optimal arborescences can differ.
    pub fast_edmonds: bool,
    /// Generator, with path admission: a new tree's pending charge per edge is
    /// `pend_fraction * V_eff / depth`, so the charge on each of its paths, not on each of
    /// its edges, is `pend_fraction * V_eff`.
    pub pend_per_path: bool,
    /// Window increase: pace by the larger of the RTT estimate and the age of the oldest
    /// symbol in flight on the tree.
    pub rtt_age_bound: bool,
    /// Generator: the tree search's local search runs by sweeps with incremental
    /// bookkeeping (about 20 times faster at 1024 nodes; `TreeOracle::set_sweep_polish`).
    pub sweep_polish: bool,
    /// Price each queue by the time it takes to drain: Q-hat times the median delivery rate
    /// of the edges over the edge's own, so a queue on a slow edge costs more.
    pub price_delay: bool,
    /// Fraction of the receivers a tree may leave behind. With m = floor(straggle_frac x
    /// receivers) > 0, a tree's window counts in flight from the (m+1)-th slowest receiver
    /// and its price (and a candidate's admission price) is the (m+1)-th largest path cost,
    /// so a few receivers behind a slow link stop holding back the whole tree: they get
    /// symbols from other trees and from the end game. The slowest receiver still decides
    /// what is known delivered (log pruning, slot reuse, the end game).
    pub straggle_frac: f64,
    /// With `straggle_frac`, a bound on how far a tree's slowest receiver may fall behind:
    /// the tree is writable only while fewer than `straggle_lag` x W_k of its symbols are in
    /// flight to the slowest receiver (0 = no bound). Symbols queued behind a link that then
    /// slows cannot be rerouted, so the bound keeps that backlog to a few windows. The
    /// window itself still follows the (m+1)-th slowest receiver, and a tree this bound
    /// stops is not window-limited: its window does not grow while a straggler holds it,
    /// so the bound cannot grow with it.
    pub straggle_lag: f64,
    /// With `straggle_frac`, leave a receiver behind on a tree only while it can catch up
    /// there before the originals run out: receiver u, not yet complete, is held on tree k
    /// (never among the m skipped, by the window, the price or a candidate's admission)
    /// once its symbols in flight there exceed what it drains in the bulk's remaining time
    /// plus its own delivery delay on k, r_u[k] x (H + base delay), the rate held over idle
    /// spells with `eg_rate_hold`. H is the originals left
    /// over their average assignment rate since the first delivery. A backlog that
    /// outlasts the bulk leaves the receiver to the end game, so the trees through that
    /// backlog slow to it and the rest of the originals go where it is not behind. Only a
    /// receiver with a delivery on k (a rate sample) can be held, and nothing is held once
    /// every original is assigned: no original can join a backlog then.
    pub straggle_catch: bool,
    /// End game: trees an extra may go on besides the one that would get the next symbol.
    /// Taking incomplete blocks from the latest predicted completion, for each of up to
    /// `eg_trees` distinct receivers those blocks wait for, the writable tree with the
    /// earliest fresh arrival there is a candidate too, and the extra goes where it
    /// advances a block most (0 = only the next tree). The lowest-price tree may reach a
    /// late receiver only through the link it is late behind.
    pub eg_trees: usize,
    /// End game: an extra may also cover an earlier extra that is unacknowledged and
    /// predicted late, not only an original. Each symbol is still covered at most once,
    /// and an extra goes only to a block some examined receiver still lacks by its
    /// current reports. Static dispatch ignores this. With `eg_batch` (which applies the
    /// same receiver test), an extra stands in for an original's slot: an original may be
    /// covered as without this, and an extra only where its slot is stuck, at a receiver
    /// lacking the block that has no copy of the slot (the original and the extras sent for
    /// it), and where every copy, and the receiver's own predicted completion of the block,
    /// come later than the batch's completion by more than the RTT of the tree the batch
    /// goes on. That completion leaves out the extras sent at the same instant: a batch is
    /// judged against the state before it. A copy stuck behind the link its original is
    /// late behind is replaced; one merely later than a faster batch, or one a receiver
    /// finishing in time anyway lacks, is not. A requested repair (`request_extras`)
    /// starts no slot that may be re-covered.
    pub eg_recover: bool,
    /// End-game arrival estimates use their own delivery rate per tree and receiver,
    /// which a report showing nothing new decays only for the time the first outstanding
    /// symbol is overdue there: a base delay (the least assignment-to-report time measured
    /// there) after its assignment. With nothing outstanding it is held. The shared rate
    /// (used by `price_delay`) decays toward 0 while a tree is idle at a receiver, and a
    /// fast idle tree looks unusable to the end game. A symbol is also never expected
    /// sooner than a base delay after its assignment.
    pub eg_rate_hold: bool,
    /// End game: a block's gain on a tree is the cut in its predicted completion from as
    /// many extras on the tree as the block needs, each expected one interval of the tree's
    /// rate after the one before (`eta` of consecutive fresh symbols), not from a single
    /// one. A receiver short of several symbols that trickle in over a slow tree gains
    /// little from one extra (it still waits for the others) but much from a few.
    pub eg_batch: bool,
    /// End game: reuse the arrival estimates for up to this long at every receiver count,
    /// as above `EG_ALL_RECEIVERS` receivers (where without it they are reused for
    /// `report_min_s`), and with `eg_batch` or `eg_recover` recompute a candidate's block
    /// before it is used. Up to `EG_ALL_RECEIVERS` receivers the estimates are otherwise
    /// rebuilt at every new instant, so the end game's work grows with the call rate; with
    /// it they are rebuilt when the period has passed, a tree was added or retired, an extra
    /// was forced or too many leads were stale. Needs `eg_batch` or `eg_recover`. 0 = off.
    pub eg_refresh_s: f64,
    /// End game: the time constant of `rate_eg` (the rate `eg_rate_hold` keeps for `eta`)
    /// is the tree's RTT capped at this. On a tree queued behind a link that has slowed,
    /// the RTT grows to seconds, and an average over it still reflects the link's earlier
    /// rate: `eta` then expects the queued symbols far too soon and the end game sends no
    /// extras for blocks waiting on them. With it, the quiet time charged to `rate_eg`
    /// since its last growth is also bounded by how long the first outstanding symbol has
    /// been overdue (`eg_quiet`). Needs `eg_rate_hold`. 0 = off (the RTT).
    pub eg_rate_tau_s: f64,
    /// End game: a receiver holds a block only if the symbols it holds decode, not as soon
    /// as it holds K. K symbols that include repair symbols do not always decode; without it
    /// a receiver that holds K such symbols counts as complete, gets no extra, and waits for
    /// the next symbol of the block still in flight, often behind the slow link that made it
    /// late. With it such a receiver needs one more symbol, and may get an extra that covers
    /// nothing when every copy it lacks is covered already. (Symbols still to come are taken
    /// to decode once K are held, as without it.)
    pub eg_decode: bool,
}
/// The name used by the dataplane configuration.
pub type Params = LosslessTbpParams;

/// Hops from the root to the deepest node of a tree in `path_order` form (parents first).
fn path_depth(path: &[(usize, usize)]) -> u32 {
    let mut depth = vec![0u32; path.len()];
    for (i, &(_, parent)) in path.iter().enumerate() {
        depth[i] = if parent == usize::MAX {
            1
        } else {
            depth[parent] + 1
        };
    }
    depth.into_iter().max().unwrap_or(0)
}

impl Default for LosslessTbpParams {
    fn default() -> Self {
        Self {
            v: 1024.0,
            v_bytes: None,
            gamma: 0.5,
            gamma_up: 0.0,
            beta: 0.5,
            theta_lo: 0.25,
            beta_once: false,
            gain_share: 0.0,
            gain_depth: 0.0,
            gain_cong: 0.0,
            gain_depth_up: false,
            w_init: 4.0,
            w_max: 65536.0,
            rtt_init_s: 0.1,
            report_period_s: 0.005,
            report_m: 8,
            report_min_s: 0.001,
            gen_period_s: 0.1,
            m_gen: 8,
            pend_fraction: 0.25,
            pend_s: 0.2,
            eps_h: 1.0,
            eps_d: 1.0,
            theta_add: 1.0,
            idle_s: 2.0,
            n_max: 64,
            replace_at_cap: true,
            taper: true,
            taper_n: 16.0,
            v_min: 64.0,
            end_game: true,
            fifo_cap_symbols: 262_144,
            inbound_backlog: false,
            dispatch: TbpDispatch::Price,
            static_weights: Vec::new(),
            static_window_symbols: 4096.0,
            price_path: false,
            source_cap_symbols: u64::MAX,
            virtual_queues: false,
            eps_s: 0.0,
            path_admission: false,
            spt_oracle: false,
            fast_edmonds: false,
            pend_per_path: false,
            rtt_age_bound: false,
            sweep_polish: false,
            price_delay: false,
            straggle_frac: 0.0,
            straggle_lag: 0.0,
            straggle_catch: false,
            eg_trees: 0,
            eg_recover: false,
            eg_rate_hold: false,
            eg_batch: false,
            eg_refresh_s: 0.0,
            eg_rate_tau_s: 0.0,
            eg_decode: false,
        }
    }
}
impl LosslessTbpParams {
    /// The target V in symbols for this symbol size (`v_bytes` overrides `v`).
    pub fn effective_v(&self, symbol_bytes: u32) -> f64 {
        match self.v_bytes {
            Some(b) => (b as f64 / symbol_bytes.max(1) as f64).max(1.0),
            None => self.v,
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        let positive = [
            ("v", self.v),
            ("rtt_init_s", self.rtt_init_s),
            ("report_period_s", self.report_period_s),
            ("report_min_s", self.report_min_s),
            ("gen_period_s", self.gen_period_s),
            ("pend_s", self.pend_s),
            ("idle_s", self.idle_s),
            ("taper_n", self.taper_n),
            ("v_min", self.v_min),
            ("w_max", self.w_max),
        ];
        for (name, x) in positive {
            if !(x.is_finite() && x > 0.0) {
                return Err(format!("parameter {name} must be finite and positive"));
            }
        }
        let nonnegative = [
            ("gamma", self.gamma),
            ("beta", self.beta),
            ("theta_lo", self.theta_lo),
            ("w_init", self.w_init),
            ("pend_fraction", self.pend_fraction),
            ("eps_h", self.eps_h),
            ("eps_d", self.eps_d),
            ("theta_add", self.theta_add),
            ("eps_s", self.eps_s),
            ("eg_refresh_s", self.eg_refresh_s),
            ("eg_rate_tau_s", self.eg_rate_tau_s),
            ("gamma_up", self.gamma_up),
            ("gain_share", self.gain_share),
            ("gain_depth", self.gain_depth),
            ("gain_cong", self.gain_cong),
        ];
        for (name, x) in nonnegative {
            if !(x.is_finite() && x >= 0.0) {
                return Err(format!("parameter {name} must be finite and nonnegative"));
            }
        }
        if self.w_init > self.w_max {
            return Err("w_init exceeds w_max".into());
        }
        if self.report_min_s > self.report_period_s {
            return Err("report_min_s exceeds report_period_s".into());
        }
        if self.source_cap_symbols == 0 {
            return Err("source_cap_symbols must be positive".into());
        }
        if !(self.straggle_frac.is_finite() && (0.0..1.0).contains(&self.straggle_frac)) {
            return Err("straggle_frac must be in [0, 1)".into());
        }
        // Without eg_batch or an effective eg_recover (static dispatch turns recovery off),
        // a cached candidate is used without being recomputed, so up to EG_ALL_RECEIVERS
        // receivers a block every receiver has since reported complete could still get an
        // extra.
        let recover = self.eg_recover && matches!(self.dispatch, TbpDispatch::Price);
        if self.eg_refresh_s > 0.0 && !(self.eg_batch || recover) {
            return Err("eg_refresh_s needs eg_batch, or eg_recover with price dispatch".into());
        }
        if self.eg_rate_tau_s > 0.0 && !self.eg_rate_hold {
            return Err("eg_rate_tau_s needs eg_rate_hold".into());
        }
        if self.gain_depth_up && self.gain_depth <= 0.0 {
            return Err("gain_depth_up needs gain_depth > 0".into());
        }
        if self.gamma_up > 0.0 && self.gamma <= 0.0 {
            // windows would grow but never shrink when a link slows down
            return Err("gamma_up needs gamma > 0".into());
        }
        // straggle_catch reads rate_eg during the bulk phase; the cap is meant for the end
        // game only and was not evaluated with it
        if self.eg_rate_tau_s > 0.0 && self.straggle_catch {
            return Err("eg_rate_tau_s cannot be combined with straggle_catch".into());
        }
        if !(self.straggle_lag == 0.0
            || (self.straggle_lag.is_finite() && self.straggle_lag >= 1.0))
        {
            return Err("straggle_lag must be 0 or a finite value of at least 1".into());
        }
        if self.straggle_lag > 0.0 && self.straggle_frac == 0.0 {
            return Err("straggle_lag needs straggle_frac".into());
        }
        if self.straggle_catch && self.straggle_frac == 0.0 {
            return Err("straggle_catch needs straggle_frac".into());
        }
        if self.straggle_frac > 0.0 && !self.price_path {
            // the edge-sum price counts the stragglers' queues and would freeze the tree
            return Err("straggle_frac needs price_path".into());
        }
        if self.report_m == 0 || self.m_gen == 0 || self.n_max == 0 {
            return Err("report_m, m_gen and n_max must be positive".into());
        }
        if self.dispatch.is_static()
            && !(self.static_window_symbols.is_finite() && self.static_window_symbols >= 1.0)
        {
            return Err("static_window_symbols must be finite and at least 1".into());
        }
        if self
            .static_weights
            .iter()
            .any(|w| !(w.is_finite() && *w >= 0.0))
        {
            return Err("static_weights must be finite and nonnegative".into());
        }
        Ok(())
    }
}

/// The overlay: nodes `0..nodes`, directed edges `edges[e] = (from, to)`, and the
/// family trees as sets of edge indices (used by `Family` and `Seeded`).
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct TbpTopology {
    pub nodes: usize,
    pub source: usize,
    pub receivers: Vec<usize>,
    pub edges: Vec<(usize, usize)>,
    pub trees: Vec<Vec<usize>>,
}
impl TbpTopology {
    /// Index bounds, unique non-source receivers, and every tree an out-arborescence
    /// rooted at the source that reaches every receiver.
    pub fn validate(&self) -> Result<(), String> {
        let n = self.nodes;
        if self.source >= n || self.receivers.is_empty() {
            return Err("topology needs a source and receivers".into());
        }
        let mut is_receiver = vec![false; n];
        for &r in &self.receivers {
            if r >= n || r == self.source || is_receiver[r] {
                return Err("receivers must be unique non-source nodes".into());
            }
            is_receiver[r] = true;
        }
        for (e, &(u, v)) in self.edges.iter().enumerate() {
            if u >= n || v >= n || u == v {
                return Err(format!("invalid edge {e}"));
            }
        }
        for (i, tree) in self.trees.iter().enumerate() {
            if tree.is_empty() {
                return Err(format!("tree {i} is empty"));
            }
            let mut parent = vec![None; n];
            for &e in tree {
                let &(u, v) = self.edges.get(e).ok_or("tree references missing edge")?;
                if v == self.source || parent[v].replace(u).is_some() {
                    return Err(format!("tree {i} is not an out-arborescence"));
                }
            }
            for v in (0..n).filter(|&v| parent[v].is_some() || is_receiver[v]) {
                let mut u = v;
                let mut steps = 0;
                while u != self.source {
                    u = parent[u].ok_or_else(|| format!("tree {i} does not reach node {v}"))?;
                    steps += 1;
                    if steps > n {
                        return Err(format!("cycle in tree {i}"));
                    }
                }
            }
        }
        Ok(())
    }
}

/// One report as the source takes it in.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct TbpReportIn {
    pub node: usize,
    /// Starts at 1 and grows by one per report of this node.
    pub seq: u64,
    /// The reporting node's own monotonic clock when it made the report. Used only
    /// for differences between two reports of the same node.
    pub node_mono_ns: u64,
    pub receiver: bool,
    /// Object mode: the receiver holds every block.
    pub complete: bool,
    /// (outgoing overlay edge index, queue length in symbols).
    pub edges: Vec<(usize, u32)>,
    /// Receivers only: (tree slot, symbols of that tree received, cumulative).
    pub trees: Vec<(usize, u64)>,
    /// (incoming overlay edge index, symbols received on it but not yet read).
    pub in_edges: Vec<(usize, u32)>,
}

/// What the source sends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Workload {
    /// An unbounded stream.
    Saturated,
    /// An object of this many source symbols.
    Object { source_symbols: u64 },
}

/// What the node must do, in order.
#[derive(Clone, Debug, PartialEq)]
pub enum Action {
    /// Put a descriptor of this tree slot and generation on every first-hop edge of
    /// the tree. Emitted just before the first symbol of a new, re-activated or
    /// recycled tree.
    Descriptor {
        tree: u32,
        generation: u16,
        edges: Vec<u32>,
    },
    /// Put a symbol of this tree on every first-hop edge of the tree; `index` is the
    /// symbol's ESI within `block`.
    Assign {
        tree: u32,
        generation: u16,
        seq: u64,
        block: u32,
        index: u32,
        extra: bool,
    },
    /// For the log: a tree was activated (new or recycled slot, or re-activated
    /// under its old id with the same edges).
    Added { tree: u32, reactivated: bool },
    /// For the log: a tree was retired (idle, or to make room at the cap).
    Retired { tree: u32, replaced: bool },
    /// For the log: every receiver has reported COMPLETE (object mode).
    SessionComplete,
}

/// Assignment times of one tree by sequence number (seq 1 is the first symbol),
/// keeping only the suffix still needed (from the newest symbol known to have
/// reached every receiver on).
#[derive(Clone, Debug, Default)]
struct AssignLog {
    first: u64,
    times: VecDeque<Nanos>,
    count: u64,
}
impl AssignLog {
    fn push(&mut self, t: Nanos) {
        if self.times.is_empty() {
            self.first = self.count + 1;
        }
        self.times.push_back(t);
        self.count += 1;
    }
    fn get(&self, seq: u64) -> Option<Nanos> {
        if seq < self.first {
            return None;
        }
        self.times.get((seq - self.first) as usize).copied()
    }
    /// The first remembered sequence number whose assignment time fails `before` (times
    /// never decrease, and `before` must hold for a prefix of them).
    fn first_not(&self, before: impl FnMut(&Nanos) -> bool) -> u64 {
        self.first + self.times.partition_point(before) as u64
    }
    /// Forget every sequence number below `seq`.
    fn prune_below(&mut self, seq: u64) {
        while !self.times.is_empty() && self.first < seq {
            self.times.pop_front();
            self.first += 1;
        }
    }
}

#[derive(Clone, Debug)]
struct Tree {
    /// Sorted topology edge indices.
    edges: Vec<usize>,
    first_hop: Vec<usize>,
    /// (edge, position of the edge entering its tail or usize::MAX), root first.
    path: Vec<(usize, usize)>,
    /// Hops from the source to the deepest node (gain_depth).
    depth: u32,
    active: bool,
    /// The descriptor has been emitted since the last (re)activation.
    announced: bool,
    w: f64,
    limited: bool,
    /// The tree's price has reached `theta_lo` x target since it became active
    /// (`beta_once`).
    ramped: bool,
    rtt: f64,
    sent: AssignLog,
    update_d: u64,
    idle_since: Option<Nanos>,
    activations: u64,
    first_added: Nanos,
    /// Until when the slot's receipt-rate estimates are warming up: set, once, when it
    /// becomes active (added, recycled or reactivated) to DELAY_WARM_RTTS round trips on.
    warm_until: Nanos,
    last_retired: Option<Nanos>,
    extras: u64,
    /// The slot's epoch: 0 for initial trees, 1 on a generated slot's first use, and
    /// bumped (never back to 0) whenever the slot is recycled for a new edge set.
    generation: u16,
}

/// End-game state of one incomplete block: per candidate receiver its sorted arrival
/// estimates for the block's symbols and how many it needs (K, or with `eg_decode` one more
/// than it holds if it holds K or more that do not decode; the estimates are padded with
/// infinity up to that many), the
/// predicted completion (the latest receiver's need-th arrival), and the completion from
/// its originals alone (the last original at the latest receiver still lacking the block,
/// by its reports).
#[derive(Clone, Debug, Default)]
struct EgEntry {
    b: usize,
    rx: Vec<(usize, Vec<f64>, usize)>,
    /// Index in `rx` of a receiver whose need-th arrival is `completion` (the latest).
    late: usize,
    completion: f64,
    orig: f64,
    /// When it was computed: (time, reports received by then). Later assignments to other
    /// blocks leave it exact (a FIFO bound depends only on the symbols before).
    at: Option<(Nanos, u64)>,
}

/// Receiver counts up to which the end game examines every receiver; above it only the
/// `EG_TOP` latest receivers of each tree involved in a block.
const EG_ALL_RECEIVERS: usize = 64;
/// `price_delay`: largest factor by which a slow edge's queue is scaled up.
const DELAY_SCALE_MAX: f64 = 16.0;
/// Round trips after a tree becomes active during which its rate estimates are warming up.
const DELAY_WARM_RTTS: f64 = 3.0;
/// Path admission: rejected candidates per generator call before the search stops.
const PATH_RETRIES: usize = 4;
const EG_TOP: usize = 8;
/// With `eg_recover` or `eg_batch` and a cache reused across instants (above
/// EG_ALL_RECEIVERS, or with `eg_refresh_s`): lead blocks recomputed in one end-game pass
/// before the whole cache is rebuilt instead.
const EG_RECOMPUTE_MAX: usize = 8;

/// `eta`'s FIFO bounds for one receiver and tree at one moment: the inputs they were computed
/// from (held count, rate and base delay bits, report receipt time, assignment time of the
/// first symbol lacked), the last symbol covered, and the current group (symbols that follow
/// its first at the rate: the first one lacked with those due by d's last report, or one
/// assignment time) as (first symbol, its bound, assignment time if one). Every group's
/// first symbol and bound are kept only once a lookup needs one before the current group.
struct EgFifo {
    key: (u64, u64, u64, Nanos, Nanos),
    last: u64,
    cur: (u64, f64, Option<Nanos>),
    groups: Option<Vec<(u64, f64)>>,
}

/// The end game's FIFO bounds of the current moment, per (receiver, tree), with the group
/// entries kept and the most that may be (a pair whose groups would pass it keeps none, and
/// a lookup there before the current group is an uncached pass).
struct EgFifoCache {
    now: Nanos,
    map: HashMap<(usize, usize), EgFifo>,
    kept: usize,
    budget: usize,
}

/// Group entries the FIFO cache keeps at one moment (16 bytes each).
const EG_FIFO_KEEP: usize = 1 << 18;
/// ESI sets whose decodability `eg_decode` keeps (cleared when full).
const EG_DECODES_KEEP: usize = 1 << 16;

/// Whether RaptorQ (RFC 6330) decodes a block of `k` source symbols from the symbols with
/// these distinct ESIs: decoding succeeds exactly when their rows have full rank, whatever
/// the payloads, so 1-byte zero symbols decide it.
fn raptorq_decodes(k: u64, esis: &[u32]) -> bool {
    use raptorq::{EncodingPacket, ObjectTransmissionInformation, PayloadId, SourceBlockDecoder};
    let oti = ObjectTransmissionInformation::new(k, 1, 1, 1, 1);
    let mut decoder = SourceBlockDecoder::new(0, &oti, k);
    decoder
        .decode(
            esis.iter()
                .map(|&e| EncodingPacket::new(PayloadId::new(0, e), vec![0])),
        )
        .is_some()
}

impl Default for EgFifoCache {
    fn default() -> Self {
        Self {
            now: 0,
            map: HashMap::new(),
            kept: 0,
            budget: EG_FIFO_KEEP,
        }
    }
}

/// An end-game candidate: (gain, position in the candidate trees, entry, new completion,
/// scored on an entry computed at this call, batch cap).
type EgCand = (f64, usize, usize, f64, bool, usize);

/// End-game order: largest gain first; ties by tree order (k0 first), then block order.
fn eg_rank(a: &EgCand, b: &EgCand) -> Ordering {
    b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2))
}

/// An end-game candidate in a max-heap: the greatest is the one ranked first.
struct EgRanked(EgCand);
impl PartialEq for EgRanked {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for EgRanked {}
impl PartialOrd for EgRanked {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for EgRanked {
    fn cmp(&self, other: &Self) -> Ordering {
        eg_rank(&other.0, &self.0)
    }
}

#[derive(Clone, Copy, Debug)]
struct Sym {
    tree: u32,
    seq: u64,
    extra: bool,
    covered: bool,
    /// The original this symbol stands in for (its own index for an original, and for an
    /// end-game extra the slot of the symbol it covered).
    slot: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    pub trees_added: u64,
    pub activations: u64,
    pub retirements: u64,
    pub replacements: u64,
    pub cap_refusals: u64,
    pub generator_calls: u64,
    pub oracle_calls: u64,
    pub descriptors: u64,
    pub reports_accepted: u64,
    pub reports_stale: u64,
    pub reports_rejected: u64,
    pub window_updates: u64,
    pub source_blocked_passes: u64,
    /// Slots of retired trees reused for a new edge set.
    pub recycles: u64,
    /// New trees refused because no slot was free (cannot happen while every
    /// inactive slot has F-hat = 0, which retirement guarantees).
    pub slot_refusals: u64,
    /// Extras queued by `request_extras`.
    pub extras_requested: u64,
    /// End-game passes that sent no extra while some block was incomplete (as last known), by
    /// reason: the extra budget was spent; no tree was writable; no candidate tree
    /// advanced a block by more than its RTT; or one did, but the block had no late symbol
    /// left to cover. Counted per scheduling pass, so a stop that lasts counts repeatedly.
    pub eg_stop_budget: u64,
    pub eg_stop_tree: u64,
    pub eg_stop_gain: u64,
    pub eg_stop_cover: u64,
    /// Extras placed on a tree other than the one that would get the next symbol.
    pub eg_other_tree: u64,
    /// End-game extras that covered nothing, for a receiver holding K symbols of a block
    /// that do not decode (`eg_decode`).
    pub eg_decode_extras: u64,
    /// End-game cache rebuilds (every incomplete block's arrival estimates recomputed).
    pub eg_rebuilds: u64,
    /// End-game passes that reused a cache built at an earlier instant (above
    /// EG_ALL_RECEIVERS receivers or with `eg_refresh_s`).
    pub eg_reuses: u64,
    /// With `straggle_catch`: gate refreshes in the bulk (a finite horizon), receivers held
    /// summed over them, and those with any receiver held.
    pub catch_refreshes: u64,
    pub catch_held: u64,
    pub catch_trees_held: u64,
}

/// Per-tree state in a [`Snapshot`].
#[derive(Clone, Debug, PartialEq)]
pub struct TreeSnapshot {
    pub tree: usize,
    pub generation: u16,
    pub active: bool,
    pub s: u64,
    pub dhat: u64,
    pub fhat: u64,
    pub w: f64,
    pub price: u64,
    pub rtt_s: f64,
}

/// Per-tree state and totals for a periodic log line.
#[derive(Clone, Debug, PartialEq)]
pub struct Snapshot {
    pub v_eff: f64,
    pub source_assigned: u64,
    pub extras: u64,
    pub active_trees: usize,
    pub trees_known: usize,
    pub in_flight: u64,
    /// Active trees and trees with symbols in flight.
    pub trees: Vec<TreeSnapshot>,
    /// Q-hat of every edge: the tail's queue plus the head's unread bytes.
    pub edge_q: Vec<u64>,
    /// The head-reported unread part of every edge's Q-hat.
    pub edge_in_q: Vec<u64>,
    pub counters: Counters,
}

/// Per-tree state in a [`Summary`].
#[derive(Clone, Debug, PartialEq)]
pub struct TreeSummary {
    pub tree: usize,
    pub generation: u16,
    pub edges: Vec<usize>,
    pub active: bool,
    pub s: u64,
    pub extras: u64,
    pub dhat: u64,
    pub w: f64,
    pub rtt_s: f64,
    pub activations: u64,
    pub first_added_s: f64,
    pub last_retired_s: Option<f64>,
}

/// End-of-run state.
#[derive(Clone, Debug, PartialEq)]
pub struct Summary {
    pub source_assigned: u64,
    pub source_total: Option<u64>,
    pub extras: u64,
    pub extra_limit: u64,
    pub sweep_s: Option<f64>,
    pub sweep_in_flight: u64,
    pub taper_began_s: Option<f64>,
    pub v_eff_at_sweep: Option<f64>,
    pub session_complete_s: Option<f64>,
    pub all_delivered: bool,
    pub counters: Counters,
    pub trees: Vec<TreeSummary>,
}

pub struct TbpController {
    p: Params,
    set: TreeSet,
    source: usize,
    nodes: usize,
    receivers: Vec<usize>,
    is_receiver: Vec<bool>,
    edge_from: Vec<usize>,
    edge_to: Vec<usize>,
    block_symbols: u64,
    fifo_cap: u64,
    oracle: TreeOracle,
    /// Most tree slots that ever exist: `max(n_max, initial trees)`.
    slot_cap: usize,

    trees: Vec<Tree>,
    /// Q-hat per edge at the tail: for the source's own edges its current local queue,
    /// for every other edge the latest report of its tail.
    edge_q: Vec<u64>,
    /// The user-space part of each source edge's queue (late binding tests it alone).
    edge_fifo: Vec<u64>,
    /// Late binding: the virtual queue of each source edge (`virtual_queues`).
    vq: Vec<u64>,
    /// Unread bytes at the head of each edge, in symbols (latest report of the head;
    /// zero unless `inbound_backlog`). The edge's price is `edge_q + edge_in_q`.
    edge_in_q: Vec<u64>,
    /// Static dispatch: each slot's share of the symbols (sums to 1).
    static_share: Vec<f64>,
    /// Static dispatch: stride-scheduling pass of each slot (symbols / share).
    static_pass: Vec<f64>,
    /// Latest reported r_u[k], [node][tree].
    report_r: Vec<Vec<u64>>,
    report_seq: Vec<u64>,
    /// Sender clock when the latest accepted report of each node arrived.
    report_rx_local: Vec<Nanos>,
    /// `node_mono_ns` of the latest accepted report of each node.
    prev_node_mono_ns: Vec<u64>,
    report_complete: Vec<bool>,
    /// D-hat_k = min over receivers of report_r.
    known_d: Vec<u64>,
    /// With `straggle_frac`, the (m+1)-th smallest r_u[k] over receivers, refreshed each
    /// tick (a window's in-flight count starts there); 0 otherwise.
    gate_d: Vec<u64>,
    /// With `straggle_frac` and the path price: per tree, per first-hop edge, the largest
    /// m+1 path costs below that first hop (the price cache's quantile form).
    pc_top: Vec<Vec<(usize, Vec<u64>)>>,
    /// With `straggle_catch`: per tree, per node, whether the receiver is held there
    /// (refreshed with the gate), and how many are.
    catch_held: Vec<Vec<bool>>,
    catch_count: Vec<usize>,
    /// With `straggle_catch` and the path price: per tree, per first-hop edge with a held
    /// receiver below it, the largest such receiver's path cost below the first hop.
    pc_held: Vec<Vec<(usize, u64)>>,
    /// The first delivery's report time and the originals assigned by then.
    src_first: Option<(Nanos, u64)>,
    /// Receivers whose report_r[.][k] equals known_d[k] (incremental minimum).
    at_min: Vec<u32>,
    /// Price cache, valid between reports and tree changes: per tree, the queue on its
    /// non-source edges (sum price) and, per source edge, the costliest path below it
    /// (path price). Only the source's own queues move between refreshes.
    pc_valid: bool,
    /// gain_share: per tree, the most active trees on one of its non-source edges, valid
    /// until the set of active trees changes.
    share: Vec<u32>,
    share_valid: bool,
    /// The latest time the controller has seen (a tick or a report).
    clock: Nanos,
    /// `delay_scale` is current: no report, tree change or warm-up expiry since it was
    /// computed (price_delay only).
    delay_valid: bool,
    /// When the earliest warming tree stops warming (`Nanos::MAX` if none).
    delay_until: Nanos,
    pc_rest: Vec<u64>,
    pc_first: Vec<Vec<(usize, u64)>>,
    /// `price_delay`: per edge, the median delivery rate over edges that deliver divided by
    /// this edge's (capped at DELAY_SCALE_MAX; 1 for an edge that has delivered nothing).
    /// Refreshed with the price cache.
    delay_scale: Vec<f64>,
    /// End-game cache: one entry per incomplete block. Up to EG_ALL_RECEIVERS receivers it
    /// is rebuilt at every new instant or report; above, or with `eg_refresh_s`, at most
    /// once per `report_min_s` (`eg_refresh_s`) unless a tree was added or retired, an
    /// extra was forced or too many leads were stale. A block that just got an extra is
    /// recomputed alone.
    eg: Vec<EgEntry>,
    eg_at: Option<Nanos>,
    eg_top: Vec<Vec<usize>>,
    eg_stale: Option<usize>,
    /// Reports accepted (end-game entries are current while none arrives).
    reports_seen: u64,
    /// `eta`'s FIFO bounds (with `eg_rate_hold` or `eg_batch`), reused until their inputs
    /// change.
    eg_fifo: RefCell<EgFifoCache>,
    /// With `eg_decode`: whether RaptorQ decodes a block of K source symbols from a set of
    /// ESIs, by (K, the sorted set). It depends on nothing else.
    eg_decodes: RefCell<HashMap<(u64, Vec<u32>), bool>>,
    /// Inputs of the end-game cache at its last rebuild: reports accepted, tree activations
    /// (new, recycled or reactivated) and retirements. Arrival estimates depend only on
    /// these and on the time.
    eg_inputs: (u64, u64, u64),
    /// Rebuild the end-game cache at every call (tests compare against it). Only up to
    /// EG_ALL_RECEIVERS receivers and without `eg_refresh_s`.
    eg_always_rebuild: bool,
    /// Score every block on every candidate tree, without `eg_may_gain` (tests compare
    /// against it).
    eg_no_prune: bool,
    /// rho_{d,k}, [node][tree], symbols per second.
    rate: Vec<Vec<f64>>,
    /// With eg_rate_hold, the end game's own copy of `rate`, held over reports that could
    /// not show a new symbol (pricing keeps using `rate`).
    rate_eg: Vec<Vec<f64>>,
    /// With `eg_rate_tau_s`: quiet time charged to `rate_eg` per (receiver, tree) since its
    /// last growth.
    eg_quiet: Vec<Vec<f64>>,
    /// delta_{d,k}, [node][tree], seconds.
    base_delay: Vec<Vec<f64>>,

    cursor: usize,
    last_update: Nanos,
    reports_pending: bool,
    next_gen: Nanos,
    /// Trees installed less than `pend_s` ago: time, edges, pending charge per edge (/ pf V).
    pend: VecDeque<(Nanos, Vec<usize>, f64)>,

    total_source: Option<u64>,
    next_source: u64,
    block_k: Vec<u64>,
    syms: Vec<Sym>,
    by_block: Vec<Vec<u32>>,
    known_block_complete: Vec<bool>,
    incomplete: Vec<usize>,
    sweep: Option<Nanos>,
    sweep_fhat: u64,
    extra_limit: u64,
    extra: u64,
    taper_began: Option<Nanos>,
    v_eff_at_sweep: Option<f64>,
    /// Forced extras still to send: (block, count), oldest first.
    forced: VecDeque<(usize, u64)>,

    halted: bool,
    session_complete: Option<Nanos>,
    complete_emitted: bool,
    pub counters: Counters,
}

impl TbpController {
    /// `topo` gives the overlay and, for `Family` and `Seeded`, the initial trees
    /// (slots 0..n-1 in order, generation 0). `symbol_bytes` converts `v_bytes`.
    pub fn new(
        topo: &TbpTopology,
        p: Params,
        set: TreeSet,
        work: Workload,
        block_symbols: u32,
        symbol_bytes: u32,
    ) -> Result<Self, String> {
        if symbol_bytes == 0 {
            return Err("symbol_bytes must be positive".into());
        }
        let mut p = p;
        p.v = p.effective_v(symbol_bytes);
        p.validate()?;
        if block_symbols == 0 {
            return Err("block_symbols must be positive".into());
        }
        topo.validate()?;
        if set == TreeSet::Family && topo.trees.is_empty() {
            return Err("tree set Family needs at least one tree".into());
        }
        let static_share = if p.dispatch.is_static() {
            if set != TreeSet::Family {
                return Err("static dispatch needs the Family tree set".into());
            }
            static_shares(p.dispatch, &p.static_weights, topo.trees.len())?
        } else {
            vec![]
        };
        let mut oracle = TreeOracle::new(
            topo.nodes,
            topo.source,
            topo.receivers.clone(),
            topo.edges.clone(),
        )?;
        oracle.set_sweep_polish(p.sweep_polish);
        oracle.set_fast_edmonds(p.fast_edmonds);
        if set != TreeSet::Family && !p.spt_oracle {
            oracle.check_supported()?;
        }
        let n = topo.nodes;
        let mut is_receiver = vec![false; n];
        for &r in &topo.receivers {
            is_receiver[r] = true;
        }
        let total_source = match work {
            Workload::Saturated => None,
            Workload::Object { source_symbols } => {
                if source_symbols == 0 {
                    return Err("an object needs at least one symbol".into());
                }
                Some(source_symbols)
            }
        };
        let bs = block_symbols as u64;
        let block_k: Vec<u64> = match total_source {
            Some(t) => (0..t.div_ceil(bs)).map(|b| bs.min(t - b * bs)).collect(),
            None => vec![],
        };
        let initial = if set == TreeSet::Generated {
            0
        } else {
            topo.trees.len()
        };
        let mut c = Self {
            source: topo.source,
            nodes: n,
            receivers: topo.receivers.clone(),
            is_receiver,
            edge_from: topo.edges.iter().map(|e| e.0).collect(),
            edge_to: topo.edges.iter().map(|e| e.1).collect(),
            block_symbols: bs,
            fifo_cap: p.fifo_cap_symbols,
            oracle,
            slot_cap: p.n_max.max(initial),
            trees: vec![],
            edge_q: vec![0; topo.edges.len()],
            edge_fifo: vec![0; topo.edges.len()],
            vq: vec![0; topo.edges.len()],
            edge_in_q: vec![0; topo.edges.len()],
            static_share: vec![],
            static_pass: vec![],
            report_r: vec![vec![]; n],
            report_seq: vec![0; n],
            report_rx_local: vec![0; n],
            prev_node_mono_ns: vec![0; n],
            report_complete: vec![false; n],
            known_d: vec![],
            gate_d: vec![],
            pc_top: vec![],
            catch_held: vec![],
            catch_count: vec![],
            pc_held: vec![],
            src_first: None,
            at_min: vec![],
            pc_valid: false,
            share: vec![],
            share_valid: false,
            clock: 0,
            delay_valid: false,
            delay_until: Nanos::MAX,
            pc_rest: vec![],
            pc_first: vec![],
            delay_scale: vec![1.0; topo.edges.len()],
            eg: vec![],
            eg_at: None,
            eg_top: vec![],
            eg_stale: None,
            reports_seen: 0,
            eg_fifo: RefCell::new(EgFifoCache::default()),
            eg_decodes: RefCell::new(HashMap::new()),
            eg_inputs: (0, 0, 0),
            eg_always_rebuild: false,
            eg_no_prune: false,
            rate: vec![vec![]; n],
            rate_eg: vec![vec![]; n],
            eg_quiet: vec![vec![]; n],
            base_delay: vec![vec![]; n],
            cursor: 0,
            last_update: 0,
            reports_pending: false,
            next_gen: 0,
            pend: VecDeque::new(),
            total_source,
            next_source: 0,
            by_block: vec![vec![]; block_k.len()],
            known_block_complete: vec![false; block_k.len()],
            block_k,
            syms: vec![],
            incomplete: vec![],
            sweep: None,
            sweep_fhat: 0,
            extra_limit: 0,
            extra: 0,
            taper_began: None,
            v_eff_at_sweep: None,
            forced: VecDeque::new(),
            halted: false,
            session_complete: None,
            complete_emitted: false,
            counters: Counters::default(),
            p,
            set,
        };
        if set != TreeSet::Generated {
            for t in &topo.trees {
                let mut e = t.clone();
                e.sort_unstable();
                c.new_tree(e, 0, 0);
            }
        }
        if !static_share.is_empty() {
            for (k, share) in static_share.iter().enumerate() {
                c.trees[k].w = (c.p.static_window_symbols * share).max(1.0);
            }
            c.static_pass = vec![0.0; static_share.len()];
            c.static_share = static_share;
        }
        c.note_taper(0);
        Ok(c)
    }

    // ----- accessors -----

    /// The parameters in force (`v` already converted from `v_bytes`).
    pub fn params(&self) -> &Params {
        &self.p
    }
    pub fn tree_set(&self) -> TreeSet {
        self.set
    }
    pub fn oracle(&self) -> &TreeOracle {
        &self.oracle
    }
    /// Tree slots in use (ids `0..tree_count()`).
    pub fn tree_count(&self) -> usize {
        self.trees.len()
    }
    /// Most tree slots that can ever be in use.
    pub fn slot_capacity(&self) -> usize {
        self.slot_cap
    }
    pub fn tree_edges(&self, k: usize) -> &[usize] {
        &self.trees[k].edges
    }
    pub fn first_hop(&self, k: usize) -> &[usize] {
        &self.trees[k].first_hop
    }
    pub fn is_active(&self, k: usize) -> bool {
        self.trees[k].active
    }
    /// The slot's current epoch, carried by its descriptors and symbols.
    pub fn generation(&self, k: usize) -> u16 {
        self.trees[k].generation
    }
    pub fn window(&self, k: usize) -> f64 {
        self.trees[k].w
    }
    pub fn rtt_s(&self, k: usize) -> f64 {
        self.trees[k].rtt
    }
    /// The largest RTT estimate over active trees (`rtt_init_s` with none active).
    pub fn max_rtt_s(&self) -> f64 {
        self.trees
            .iter()
            .filter(|t| t.active)
            .map(|t| t.rtt)
            .reduce(f64::max)
            .unwrap_or(self.p.rtt_init_s)
    }
    /// S_k.
    pub fn assigned(&self, k: usize) -> u64 {
        self.trees[k].sent.count
    }
    /// (k, S_k) for every slot with S_k > 0 (the `SourceDone` barrier vector).
    pub fn per_tree_sent(&self) -> Vec<(usize, u64)> {
        (0..self.trees.len())
            .filter(|&k| self.trees[k].sent.count > 0)
            .map(|k| (k, self.trees[k].sent.count))
            .collect()
    }
    /// D-hat_k.
    pub fn dhat(&self, k: usize) -> u64 {
        self.known_d[k]
    }
    /// F-hat_k: symbols in flight on tree k counted from the receiver its window follows
    /// (the slowest, or the (m+1)-th slowest with `straggle_frac`).
    pub fn fhat(&self, k: usize) -> u64 {
        self.trees[k].sent.count - self.gate(k)
    }
    /// Symbols on tree k not yet known delivered to every receiver.
    pub fn fhat_min(&self, k: usize) -> u64 {
        self.trees[k].sent.count - self.known_d[k]
    }
    /// The delivered count tree k's window follows.
    pub fn gate(&self, k: usize) -> u64 {
        self.gate_d[k].max(self.known_d[k])
    }
    /// Receivers a tree may leave behind: floor(straggle_frac x receivers).
    pub fn lag_allow(&self) -> usize {
        if self.p.straggle_frac <= 0.0 {
            return 0;
        }
        let r = self.receivers.len();
        ((self.p.straggle_frac * r as f64).floor() as usize).min(r.saturating_sub(1))
    }
    /// With `straggle_catch`: the time the bulk still needs, the originals left over their
    /// average assignment rate since the first delivery (infinite before a rate exists,
    /// outside object mode, and once every original is assigned: nothing is held then).
    pub fn catch_horizon(&self, now: Nanos) -> f64 {
        let (Some(total), Some((t0, a0))) = (self.total_source, self.src_first) else {
            return f64::INFINITY;
        };
        let a = self.next_source;
        if a >= total {
            return f64::INFINITY;
        }
        let elapsed = secs(now.saturating_sub(t0));
        if a <= a0 || elapsed <= 0.0 {
            return f64::INFINITY;
        }
        (total - a) as f64 * elapsed / (a - a0) as f64
    }
    fn gate_horizon(&self, now: Nanos) -> f64 {
        if self.p.straggle_catch {
            self.catch_horizon(now)
        } else {
            f64::INFINITY
        }
    }
    /// Whether receiver `d` is held on tree k (`straggle_catch`).
    fn held(&self, k: usize, d: usize) -> bool {
        self.catch_count.get(k).is_some_and(|&n| n > 0) && self.catch_held[k][d]
    }
    /// Refreshes tree k's gate, and with `straggle_catch` its held receivers for horizon
    /// `h` (`catch_horizon`).
    fn refresh_gate(&mut self, k: usize, h: f64) {
        let m = self.lag_allow();
        if m == 0 {
            return;
        }
        let mut v: Vec<u64> = self
            .receivers
            .iter()
            .map(|&d| self.report_r[d][k])
            .collect();
        let (_, &mut x, _) = v.select_nth_unstable(m);
        self.gate_d[k] = x;
        if self.p.straggle_catch {
            // a receiver whose backlog on k outlasts the transfer is never skipped there
            let sent = self.trees[k].sent.count;
            let mut held = std::mem::take(&mut self.catch_held[k]);
            let mut count = 0;
            let mut changed = false;
            for &d in &self.receivers {
                let r = self.report_r[d][k];
                let behind = sent - r;
                // what is in flight beyond its delivery delay must drain within H; with
                // eg_rate_hold at the rate held over spells with nothing due (an idle tree
                // reactivated keeps its rate)
                let delay = self.base_delay[d][k];
                let rate = if self.p.eg_rate_hold {
                    self.rate_eg[d][k]
                } else {
                    self.rate[d][k]
                };
                let hold = behind > 0
                    && h.is_finite()
                    && delay.is_finite()
                    && !self.report_complete[d]
                    && behind as f64 > rate * (h + delay);
                changed |= held[d] != hold;
                held[d] = hold;
                if hold {
                    count += 1;
                    self.gate_d[k] = self.gate_d[k].min(r);
                }
            }
            self.catch_held[k] = held;
            self.catch_count[k] = count;
            if h.is_finite() {
                // the bulk's refreshes: the only ones that can hold
                self.counters.catch_refreshes += 1;
                self.counters.catch_held += count as u64;
                self.counters.catch_trees_held += u64::from(count > 0);
            }
            if changed {
                self.pc_valid = false;
            }
        }
    }
    /// Delivered counts on tree k at the given receiver quantiles (0 = the slowest).
    pub fn delivered_quantiles(&self, k: usize, qs: &[f64]) -> Vec<u64> {
        let mut v: Vec<u64> = self
            .receivers
            .iter()
            .map(|&d| self.report_r[d][k])
            .collect();
        v.sort_unstable();
        qs.iter()
            .map(|&q| {
                v.get(((q * v.len() as f64) as usize).min(v.len().saturating_sub(1)))
                    .copied()
                    .unwrap_or(0)
            })
            .collect()
    }
    /// The hops `gain_depth` divides by: the tree's depth, or with `gain_cong` the most
    /// hops on one root-to-node path whose Q-hat holds at least `gain_cong` symbols.
    fn gain_hops(&self, k: usize) -> u32 {
        let t = &self.trees[k];
        if self.p.gain_cong <= 0.0 {
            return t.depth;
        }
        let mut cnt = vec![0u32; t.path.len()];
        let mut best = 0;
        for (i, &(e, parent)) in t.path.iter().enumerate() {
            let c = u32::from(self.edge_queue(e) as f64 >= self.p.gain_cong);
            cnt[i] = c + if parent == usize::MAX { 0 } else { cnt[parent] };
            best = best.max(cnt[i]);
        }
        best
    }
    /// P_k: the costliest source-to-receiver path of the tree (`price_path`) or the sum of
    /// Q-hat over its edges.
    pub fn price(&self, k: usize) -> u64 {
        if self.pc_valid && k < self.pc_rest.len() {
            let t = &self.trees[k];
            let m = self.lag_allow();
            if m > 0 && self.p.price_path {
                let mut all: Vec<u64> = self.pc_top[k]
                    .iter()
                    .flat_map(|(e, v)| {
                        let sq = self.priced(*e, self.source_queue(*e));
                        v.iter().map(move |&c| sq.saturating_add(c))
                    })
                    .collect();
                // a held receiver's path counts whatever its rank
                let held = self.pc_held[k]
                    .iter()
                    .map(|&(e, c)| self.priced(e, self.source_queue(e)).saturating_add(c))
                    .max()
                    .unwrap_or(0);
                return kth_largest(&mut all, m).max(held);
            }
            return if self.p.price_path {
                self.pc_first[k]
                    .iter()
                    .map(|&(e, down)| self.priced(e, self.source_queue(e)) + down)
                    .max()
                    .unwrap_or(0)
            } else {
                self.pc_rest[k]
                    + t.first_hop
                        .iter()
                        .map(|&e| self.priced(e, self.source_queue(e)))
                        .sum::<u64>()
            };
        }
        self.price_direct(k)
    }

    /// `price_delay`: each edge's delivery rate is the sum, over the active trees through
    /// it, of its head's receipt rate on that tree; its scale is the median rate over the
    /// edges that deliver divided by its own (at most DELAY_SCALE_MAX). An edge that has
    /// delivered nothing keeps scale 1 (no estimate).
    fn refresh_delay_scale(&mut self) {
        // A tree's receipt rates start from zero when it becomes active and need a few round
        // trips to reach its real rate. An edge with no warmed-up tree delivering on it would
        // look slow: it is never priced above its symbols and stays out of the median. An
        // edge where a warmed-up tree delivers is priced from all its trees' rates.
        let now = self.clock;
        let n = self.edge_q.len();
        let mut rate = vec![0.0f64; n];
        let mut warming = vec![false; n];
        let mut mature = vec![false; n];
        let mut until = Nanos::MAX;
        for (k, t) in self.trees.iter().enumerate() {
            if !t.active {
                continue;
            }
            let warm = now < t.warm_until;
            if warm {
                until = until.min(t.warm_until);
            }
            for &e in &t.edges {
                let r = self.rate[self.edge_to[e]].get(k).copied().unwrap_or(0.0);
                rate[e] += r;
                if warm {
                    warming[e] = true;
                } else if r > 0.0 {
                    mature[e] = true;
                }
            }
        }
        self.delay_valid = true;
        self.delay_until = until;
        let mut flowing: Vec<f64> = (0..n)
            .filter(|&e| rate[e] > 0.0 && mature[e])
            .map(|e| rate[e])
            .collect();
        if flowing.is_empty() {
            self.delay_scale.iter_mut().for_each(|s| *s = 1.0);
            return;
        }
        let mid = flowing.len() / 2;
        let (_, &mut median, _) = flowing.select_nth_unstable_by(mid, |a, b| a.total_cmp(b));
        for (e, s) in self.delay_scale.iter_mut().enumerate() {
            *s = if rate[e] > 0.0 {
                median / rate[e].max(median / DELAY_SCALE_MAX)
            } else {
                1.0
            };
            if !mature[e] {
                *s = s.min(1.0);
            }
        }
    }

    /// Rebuilds the price cache from the current queues.
    fn refresh_price_cache(&mut self) {
        if self.p.price_delay && !self.delay_valid {
            self.refresh_delay_scale();
        }
        let n = self.trees.len();
        self.pc_rest.resize(n, 0);
        self.pc_first.resize(n, vec![]);
        for k in 0..n {
            let t = &self.trees[k];
            self.pc_rest[k] = t
                .edges
                .iter()
                .filter(|&&e| self.edge_from[e] != self.source)
                .map(|&e| self.priced(e, self.edge_queue(e)))
                .sum();
            let mut sub = vec![0u64; t.path.len()];
            for i in (0..t.path.len()).rev() {
                let (e, parent) = t.path[i];
                if parent != usize::MAX {
                    let v = self.priced(e, self.edge_queue(e)) + sub[i];
                    sub[parent] = sub[parent].max(v);
                }
            }
            self.pc_first[k] = t
                .path
                .iter()
                .enumerate()
                .filter(|(_, (_, parent))| *parent == usize::MAX)
                .map(|(i, &(e, _))| (e, sub[i]))
                .collect();
        }
        let m = self.lag_allow();
        if m > 0 && self.p.price_path {
            self.pc_top.resize(n, vec![]);
            self.pc_held.resize(n, vec![]);
            for k in 0..n {
                let t = &self.trees[k];
                let len = t.path.len();
                let mut held: Vec<Option<u64>> = vec![];
                // rest[i]: path cost to the head of path[i] below its first hop
                let mut rest = vec![0u64; len];
                let mut group = vec![0usize; len];
                let mut groups: Vec<(usize, Vec<u64>)> = vec![];
                for i in 0..len {
                    let (e, parent) = t.path[i];
                    if parent == usize::MAX {
                        group[i] = groups.len();
                        groups.push((e, vec![]));
                        held.push(None);
                    } else {
                        rest[i] = rest[parent].saturating_add(self.priced(e, self.edge_queue(e)));
                        group[i] = group[parent];
                    }
                    if self.is_receiver[self.edge_to[e]] {
                        groups[group[i]].1.push(rest[i]);
                        if self.held(k, self.edge_to[e]) {
                            let g = &mut held[group[i]];
                            *g = Some(g.map_or(rest[i], |c| c.max(rest[i])));
                        }
                    }
                }
                for (_, v) in groups.iter_mut() {
                    if v.len() > m + 1 {
                        v.select_nth_unstable_by(m, |a, b| b.cmp(a));
                        v.truncate(m + 1);
                    }
                }
                self.pc_held[k] = groups
                    .iter()
                    .zip(held)
                    .filter_map(|((e, _), c)| c.map(|c| (*e, c)))
                    .collect();
                self.pc_top[k] = groups;
            }
        }
        self.pc_valid = true;
    }

    /// With m > 0, the receiver path a candidate's admission price counts, as (cost, index
    /// into `order`): the (m+1)-th costliest, or a costlier one to a receiver in `held`
    /// (`straggle_catch`); (0, usize::MAX) with at most m receivers and none held.
    fn straggle_costliest(
        &self,
        order: &[(usize, usize)],
        cost: &[f64],
        m: usize,
        held: &[bool],
    ) -> (f64, usize) {
        let mut idx: Vec<usize> = (0..order.len())
            .filter(|&i| self.is_receiver[self.edge_to[order[i].0]])
            .collect();
        let mut best = if idx.len() > m {
            idx.select_nth_unstable_by(m, |&a, &b| cost[b].total_cmp(&cost[a]));
            (cost[idx[m]], idx[m])
        } else {
            (0.0, usize::MAX)
        };
        for &i in &idx {
            if held[self.edge_to[order[i].0]] && (best.1 == usize::MAX || cost[i] > best.0) {
                best = (cost[i], i);
            }
        }
        best
    }

    /// P_k computed from the edges (the cache's reference).
    pub fn price_direct(&self, k: usize) -> u64 {
        if self.p.price_path {
            let t = &self.trees[k];
            let mut cost: Vec<u64> = Vec::with_capacity(t.path.len());
            let mut best = 0;
            for &(e, parent) in &t.path {
                let c =
                    self.priced(e, self.source_queue(e))
                        .saturating_add(if parent == usize::MAX {
                            0
                        } else {
                            cost[parent]
                        });
                cost.push(c);
                best = best.max(c);
            }
            let m = self.lag_allow();
            if m > 0 {
                let mut at: Vec<u64> = t
                    .path
                    .iter()
                    .zip(&cost)
                    .filter(|((e, _), _)| self.is_receiver[self.edge_to[*e]])
                    .map(|(_, &c)| c)
                    .collect();
                let held = t
                    .path
                    .iter()
                    .zip(&cost)
                    .filter(|((e, _), _)| self.held(k, self.edge_to[*e]))
                    .map(|(_, &c)| c)
                    .max()
                    .unwrap_or(0);
                return kth_largest(&mut at, m).max(held);
            }
            return best;
        }
        self.trees[k]
            .edges
            .iter()
            .map(|&e| self.priced(e, self.source_queue(e)))
            .sum()
    }
    /// Q-hat of edge `e`: the tail's queue plus the head's unread bytes.
    pub fn edge_queue(&self, e: usize) -> u64 {
        self.edge_q[e] + self.edge_in_q[e]
    }
    /// Q-hat of edge `e` plus its virtual queue (nonzero only on source edges).
    /// A queue of `q` symbols on edge `e` as priced: as is, or with `price_delay` the
    /// symbols the median delivering edge would take as long to drain.
    pub fn priced(&self, e: usize, q: u64) -> u64 {
        if self.p.price_delay {
            (q as f64 * self.delay_scale[e]).round() as u64
        } else {
            q
        }
    }
    pub fn source_queue(&self, e: usize) -> u64 {
        self.edge_queue(e) + self.vq[e]
    }
    fn virtual_queues_on(&self) -> bool {
        self.p.virtual_queues && self.late_binding()
    }
    /// Late binding: the open window room of the trees waiting on each source edge. A
    /// tree blocked by full first hops waits only on those; its other first hops are
    /// free, and charging them would raise the price of every tree that shares them.
    fn refresh_virtual_queues(&mut self) {
        if !self.virtual_queues_on() {
            return;
        }
        self.vq.iter_mut().for_each(|q| *q = 0);
        for k in 0..self.trees.len() {
            if !self.trees[k].active {
                continue;
            }
            let room = self.room(k);
            if room == 0 {
                continue;
            }
            let blocked = self.source_blocked(k);
            for i in 0..self.trees[k].first_hop.len() {
                let e = self.trees[k].first_hop[i];
                if !blocked || self.source_full(e) {
                    self.vq[e] += room;
                }
            }
        }
        // the price cache holds no source edge, so it stays valid
    }
    /// The head-reported unread part of Q-hat of edge `e`.
    pub fn edge_inbound(&self, e: usize) -> u64 {
        self.edge_in_q[e]
    }
    /// The static dispatch share of slot `k` (empty under price dispatch).
    pub fn static_share(&self, k: usize) -> Option<f64> {
        self.static_share.get(k).copied()
    }
    pub fn source_symbols_assigned(&self) -> u64 {
        self.next_source
    }
    pub fn extras(&self) -> u64 {
        self.extra
    }
    /// Forced extras queued by `request_extras` and not yet assigned.
    pub fn pending_extras(&self) -> u64 {
        self.forced.iter().map(|&(_, n)| n).sum()
    }
    pub fn session_complete(&self) -> Option<Nanos> {
        self.session_complete
    }
    pub fn sweep(&self) -> Option<Nanos> {
        self.sweep
    }
    pub fn halted(&self) -> bool {
        self.halted || self.session_complete.is_some()
    }
    /// Every assigned symbol is known to have reached every receiver.
    pub fn all_delivered(&self) -> bool {
        (0..self.trees.len()).all(|k| self.fhat_min(k) == 0)
    }
    pub fn active_count(&self) -> usize {
        self.trees.iter().filter(|t| t.active).count()
    }

    /// The effective target, Eq. (taper): `min(V, max(V_min, R_rem / N))` in object
    /// mode with the taper on, `V` otherwise.
    pub fn v_eff(&self) -> f64 {
        match self.total_source {
            Some(total) if self.p.taper => self.p.v.min(
                self.p
                    .v_min
                    .max((total - self.next_source) as f64 / self.p.taper_n),
            ),
            _ => self.p.v,
        }
    }

    // ----- inputs -----

    /// The current local queue of one of the source's outgoing edges, in symbols.
    pub fn set_local_queue(&mut self, e: usize, q: u64) {
        self.set_local_queue_parts(e, q, 0);
    }

    /// The local queue of a source edge in two parts: symbols still in user space (`fifo`,
    /// which late binding tests) and symbols' worth of unsent kernel bytes (`kernel`). The
    /// edge's price counts both.
    pub fn set_local_queue_parts(&mut self, e: usize, fifo: u64, kernel: u64) {
        if self.edge_from[e] == self.source {
            self.edge_q[e] = fifo + kernel;
            self.edge_fifo[e] = fifo;
        }
    }

    /// Stops assigning for good (end of a saturated run).
    pub fn halt(&mut self) {
        self.halted = true;
    }

    /// Queues `count` extra symbols (fresh ESIs) of `block`; the next `tick`s assign
    /// them, one per writable tree of lowest price, before anything else. They respect
    /// the windows and count toward `extras()`. Object mode only.
    pub fn request_extras(&mut self, block: usize, count: u64) -> Result<(), String> {
        if self.total_source.is_none() || block >= self.block_k.len() {
            return Err(format!("no block {block} to repair"));
        }
        if count > 0 {
            self.forced.push_back((block, count));
            self.counters.extras_requested += count;
        }
        Ok(())
    }

    /// Takes in one report arriving at sender time
    /// `now`. Returns whether it was accepted; a report not newer than the newest one
    /// from that node is ignored.
    pub fn on_report(&mut self, now: Nanos, r: &TbpReportIn) -> bool {
        let u = r.node;
        if u >= self.nodes || u == self.source {
            self.counters.reports_rejected += 1;
            return false;
        }
        if r.seq <= self.report_seq[u] {
            self.counters.reports_stale += 1;
            return false;
        }
        self.reports_seen += 1;
        for &(e, q) in &r.edges {
            if e < self.edge_q.len() && self.edge_from[e] == u {
                self.edge_q[e] = q as u64;
            }
        }
        if self.p.inbound_backlog {
            for &(e, q) in &r.in_edges {
                if e < self.edge_in_q.len() && self.edge_to[e] == u {
                    self.edge_in_q[e] = q as u64;
                }
            }
        }
        // Same-node clock difference only.
        let dt = secs(r.node_mono_ns.saturating_sub(self.prev_node_mono_ns[u]));
        let mut new_r = self.report_r[u].clone();
        for &(k, count) in &r.trees {
            if k < self.trees.len() {
                // Cumulative and never beyond what was assigned.
                new_r[k] = count.min(self.trees[k].sent.count).max(new_r[k]);
            }
        }
        // `new_r` has one entry per tree slot.
        for (k, &r_k) in new_r.iter().enumerate() {
            let growth = r_k - self.report_r[u][k];
            if growth > 0
                && let Some(at) = self.trees[k].sent.get(r_k)
            {
                // Assignment to receipt of the report, both on the sender's clock.
                let delay = secs(now.saturating_sub(at));
                self.base_delay[u][k] = self.base_delay[u][k].min(delay);
                if self.src_first.is_none() && self.is_receiver[u] {
                    // the catch-up horizon's clock: the windows filled before it don't count
                    self.src_first = Some((now, self.next_source));
                }
            }
            let tau = self.trees[k].rtt.max(0.05);
            let gain = 1.0 - (-dt / tau).exp();
            if dt > 0.0 {
                self.rate[u][k] = (1.0 - gain) * self.rate[u][k] + gain * growth as f64 / dt;
            }
            if self.p.eg_rate_tau_s > 0.0 && growth > 0 {
                // a symbol received ends the quiet spell even in a report that took no
                // time on the receiver's clock (the rate is sampled only when it did)
                self.eg_quiet[u][k] = 0.0;
            }
            if self.p.eg_rate_hold && dt > 0.0 {
                // A report showing nothing new decays the end game's rate only for the time
                // the first outstanding symbol is overdue (a base delay after assignment):
                // nothing outstanding, or nothing that could have arrived, says nothing.
                // (quiet time, how long that symbol has been overdue)
                let (quiet, overdue) = if growth > 0 {
                    (dt, 0.0)
                } else {
                    match self.trees[k].sent.get(r_k + 1) {
                        None => (0.0, 0.0),
                        Some(at) => {
                            let delay = self.base_delay[u][k];
                            let age = secs(now.saturating_sub(at));
                            if delay.is_finite() {
                                ((age - delay).clamp(0.0, dt), (age - delay).max(0.0))
                            } else {
                                (dt, age)
                            }
                        }
                    }
                };
                let (tau, gain, quiet) = if self.p.eg_rate_tau_s > 0.0 {
                    // Reports drained together each bring their own interval (`dt`, on the
                    // receiver's clock) but are judged at one sender time: the quiet time
                    // charged since the last growth stays within the time the symbol has
                    // been overdue. The time constant is the RTT, at most the cap.
                    let quiet = if growth > 0 {
                        quiet
                    } else {
                        let q = quiet.min((overdue - self.eg_quiet[u][k]).max(0.0));
                        self.eg_quiet[u][k] += q;
                        q
                    };
                    if tau > self.p.eg_rate_tau_s {
                        let t = self.p.eg_rate_tau_s;
                        (t, 1.0 - (-dt / t).exp(), quiet)
                    } else {
                        (tau, gain, quiet)
                    }
                } else {
                    (tau, gain, quiet)
                };
                if growth > 0 {
                    self.rate_eg[u][k] =
                        (1.0 - gain) * self.rate_eg[u][k] + gain * growth as f64 / dt;
                } else if quiet > 0.0 {
                    self.rate_eg[u][k] *= (-quiet / tau).exp();
                }
            }
        }
        let old = std::mem::replace(&mut self.report_r[u], new_r);
        if self.is_receiver[u] {
            // known_d[k] = min over receivers; recomputed only when the last receiver
            // at the minimum moves up (counts never decrease).
            for k in 0..self.trees.len() {
                if self.report_r[u][k] != old[k] && old[k] == self.known_d[k] {
                    self.at_min[k] -= 1;
                    if self.at_min[k] == 0 {
                        let mut min = u64::MAX;
                        let mut count = 0u32;
                        for &d in &self.receivers {
                            let v = self.report_r[d][k];
                            if v < min {
                                min = v;
                                count = 1;
                            } else if v == min {
                                count += 1;
                            }
                        }
                        self.known_d[k] = if count == 0 { 0 } else { min };
                        self.at_min[k] = count;
                    }
                }
            }
        }
        self.pc_valid = false;
        self.delay_valid = false;
        self.clock = self.clock.max(now);

        self.report_seq[u] = r.seq;
        self.report_rx_local[u] = now;
        self.prev_node_mono_ns[u] = r.node_mono_ns;
        self.report_complete[u] |= r.complete;
        if self.total_source.is_some()
            && self.session_complete.is_none()
            && self.receivers.iter().all(|&d| self.report_complete[d])
        {
            self.session_complete = Some(now);
        }
        self.reports_pending = true;
        self.counters.reports_accepted += 1;
        true
    }

    /// One step of the source: retirement, the generator when due, the window update
    /// when reports have arrived, and the assignment loop. Run it whenever a report or
    /// a local queue has changed; running it more often is harmless.
    pub fn tick(&mut self, now: Nanos) -> Result<Vec<Action>, String> {
        let mut out = Vec::new();
        self.clock = self.clock.max(now);
        if self.p.price_delay && now >= self.delay_until {
            // a tree's rate estimates stopped warming up
            self.delay_valid = false;
            self.pc_valid = false;
        }
        if self.lag_allow() > 0 {
            let h = self.gate_horizon(now);
            for k in 0..self.trees.len() {
                if self.trees[k].active {
                    self.refresh_gate(k, h);
                }
            }
        }
        let stopped = self.halted();
        self.refresh_virtual_queues();
        if self.set != TreeSet::Family && !stopped {
            self.generation_idle(now, &mut out);
            if now >= self.next_gen {
                self.generation_call(now, &mut out)?;
                let period = ticks(self.p.gen_period_s).max(1);
                while self.next_gen <= now {
                    self.next_gen += period;
                }
            }
        }
        if !self.pc_valid {
            self.refresh_price_cache();
        }
        if self.reports_pending {
            self.reports_pending = false;
            if !stopped {
                self.update_windows(now);
            }
        }
        if !stopped {
            // new trees and new windows change the room behind each source edge
            self.refresh_virtual_queues();
            self.schedule(now, &mut out);
        }
        if self.session_complete.is_some() && !self.complete_emitted {
            self.complete_emitted = true;
            out.push(Action::SessionComplete);
        }
        Ok(out)
    }

    // ----- window update -----

    fn update_windows(&mut self, now: Nanos) {
        if now == self.last_update {
            return;
        }
        let dt = secs(now - self.last_update);
        let target = self.v_eff();
        self.counters.window_updates += 1;
        if self.p.gain_share > 0.0 && !self.share_valid {
            self.refresh_share();
        }
        for k in 0..self.trees.len() {
            if !self.trees[k].active {
                continue;
            }
            let delivered = self.gate(k);
            // the log keeps every symbol some receiver may still lack
            let floor = self.known_d[k].max(1);
            // With straggle_catch the gate falls back to a receiver once it is held: growth
            // then counts only what passes the gate's earlier mark.
            let growth = delivered.saturating_sub(self.trees[k].update_d);
            let price = self.price(k) as f64;
            let hops = self.gain_hops(k);
            let t = &mut self.trees[k];
            if growth > 0
                && let Some(at) = t.sent.get(delivered)
            {
                let observed = secs(now.saturating_sub(at)).max(1e-9);
                t.rtt = 0.875 * t.rtt + 0.125 * observed;
            }
            if !self.static_share.is_empty() {
                // static baselines: fixed windows
                t.update_d = t.update_d.max(delivered);
                t.limited = false;
                t.sent.prune_below(floor);
                continue;
            }
            // An increase is paced by at least the age of the oldest symbol still in flight: no
            // report covers it yet, so the round trip is at least that long (before the first
            // sample, a deep tree's is well above `rtt_init_s`).
            let mut rtt = t.rtt;
            if self.p.rtt_age_bound
                && target > price
                && let Some(at) = t.sent.get(delivered + 1)
            {
                rtt = rtt.max(secs(now.saturating_sub(at)));
            }
            let mut gamma = if target > price && self.p.gamma_up > 0.0 {
                self.p.gamma_up
            } else {
                self.p.gamma
            };
            if self.p.gain_share > 0.0 {
                gamma = gamma.min(self.p.gain_share / self.share[k].max(1) as f64);
            }
            if self.p.gain_depth > 0.0 && (!self.p.gain_depth_up || target > price) {
                gamma = gamma.min(self.p.gain_depth / hops.max(1) as f64);
            }
            let steer = gamma * (target - price) * dt / rtt;
            let low = price < self.p.theta_lo * target;
            if !low {
                t.ramped = true;
            }
            let mut change = if low && t.limited && !(self.p.beta_once && t.ramped) {
                (self.p.beta * growth as f64).max(steer)
            } else {
                steer
            };
            if !t.limited {
                change = change.min(0.0);
            }
            t.w = (t.w + change).clamp(0.0, self.p.w_max);
            t.update_d = t.update_d.max(delivered);
            t.limited = false;
            // Nothing below D-hat is looked up again (reports only grow).
            t.sent.prune_below(floor);
        }
        self.last_update = now;
    }

    /// gain_share: counts the active trees on every non-source edge and keeps, per tree,
    /// the largest count on its edges (1 for a tree of source edges only).
    fn refresh_share(&mut self) {
        let mut on = vec![0u32; self.edge_from.len()];
        for t in self.trees.iter().filter(|t| t.active) {
            for &e in &t.edges {
                if self.edge_from[e] != self.source {
                    on[e] += 1;
                }
            }
        }
        self.share = self
            .trees
            .iter()
            .map(|t| {
                t.edges
                    .iter()
                    .filter(|&&e| self.edge_from[e] != self.source)
                    .map(|&e| on[e])
                    .max()
                    .unwrap_or(1)
            })
            .collect();
        self.share_valid = true;
    }

    // ----- assignment -----

    fn writable(&self, k: usize) -> bool {
        self.trees[k].active && self.room(k) > 0
    }
    /// The symbols tree k may still take: F-hat < W exactly when F-hat < ceil(W), and with
    /// `straggle_lag` also fewer than ceil(c x W) in flight to the slowest receiver.
    fn room(&self, k: usize) -> u64 {
        let w = self.trees[k].w;
        let room = (w.ceil() as u64).saturating_sub(self.fhat(k));
        if self.p.straggle_lag > 0.0 && self.lag_allow() > 0 {
            let lag = ((self.p.straggle_lag * w).ceil() as u64).saturating_sub(self.fhat_min(k));
            room.min(lag)
        } else {
            room
        }
    }
    /// The first-hop queue at which the source stops assigning to a tree: the late-binding
    /// cap under price dispatch, the FIFO safety cap under the static baselines.
    pub fn source_cap(&self) -> u64 {
        if self.static_share.is_empty() {
            self.fifo_cap.min(self.p.source_cap_symbols)
        } else {
            self.fifo_cap
        }
    }
    /// Whether late binding is on: price dispatch with a source cap below the FIFO cap.
    pub fn late_binding(&self) -> bool {
        self.static_share.is_empty() && self.p.source_cap_symbols < self.fifo_cap
    }
    /// Whether source edge `e` is full: its user-space queue at the source cap under late
    /// binding, otherwise its whole queue at the FIFO cap.
    pub fn source_full(&self, e: usize) -> bool {
        if self.late_binding() {
            self.edge_fifo[e] >= self.p.source_cap_symbols
        } else {
            self.edge_q[e] >= self.fifo_cap
        }
    }
    fn source_blocked(&self, k: usize) -> bool {
        self.trees[k].first_hop.iter().any(|&e| self.source_full(e))
    }
    /// The writable active tree of lowest price; ties go to the first in rotation
    /// from the cursor. Static dispatch: the writable tree of smallest stride pass.
    fn choose_tree(&self) -> Option<usize> {
        let count = self.trees.len();
        if !self.static_share.is_empty() {
            let mut best: Option<(f64, usize)> = None;
            for o in 0..count {
                let k = (self.cursor + o) % count;
                if self.static_share[k] > 0.0 && self.writable(k) && !self.source_blocked(k) {
                    let pass = self.static_pass[k];
                    if best.is_none_or(|(bp, _)| pass < bp) {
                        best = Some((pass, k));
                    }
                }
            }
            return best.map(|(_, k)| k);
        }
        let mut best: Option<(u64, usize)> = None;
        for o in 0..count {
            let k = (self.cursor + o) % count;
            if self.writable(k) && !self.source_blocked(k) {
                let p = self.price(k);
                if best.is_none_or(|(bp, _)| p < bp) {
                    best = Some((p, k));
                }
            }
        }
        best.map(|(_, k)| k)
    }

    fn schedule(&mut self, now: Nanos, out: &mut Vec<Action>) {
        loop {
            let virtual_queues = self.virtual_queues_on();
            for k in 0..self.trees.len() {
                if self.trees[k].active {
                    let blocked = self.writable(k) && self.source_blocked(k);
                    if blocked {
                        self.counters.source_blocked_passes += 1;
                    }
                    // With virtual queues a blocked tree's room is queued (virtually) at its
                    // first hop, as it would be without late binding.
                    if self.fhat(k) as f64 >= self.trees[k].w - 1.0 || (virtual_queues && blocked) {
                        self.trees[k].limited = true;
                    }
                }
            }
            // Forced extras (a repair round) go first, on the lowest-price tree.
            if let Some(&(b, _)) = self.forced.front() {
                let Some(k) = self.choose_tree() else {
                    break;
                };
                self.assign(now, k, b, true, out);
                // the block's cached end-game entry no longer counts this symbol
                self.eg_at = None;
                let front = self.forced.front_mut().unwrap();
                front.1 -= 1;
                if front.1 == 0 {
                    self.forced.pop_front();
                }
                self.cursor = (k + 1) % self.trees.len();
                continue;
            }
            if let Some(total) = self.total_source
                && self.next_source == total
            {
                if self.sweep.is_none() {
                    self.sweep = Some(now);
                    self.sweep_fhat = (0..self.trees.len()).map(|k| self.fhat_min(k)).sum();
                    // Every extra must cover a distinct unacknowledged symbol (an original,
                    // or with eg_recover also an extra).
                    self.extra_limit = self.sweep_fhat;
                    self.incomplete = (0..self.block_k.len()).collect();
                    self.eg_at = None;
                    if self.p.straggle_catch && self.lag_allow() > 0 {
                        // nothing is held once every original is assigned: release the
                        // holds of this tick's gates before the first end-game choice
                        for k in 0..self.trees.len() {
                            if self.trees[k].active {
                                self.refresh_gate(k, f64::INFINITY);
                            }
                        }
                        self.refresh_virtual_queues();
                    }
                }
                if self.p.end_game
                    && let Some((b, k, covered)) = self.substitute_choice(now)
                {
                    self.assign(now, k, b, true, out);
                    // (an extra that covers nothing is its own slot, as a requested repair)
                    if let Some(covered) = covered {
                        self.syms[covered].covered = true;
                        let n = self.syms.len() - 1;
                        self.syms[n].slot = self.syms[covered].slot;
                    }
                    self.cursor = (k + 1) % self.trees.len();
                    continue;
                }
                break;
            }
            let Some(k) = self.choose_tree() else {
                break;
            };
            let block = (self.next_source / self.block_symbols) as usize;
            self.assign(now, k, block, false, out);
            self.cursor = (k + 1) % self.trees.len();
        }
    }

    fn assign(&mut self, now: Nanos, k: usize, block: usize, extra: bool, out: &mut Vec<Action>) {
        debug_assert!(
            self.writable(k),
            "window invariant violated before assignment"
        );
        let generation = self.trees[k].generation;
        if !self.trees[k].announced {
            self.trees[k].announced = true;
            self.counters.descriptors += 1;
            out.push(Action::Descriptor {
                tree: k as u32,
                generation,
                edges: self.trees[k].edges.iter().map(|&e| e as u32).collect(),
            });
        }
        self.trees[k].sent.push(now);
        let seq = self.trees[k].sent.count;
        let index = if self.total_source.is_some() {
            let id = self.syms.len() as u32;
            let index = self.by_block[block].len() as u32;
            self.syms.push(Sym {
                tree: k as u32,
                seq,
                extra,
                covered: false,
                slot: id,
            });
            self.by_block[block].push(id);
            index
        } else {
            (self.next_source % self.block_symbols) as u32
        };
        let mut filled = false;
        for i in 0..self.trees[k].first_hop.len() {
            let e = self.trees[k].first_hop[i];
            self.edge_q[e] += 1;
            self.edge_fifo[e] += 1;
            // one symbol of the tree's room moves from the virtual to the real queue
            self.vq[e] = self.vq[e].saturating_sub(1);
            filled |= self.edge_fifo[e] == self.p.source_cap_symbols;
        }
        if filled {
            // the trees this edge now blocks wait only on their full first hops
            self.refresh_virtual_queues();
        }
        if let Some(&share) = self.static_share.get(k) {
            self.static_pass[k] += 1.0 / share;
        }
        if extra {
            self.extra += 1;
            self.trees[k].extras += 1;
        } else {
            self.next_source += 1;
            self.note_taper(now);
        }
        if self.fhat(k) as f64 >= self.trees[k].w - 1.0 {
            self.trees[k].limited = true;
        }
        out.push(Action::Assign {
            tree: k as u32,
            generation,
            seq,
            block: block as u32,
            index,
            extra,
        });
    }

    fn note_taper(&mut self, now: Nanos) {
        if self.p.taper && self.taper_began.is_none() && self.v_eff() < self.p.v {
            self.taper_began = Some(now);
        }
        if self.total_source == Some(self.next_source) && self.v_eff_at_sweep.is_none() {
            self.v_eff_at_sweep = Some(self.v_eff());
        }
    }

    /// When receiver `d` is expected to hold the `seq`-th symbol of tree `k`, in
    /// seconds from now. `fresh` is a symbol not assigned yet.
    /// The age of `d`'s report is measured on the sender's clock.
    /// The delivery rate of tree `k` at `d` that `eta` divides by (symbols per second).
    fn eg_rate(&self, d: usize, k: usize) -> f64 {
        if self.p.eg_rate_hold {
            self.rate_eg[d][k]
        } else {
            self.rate[d][k]
        }
        .max(1e-6)
    }

    pub fn eta(&self, now: Nanos, k: usize, seq: u64, d: usize, fresh: bool) -> f64 {
        let held = self.report_r[d][k];
        if seq <= held {
            return 0.0;
        }
        let rate = self.eg_rate(d, k);
        let age = secs(now.saturating_sub(self.report_rx_local[d]));
        let delay = self.base_delay[d][k];
        let delay = if delay.is_finite() {
            delay
        } else {
            self.p.rtt_init_s
        };
        let pending = ((seq - held) as f64 / rate - age).max(0.0);
        if !(self.p.eg_rate_hold || self.p.eg_batch) {
            return if fresh { pending.max(delay) } else { pending };
        }
        // In FIFO order on the tree: symbol j arrives no earlier than its due time (a base
        // delay after its assignment; a fresh one is assigned now) nor than one interval of
        // the rate after j - 1, and the first one d lacks not before d's last report was
        // sent. With an interval no shorter than the base delay plus the report's age,
        // `pending` is at least every such bound.
        let gap = 1.0 / rate;
        if gap >= delay + age {
            return pending;
        }
        let t = &self.trees[k];
        let last = seq.min(t.sent.count);
        let mut e = f64::NEG_INFINITY;
        let mut j = held;
        if last > held {
            e = self.eg_fifo_bound(now, k, d, last, held, gap, delay, age);
            j = last;
        }
        if seq > j {
            e = (e + gap).max(delay) + (seq - j - 1) as f64 * gap;
        }
        pending.max(e).max(0.0)
    }

    /// The FIFO bound of `eta` for assigned symbol `seq` (held < seq <= count) on tree `k`
    /// at `d`, seconds from now: e(held+1) = max(due, -age), e(j) = max(e(j-1) + gap,
    /// due(j)). One pass over the assignment times computes it exactly: a symbol due by
    /// -age only follows the one before it, so the pass skips to the first one due after,
    /// then steps one assignment time at a time (all symbols of one time share a due time
    /// and follow the first at the rate). The groups are kept per (receiver, tree) for this
    /// moment while the inputs are unchanged, and extended as symbols are assigned.
    #[allow(clippy::too_many_arguments)]
    fn eg_fifo_bound(
        &self,
        now: Nanos,
        k: usize,
        d: usize,
        seq: u64,
        held: u64,
        gap: f64,
        delay: f64,
        age: f64,
    ) -> f64 {
        let t = &self.trees[k];
        let due = |at: Nanos| delay - secs(now.saturating_sub(at));
        let first_at = t.sent.get(held + 1).unwrap_or(0);
        let key = (
            held,
            gap.to_bits(),
            delay.to_bits(),
            self.report_rx_local[d],
            first_at,
        );
        // The pass from the first symbol lacked to `to`, keeping every group if `keep`.
        let start = |f: &mut EgFifo, to: u64, keep: bool| {
            let e = due(first_at).max(-age);
            let m = t.sent.first_not(|&at| due(at) <= -age);
            let (last, at) = if m > held + 2 {
                ((m - 1).min(t.sent.count), None)
            } else {
                (held + 1, Some(first_at))
            };
            *f = EgFifo {
                key,
                last,
                cur: (held + 1, e, at),
                groups: keep.then(|| vec![(held + 1, e)]),
            };
            Self::eg_fifo_extend(f, t, to, gap, &due);
        };
        let mut cache = self.eg_fifo.borrow_mut();
        if cache.now != now {
            cache.now = now;
            cache.map.clear();
            cache.kept = 0;
        }
        let EgFifoCache {
            map, kept, budget, ..
        } = &mut *cache;
        let f = map.entry((d, k)).or_insert_with(|| EgFifo {
            key,
            last: 0,
            cur: (0, 0.0, None),
            groups: None,
        });
        if f.key != key || f.last <= held {
            if let Some(g) = f.groups.take() {
                *kept -= g.len();
            }
            start(f, seq, false);
        } else {
            *kept += Self::eg_fifo_extend(f, t, seq, gap, &due);
            if *kept > *budget
                && let Some(g) = f.groups.take()
            {
                *kept -= g.len();
            }
        }
        let (s, e) = if seq >= f.cur.0 {
            (f.cur.0, f.cur.1)
        } else {
            if f.groups.is_none() && *kept < *budget {
                let last = f.last;
                start(f, last, true);
                let n = f.groups.as_ref().map_or(0, Vec::len);
                if *kept + n > *budget {
                    f.groups = None;
                } else {
                    *kept += n;
                }
            }
            match &f.groups {
                Some(groups) => groups[groups.partition_point(|&(s, _)| s <= seq) - 1],
                None => {
                    // over the budget: a pass to seq, not kept
                    let mut once = EgFifo {
                        key,
                        last: 0,
                        cur: (0, 0.0, None),
                        groups: None,
                    };
                    start(&mut once, seq, false);
                    (once.cur.0, once.cur.1)
                }
            }
        };
        e + (seq - s) as f64 * gap
    }

    /// Extends a FIFO pass to symbol `to` (or the last assigned), one assignment time at a
    /// time: a symbol assigned with the current group's continues it, measured from its
    /// first, so the bounds do not depend on when the pass was extended. Returns the groups
    /// added to those kept.
    fn eg_fifo_extend(
        f: &mut EgFifo,
        t: &Tree,
        to: u64,
        gap: f64,
        due: &impl Fn(Nanos) -> f64,
    ) -> usize {
        let mut pushed = 0;
        while f.last < to {
            let Some(at) = t.sent.get(f.last + 1) else {
                break;
            };
            let end = (t.sent.first_not(|&x| x <= at) - 1).min(t.sent.count);
            if f.cur.2 != Some(at) {
                let e = (f.cur.1 + (f.last - f.cur.0) as f64 * gap + gap).max(due(at));
                f.cur = (f.last + 1, e, Some(at));
                if let Some(g) = &mut f.groups {
                    g.push((f.last + 1, e));
                    pushed += 1;
                }
            }
            f.last = end;
        }
        pushed
    }

    /// The end game: on the tree
    /// that would get the next symbol (and with `eg_trees` on the other candidate trees),
    /// the block whose completion a fresh symbol advances most, if the gain exceeds that
    /// tree's RTT and the extras sent are fewer than the in-flight count at the sweep.
    /// Returns (block, tree, the symbol the extra covers: an original, or with
    /// `eg_recover` possibly an extra; with `eg_decode` none for a receiver whose K
    /// symbols do not decode).
    fn substitute_choice(&mut self, now: Nanos) -> Option<(usize, usize, Option<usize>)> {
        if self.extra >= self.extra_limit {
            if !self.incomplete.is_empty() {
                self.counters.eg_stop_budget += 1;
            }
            return None;
        }
        let Some(k0) = self.choose_tree() else {
            if !self.incomplete.is_empty() {
                self.counters.eg_stop_tree += 1;
            }
            return None;
        };
        // The arrival estimates change only with the time, reports and tree changes, and a
        // block's entry also when it gets an extra. Up to EG_ALL_RECEIVERS receivers they are
        // reused exactly: only within one instant with no new input (the block just chosen
        // is recomputed), which is what removes a rescan of every incomplete block per extra.
        // Above, or at any size with eg_refresh_s, they are reused for up to report_min_s
        // (eg_refresh_s when set).
        let cached = self.receivers.len() > EG_ALL_RECEIVERS || self.p.eg_refresh_s > 0.0;
        let refresh = ticks(if self.p.eg_refresh_s > 0.0 {
            self.p.eg_refresh_s
        } else {
            self.p.report_min_s
        })
        .max(1);
        let inputs = (
            self.counters.reports_accepted,
            self.counters.activations,
            self.counters.retirements,
        );
        let rebuild = if !cached {
            self.eg_always_rebuild || self.eg_at != Some(now) || self.eg_inputs != inputs
        } else {
            // A tree added or retired since the last rebuild changes the slot list `eg_top`
            // is indexed by: rebuild then too.
            self.eg_at
                .is_none_or(|at| now.saturating_sub(at) >= refresh)
                || self.eg_inputs.1 != inputs.1
                || self.eg_inputs.2 != inputs.2
        };
        // Entries computed at this call need no recomputation below.
        if rebuild {
            self.eg_rebuild(now);
        } else {
            if self.eg_at != Some(now) {
                self.counters.eg_reuses += 1;
            }
            if let Some(i) = self.eg_stale.take() {
                let b = self.eg[i].b;
                match self.eg_entry(now, b) {
                    Some(entry) => self.eg[i] = entry,
                    None => {
                        self.eg.remove(i);
                        self.incomplete.retain(|&x| x != b);
                    }
                }
            }
        }
        // Entries computed at this moment with no report since (by this call or an earlier
        // one at the same time) need no recomputation below.
        let stamp = Some((now, self.reports_seen));
        let mut current: Vec<bool> = self.eg.iter().map(|e| e.at == stamp).collect();
        self.eg_stale = None;
        let recover = self.p.eg_recover && self.static_share.is_empty();
        // With eg_recover or eg_batch and the cache reused across instants (above
        // EG_ALL_RECEIVERS, or with eg_refresh_s), where it may be a refresh period
        // old, the leading candidate's block is recomputed before use and re-scored on
        // every candidate tree, its candidates replaced in the ranking, until the lead is
        // a recomputed one. (A block never in the lead waits for the next rebuild.) Past
        // EG_RECOMPUTE_MAX recomputations the cache is rebuilt and ranked again.
        let stale = (recover || self.p.eg_batch) && cached;
        let mut recomputed = 0;
        'rank: loop {
            let trees = self.eg_candidate_trees(now, k0);
            let mut cand: Vec<EgCand> = Vec::new();
            for (t, &k) in trees.iter().enumerate() {
                // Arrival estimate of a fresh symbol on tree k, per receiver, computed once.
                let mut fresh = vec![f64::NAN; self.nodes];
                for (i, entry) in self.eg.iter().enumerate() {
                    if !self.eg_no_prune && !self.eg_may_gain(now, entry, k, &mut fresh) {
                        continue;
                    }
                    let (gain, new_completion) =
                        self.eg_gain(now, entry, k, &mut fresh, usize::MAX);
                    if self.eg_worth(entry, k, gain, new_completion) {
                        cand.push((gain, t, i, new_completion, current[i], usize::MAX));
                    }
                }
            }
            if cand.is_empty() {
                // (an entry with no receivers is a block found complete since the last rebuild)
                if self.eg.iter().any(|e| !e.rx.is_empty()) {
                    self.counters.eg_stop_gain += 1;
                }
                return None;
            }
            cand.sort_by(eg_rank);
            let mut cleared = false;
            let mut j = 0;
            // Capped batches that no longer led, best first.
            let mut aside: BinaryHeap<EgRanked> = BinaryHeap::new();
            loop {
                let from_aside = aside
                    .peek()
                    .is_some_and(|a| cand.get(j).is_none_or(|c| eg_rank(&a.0, c).is_lt()));
                let next = if from_aside {
                    aside.pop().map(|a| a.0)
                } else {
                    cand.get(j).copied()
                };
                let Some((mut gain, t, i, mut new_completion, scored, cap0)) = next else {
                    break;
                };
                let k = trees[t];
                if stale && !scored {
                    recomputed += 1;
                    if recomputed > EG_RECOMPUTE_MAX {
                        self.eg_rebuild(now);
                        current = vec![true; self.eg.len()];
                        continue 'rank;
                    }
                    let b = self.eg[i].b;
                    // A block now complete keeps an empty entry until the next rebuild.
                    self.eg[i] = self.eg_entry(now, b).unwrap_or_else(|| {
                        self.incomplete.retain(|&x| x != b);
                        EgEntry {
                            b,
                            ..Default::default()
                        }
                    });
                    let mut rest: Vec<_> = cand.drain(j..).filter(|c| c.2 != i).collect();
                    aside.retain(|a| a.0.2 != i);
                    for (tt, &kk) in trees.iter().enumerate() {
                        let mut fresh = vec![f64::NAN; self.nodes];
                        let (gain, completion) =
                            self.eg_gain(now, &self.eg[i], kk, &mut fresh, usize::MAX);
                        if self.eg_worth(&self.eg[i], kk, gain, completion) {
                            rest.push((gain, tt, i, completion, true, usize::MAX));
                        }
                    }
                    rest.sort_by(eg_rank);
                    cand.extend(rest);
                    continue;
                }
                if !from_aside {
                    j += 1;
                }
                let entry = &self.eg[i];
                let ids = &self.by_block[entry.b];
                // With eg_recover or eg_batch, only receivers still lacking the block decide what
                // is late, and no extra goes to a block every examined receiver now reports
                // complete.
                let lacking: Vec<bool> = entry
                    .rx
                    .iter()
                    .map(|&(d, _, _)| {
                        !(recover || self.p.eg_batch)
                            || !self
                                .decodable(entry.b, |x| x.seq <= self.report_r[d][x.tree as usize])
                    })
                    .collect();
                if !lacking.contains(&true) {
                    cleared = true;
                    continue;
                }
                // Cover a symbol that is still unacknowledged and predicted late: an original,
                // or with eg_recover also an extra, one that is itself stuck behind a slow
                // link. Without eg_batch any late extra may be covered. With eg_batch an extra
                // only when its whole slot is late at a receiver lacking the block by more
                // than the RTT (`Params::eg_recover`): scored against the originals, a batch
                // would otherwise pay for ever smaller replacements of extras.
                let slots = recover && self.p.eg_batch;
                let margin = self.trees[k].rtt;
                let unreceived_after = |y: Sym, d: usize, by: f64| {
                    y.seq > self.report_r[d][y.tree as usize]
                        && self.eta(now, y.tree as usize, y.seq, d, false) > by
                };
                // A receiver's own completion of the block later than `after`, before the
                // extras sent at this instant: a batch is judged against the state before it
                // (as eg_worth judges it against the originals), so one credited for several
                // re-covers is not cut short by its own first extras. (Including them only
                // brings the completion forward: the cached arrivals settle most cases.)
                let sent_now =
                    |y: Sym| y.extra && self.trees[y.tree as usize].sent.get(y.seq) == Some(now);
                // (a block's symbols are listed in assignment order: if any went out now, the
                // last did)
                let batch_now = ids.last().is_some_and(|&j| sent_now(self.syms[j as usize]));
                // (per receiver of the entry, computed once for this candidate)
                let before_kth = RefCell::new(vec![None; if slots { entry.rx.len() } else { 0 }]);
                let completes_after = |i: usize, d: usize, eta: &[f64], need: usize, after: f64| {
                    if eta[need - 1] > after {
                        return true;
                    }
                    if !batch_now {
                        return false;
                    }
                    let mut memo = before_kth.borrow_mut();
                    let kth = *memo[i].get_or_insert_with(|| {
                        let mut before: Vec<f64> = ids
                            .iter()
                            .map(|&j| self.syms[j as usize])
                            .filter(|&y| !sent_now(y))
                            .map(|y| self.eta(now, y.tree as usize, y.seq, d, false))
                            .collect();
                        if before.len() < need {
                            return f64::INFINITY;
                        }
                        before.select_nth_unstable_by(need - 1, f64::total_cmp);
                        before[need - 1]
                    });
                    kth > after
                };
                let late =
                    |id: usize, by: f64| {
                        let x = self.syms[id];
                        if x.covered || (x.extra && !recover) {
                            return false;
                        }
                        if !(slots && x.extra) {
                            return entry
                                .rx
                                .iter()
                                .zip(&lacking)
                                .any(|(&(d, _, _), &lack)| lack && unreceived_after(x, d, by));
                        }
                        // A slot rooted at an extra (a requested repair) is never re-covered.
                        if self.syms[x.slot as usize].extra {
                            return false;
                        }
                        // The receiver must itself complete the block (its need-th arrival, before
                        // this instant's extras) and get every copy of the slot later than the
                        // batch by more than the RTT (to 1 ns, as in eg_worth).
                        // (x and its original first: the scan for the other copies is rarely due)
                        let after = by + margin + 1e-9;
                        let root = self.syms[x.slot as usize];
                        entry.rx.iter().zip(&lacking).enumerate().any(
                            |(i, ((d, eta, need), &lack))| {
                                lack && completes_after(i, *d, eta, *need, after)
                                    && unreceived_after(x, *d, after)
                                    && unreceived_after(root, *d, after)
                                    && ids.iter().all(|&j| {
                                        let y = self.syms[j as usize];
                                        y.slot != x.slot || unreceived_after(y, *d, after)
                                    })
                            },
                        )
                    };
                // With eg_decode, a receiver that holds K or more of the block's symbols and
                // still cannot decode them needs a symbol beyond the copies extras stand in for
                // (those it lacks may all be covered already, by the extras it holds). An extra
                // that covers nothing may go for it when nothing else of the block reaches it
                // by the new completion `by` (so the extra is what it waits for), and no other
                // extra that covers nothing (one whose slot is rooted at an extra: a requested
                // repair, an extra sent for decoding, or a copy of either) is on its way there
                // in time (by `by` and the RTT, as eg_recover judges a stuck slot). It counts as
                // one symbol to cover. (`need` exceeds K exactly for such a receiver, as
                // eg_entry set it; a cached entry may predate the receiver's latest report, so
                // its symbols are tested again last.)
                let uncovered_for = |by: f64| {
                    self.p.eg_decode
                        && entry.rx.iter().any(|(d, eta, need)| {
                            let d = *d;
                            let has = |x: Sym| x.seq <= self.report_r[d][x.tree as usize];
                            *need > self.block_k[entry.b] as usize
                                && eta[need - 1] > by
                                && !ids.iter().any(|&j| {
                                    let y = self.syms[j as usize];
                                    y.extra
                                        && self.syms[y.slot as usize].extra
                                        && !has(y)
                                        && !unreceived_after(y, d, by + margin + 1e-9)
                                })
                                && !self.decodable(entry.b, has)
                        })
                };
                let mut uncovered = false;
                // With eg_batch, a batch larger than the symbols it may cover is scored again
                // with only that many (until they agree), dropped if no longer worth it (a
                // gain stop), and ranked again if it no longer leads. The count stops at the
                // batch's size and keeps the first such symbol, the one the extra covers.
                let mut first = None;
                if self.p.eg_batch {
                    let need = self.block_k[entry.b] as usize;
                    let mut cap = cap0;
                    let mut worth = true;
                    loop {
                        let size = self.eg_batch_size(k, need, cap);
                        let mut n = 0;
                        first = None;
                        for &id in ids {
                            if late(id as usize, new_completion) {
                                first = first.or(Some(id as usize));
                                n += 1;
                                if n >= size {
                                    break;
                                }
                            }
                        }
                        uncovered = n == 0 && uncovered_for(new_completion);
                        if uncovered {
                            n = 1;
                        }
                        if n == 0 || n >= size {
                            break;
                        }
                        cap = n;
                        let mut fresh = vec![f64::NAN; self.nodes];
                        let (g, c) = self.eg_gain(now, entry, k, &mut fresh, cap);
                        if !self.eg_worth(entry, k, g, c) {
                            worth = false;
                            break;
                        }
                        (gain, new_completion) = (g, c);
                    }
                    if !worth {
                        continue;
                    }
                    let capped = (gain, t, i, new_completion, scored, cap);
                    let behind = |c: &EgCand| eg_rank(&capped, c).is_gt();
                    if cap < cap0
                        && (cand.get(j).is_some_and(behind)
                            || aside.peek().is_some_and(|a| behind(&a.0)))
                    {
                        aside.push(EgRanked(capped));
                        continue;
                    }
                }
                let covered = if self.p.eg_batch {
                    first
                } else {
                    let found = ids
                        .iter()
                        .map(|&id| id as usize)
                        .find(|&id| late(id, new_completion));
                    uncovered = found.is_none() && uncovered_for(new_completion);
                    found
                };
                if covered.is_some() || uncovered {
                    self.eg_stale = Some(i);
                    if k != k0 {
                        self.counters.eg_other_tree += 1;
                    }
                    if uncovered {
                        self.counters.eg_decode_extras += 1;
                    }
                    return Some((entry.b, k, covered));
                }
                cleared = true;
            }
            if cleared {
                self.counters.eg_stop_cover += 1;
            } else if self.eg.iter().any(|e| !e.rx.is_empty()) {
                // every candidate fell to the RTT once recomputed or capped
                self.counters.eg_stop_gain += 1;
            }
            return None;
        }
    }

    /// The gain of fresh symbols on tree `k` for a block (the cut in its predicted
    /// completion: from one symbol, or with eg_batch from as many as it needs, the budget
    /// allows and the tree's window has room for) and the completion with them. `fresh`
    /// caches, per receiver, the arrival estimate of the tree's next fresh symbol (NaN: not
    /// yet computed); with eg_batch the j-th next one is expected j intervals of the tree's
    /// rate there after it (`eta` of a fresh symbol is exactly that, or the base delay if
    /// later, so the spacing holds from the first arrival on).
    fn eg_gain(
        &self,
        now: Nanos,
        entry: &EgEntry,
        k: usize,
        fresh: &mut [f64],
        cap: usize,
    ) -> (f64, f64) {
        let fresh_seq = self.trees[k].sent.count + 1;
        let batch = self.eg_batch_size(k, self.block_k[entry.b] as usize, cap);
        let mut new_completion: f64 = 0.0;
        for (d, eta, need) in &entry.rx {
            let need = *need;
            // a receiver expected to hold the block now gains nothing
            if eta[need - 1] == 0.0 {
                continue;
            }
            if fresh[*d].is_nan() {
                fresh[*d] = self.eta(now, k, fresh_seq, *d, true);
            }
            let f = fresh[*d];
            let next = if batch == 1 {
                if need == 1 {
                    eta[0].min(f)
                } else {
                    eta[need - 1].min(eta[need - 2].max(f))
                }
            } else if f >= eta[need - 1] {
                // no fresh symbol arrives before the need-th
                eta[need - 1]
            } else {
                // the need-th earliest of the block's symbols and `batch` fresh ones
                let step = 1.0 / self.eg_rate(*d, k);
                let (mut i, mut j, mut at) = (0, 0, 0.0);
                for _ in 0..need {
                    let fj = f + j as f64 * step;
                    if j < batch && (i == eta.len() || fj < eta[i]) {
                        at = fj;
                        j += 1;
                    } else {
                        at = eta[i];
                        i += 1;
                    }
                }
                at
            };
            new_completion = new_completion.max(next);
        }
        (entry.completion - new_completion, new_completion)
    }

    /// The fresh symbols on tree `k` a block's gain counts: 1, or with eg_batch as many as
    /// it needs, the budget allows, the tree's window has room for and `cap` allows.
    fn eg_batch_size(&self, k: usize, need: usize, cap: usize) -> usize {
        if self.p.eg_batch {
            let budget = self.extra_limit.saturating_sub(self.extra) as usize;
            need.min(budget).min(self.room(k) as usize).min(cap).max(1)
        } else {
            1
        }
    }

    /// Whether `eg_worth` can hold for a block on tree `k` at all, from a lower bound `m` on
    /// its new completion: `eg_gain` returns `completion - new` and `eg_worth` also tests
    /// `orig - new`, and subtracting a larger value never gives a larger result (rounding
    /// included), so a block that fails `eg_worth` with `m` in place of `new` fails it.
    /// - First `m = 0` (a new completion is never negative): a block due within k's RTT
    ///   (with eg_batch: due anyway, without extras, within it) cannot pass.
    /// - Then `m = min(completion, f)`, with `f` the fresh arrival on k at the receiver
    ///   `late` whose need-th arrival is the completion. `eg_gain` counts that receiver
    ///   (its need-th arrival is positive) and in every case gives it a need-th arrival of
    ///   at least `m`: of its old arrivals fewer than `need` precede `eta[need - 1]`, and
    ///   no fresh one precedes `f`, so fewer than `need` arrivals precede `m` in all. The
    ///   new completion is the maximum over the receivers counted, so at least that.
    ///   (This relies on `eta` never returning NaN, which marks an unfilled `fresh` slot.)
    ///
    /// Skipping a block leaves the candidates exactly as they were: `eg_gain`'s only side
    /// effects fill `fresh` (per tree, with the value used here) and, through `eta`, the
    /// `eg_fifo` cache, whose values do not depend on the order of lookups.
    fn eg_may_gain(&self, now: Nanos, entry: &EgEntry, k: usize, fresh: &mut [f64]) -> bool {
        let rtt = self.trees[k].rtt;
        let passes = |m: f64| {
            if self.p.eg_batch {
                entry.completion - m > 1e-9 && entry.orig - m > rtt + 1e-9
            } else {
                entry.completion - m > rtt
            }
        };
        if !passes(0.0) {
            return false;
        }
        let d = entry.rx[entry.late].0;
        if fresh[d].is_nan() {
            fresh[d] = self.eta(now, k, self.trees[k].sent.count + 1, d, true);
        }
        passes(entry.completion.min(fresh[d]))
    }

    /// Whether fresh symbols on tree `k` with this gain and completion are worth an extra:
    /// the gain exceeds the tree's RTT; with eg_batch, the batch still cuts the predicted
    /// completion and its completion beats the block's originals alone by the RTT (so a
    /// batch, once started, is finished even as each further extra gains less).
    fn eg_worth(&self, entry: &EgEntry, k: usize, gain: f64, new_completion: f64) -> bool {
        if self.p.eg_batch {
            // (a tie with the RTT, to rounding, is not worth it: neither is its remainder)
            gain > 1e-9 && entry.orig - new_completion > self.trees[k].rtt + 1e-9
        } else {
            gain > self.trees[k].rtt
        }
    }

    /// The trees an end-game extra may go on: `k0`, the tree that would get the next
    /// symbol, then with `eg_trees` = n, taking incomplete blocks from the latest predicted
    /// completion, for each of up to n distinct receivers they wait for (where a block's
    /// need-th symbol arrives last), the writable tree with the earliest fresh arrival
    /// there. Static dispatch keeps its own tree.
    fn eg_candidate_trees(&self, now: Nanos, k0: usize) -> Vec<usize> {
        let mut trees = vec![k0];
        if self.p.eg_trees == 0 || !self.static_share.is_empty() || self.eg.is_empty() {
            return trees;
        }
        // Every receiver at a block's latest need-th arrival (ties included), with the
        // symbols it still lacks among its need earliest.
        let mut late: Vec<(f64, usize, usize)> = Vec::new();
        for entry in &self.eg {
            let Some(last) = entry
                .rx
                .iter()
                .map(|(_, eta, need)| eta[need - 1])
                .max_by(f64::total_cmp)
            else {
                continue;
            };
            late.extend(
                entry
                    .rx
                    .iter()
                    .filter(|(_, eta, need)| eta[need - 1] == last)
                    .map(|(d, eta, need)| {
                        let short = eta[..*need].iter().filter(|&&e| e > 0.0).count();
                        (entry.completion, *d, short.max(1))
                    }),
            );
        }
        // Latest completion first; ties keep block order (stable sort).
        late.sort_by(|a, b| b.0.total_cmp(&a.0));
        let mut seen: Vec<usize> = Vec::new();
        for (_, d, short) in late {
            if seen.len() == self.p.eg_trees {
                break;
            }
            if seen.contains(&d) {
                continue;
            }
            seen.push(d);
            // the earliest fresh arrival, and with eg_batch also the earliest end of a batch
            // of the symbols d lacks
            let span = if self.p.eg_batch {
                (short - 1) as f64
            } else {
                0.0
            };
            let mut best: Option<(f64, usize)> = None;
            let mut best_batch: Option<(f64, usize)> = None;
            for k in 0..self.trees.len() {
                if !self.writable(k) || self.source_blocked(k) {
                    continue;
                }
                let eta = self.eta(now, k, self.trees[k].sent.count + 1, d, true);
                if best.is_none_or(|(b, _)| eta < b) {
                    best = Some((eta, k));
                }
                let end = eta + span / self.eg_rate(d, k);
                if best_batch.is_none_or(|(b, _)| end < b) {
                    best_batch = Some((end, k));
                }
            }
            let batch_tree = best_batch.filter(|_| self.p.eg_batch);
            for (_, k) in best.into_iter().chain(batch_tree) {
                if !trees.contains(&k) {
                    trees.push(k);
                }
            }
        }
        trees
    }

    /// Rebuilds the end-game cache: prunes blocks proven or reported complete and
    /// recomputes every other block's arrival estimates.
    fn eg_rebuild(&mut self, now: Nanos) {
        self.counters.eg_rebuilds += 1;
        self.eg_at = Some(now);
        self.eg_stale = None;
        self.eg_inputs = (
            self.counters.reports_accepted,
            self.counters.activations,
            self.counters.retirements,
        );
        // Above EG_ALL_RECEIVERS, only the latest receivers of each tree are examined:
        // those expected to hold the tree's newest symbol last.
        self.eg_top = if self.receivers.len() > EG_ALL_RECEIVERS {
            (0..self.trees.len())
                .map(|t| {
                    let seq = self.trees[t].sent.count;
                    let mut late: Vec<(f64, usize)> = self
                        .receivers
                        .iter()
                        .map(|&d| (self.eta(now, t, seq, d, false), d))
                        .collect();
                    // with straggle_frac, the m receivers a tree may leave behind too
                    let m = (EG_TOP + self.lag_allow()).min(late.len());
                    if m > 0 {
                        late.select_nth_unstable_by(m - 1, |a, b| b.0.total_cmp(&a.0));
                    }
                    late.truncate(m);
                    let mut v: Vec<usize> = late.into_iter().map(|(_, d)| d).collect();
                    v.sort_unstable();
                    v
                })
                .collect()
        } else {
            vec![]
        };
        let blocks = std::mem::take(&mut self.incomplete);
        let mut keep = Vec::with_capacity(blocks.len());
        let mut eg = Vec::with_capacity(blocks.len());
        for b in blocks {
            if let Some(entry) = self.eg_entry(now, b) {
                keep.push(b);
                eg.push(entry);
            }
        }
        self.incomplete = keep;
        self.eg = eg;
    }

    /// Whether a receiver holding the symbols of block `b` that pass `has` can decode it: K of
    /// them, and with `eg_decode` a set that RaptorQ decodes. (A block's symbols are listed
    /// in assignment order, and a symbol's ESI is its position there.)
    fn decodable(&self, b: usize, has: impl Fn(Sym) -> bool) -> bool {
        let k = self.block_k[b];
        let ids = &self.by_block[b];
        let held = |i: usize| has(self.syms[ids[i] as usize]);
        let n = (0..ids.len()).filter(|&i| held(i)).count() as u64;
        if n < k {
            return false;
        }
        // (all K originals decode)
        if !self.p.eg_decode || (0..k as usize).all(held) {
            return true;
        }
        self.decodes(
            k,
            (0..ids.len())
                .filter(|&i| held(i))
                .map(|i| i as u32)
                .collect(),
        )
    }

    /// Whether RaptorQ decodes a block of `k` source symbols from these distinct ESIs
    /// (sorted here). That depends only on `k` and the set (the rank of their rows in the
    /// code's constraint matrix), so it is tested once per set, on 1-byte zero symbols.
    fn decodes(&self, k: u64, mut esis: Vec<u32>) -> bool {
        if (esis.len() as u64) < k {
            return false;
        }
        if esis.iter().all(|&e| u64::from(e) < k) {
            // all K originals
            return true;
        }
        esis.sort_unstable();
        let key = (k, esis);
        if let Some(&yes) = self.eg_decodes.borrow().get(&key) {
            return yes;
        }
        let yes = raptorq_decodes(k, &key.1);
        let mut cache = self.eg_decodes.borrow_mut();
        if cache.len() >= EG_DECODES_KEEP {
            cache.clear();
        }
        cache.insert(key, yes);
        yes
    }

    /// The end-game entry of block `b`, or None (and the block marked complete) when
    /// its completion is proven by D-hat or reported by every receiver.
    fn eg_entry(&mut self, now: Nanos, b: usize) -> Option<EgEntry> {
        if self.known_block_complete[b] {
            return None;
        }
        let need = self.block_k[b] as usize;
        // A cumulative proof of completion never becomes false.
        if self.decodable(b, |x| x.seq <= self.known_d[x.tree as usize]) {
            self.known_block_complete[b] = true;
            return None;
        }
        let ids = &self.by_block[b];
        let all = self.receivers.len() <= EG_ALL_RECEIVERS;
        let cands: Vec<usize> = if all {
            self.receivers.clone()
        } else {
            let mut v: Vec<usize> = ids
                .iter()
                .flat_map(|&id| {
                    self.eg_top[self.syms[id as usize].tree as usize]
                        .iter()
                        .copied()
                })
                .collect();
            v.sort_unstable();
            v.dedup();
            v
        };
        let holds = |d: usize| self.decodable(b, |x| x.seq <= self.report_r[d][x.tree as usize]);
        let held = |d: usize| {
            ids.iter()
                .filter(|&&id| {
                    let x = self.syms[id as usize];
                    x.seq <= self.report_r[d][x.tree as usize]
                })
                .count()
        };
        // per receiver: whether it lacks the block, its sorted arrival estimates (padded to its
        // need), its need, and its latest original if it lacks the block
        let row = |d: usize| {
            let lacking = !holds(d);
            let mut last_orig: f64 = 0.0;
            let mut eta: Vec<f64> = ids
                .iter()
                .map(|&id| {
                    let x = self.syms[id as usize];
                    let e = self.eta(now, x.tree as usize, x.seq, d, false);
                    if lacking && !x.extra {
                        last_orig = last_orig.max(e);
                    }
                    e
                })
                .collect();
            // with eg_decode, a receiver holding K or more symbols that do not decode needs one
            // more (any symbol still to come is taken to complete it)
            let need = if self.p.eg_decode && lacking {
                need.max(held(d) + 1)
            } else {
                need
            };
            eta.sort_by(f64::total_cmp);
            eta.resize(eta.len().max(need), f64::INFINITY);
            (lacking, eta, need, last_orig)
        };
        let mut rows: Vec<_> = cands.iter().map(|&d| (d, row(d))).collect();
        if rows.iter().all(|(_, r)| !r.0) {
            // Every receiver examined holds the block. Above EG_ALL_RECEIVERS they are only the
            // latest receivers of the block's trees, and the block is complete once every
            // receiver holds it. With eg_decode, a receiver among the others that holds K or
            // more of the block's symbols and cannot decode them is examined as well: it needs
            // one more symbol, which no examined receiver shows.
            let mut complete = true;
            if !all {
                for &d in &self.receivers {
                    if holds(d) {
                        continue;
                    }
                    complete = false;
                    if !self.p.eg_decode {
                        break;
                    }
                    if held(d) >= need && cands.binary_search(&d).is_err() {
                        rows.push((d, row(d)));
                    }
                }
            }
            if complete {
                self.known_block_complete[b] = true;
                return None;
            }
        }
        let mut rx = Vec::with_capacity(rows.len());
        let mut completion: f64 = 0.0;
        let mut late = 0;
        let mut orig: f64 = 0.0;
        for (d, (_, eta, need, last_orig)) in rows {
            orig = orig.max(last_orig);
            if eta[need - 1] > completion {
                late = rx.len();
            }
            completion = completion.max(eta[need - 1]);
            rx.push((d, eta, need));
        }
        Some(EgEntry {
            b,
            rx,
            late,
            completion,
            orig,
            at: Some((now, self.reports_seen)),
        })
    }

    // ----- tree generation, retirement, replacement -----

    fn path_order(&self, edges: &[usize]) -> Vec<(usize, usize)> {
        let mut order: Vec<(usize, usize)> = Vec::with_capacity(edges.len());
        let mut placed = vec![false; edges.len()];
        let mut into = vec![usize::MAX; self.nodes];
        let mut progress = true;
        while order.len() < edges.len() && progress {
            progress = false;
            for (i, &e) in edges.iter().enumerate() {
                if placed[i] {
                    continue;
                }
                let u = self.edge_from[e];
                if u == self.source || into[u] != usize::MAX {
                    let parent = if u == self.source {
                        usize::MAX
                    } else {
                        into[u]
                    };
                    into[self.edge_to[e]] = order.len();
                    order.push((e, parent));
                    placed[i] = true;
                    progress = true;
                }
            }
        }
        assert_eq!(
            order.len(),
            edges.len(),
            "tree edges must form an arborescence"
        );
        order
    }

    fn first_hop_of(&self, edges: &[usize]) -> Vec<usize> {
        edges
            .iter()
            .copied()
            .filter(|&e| self.edge_from[e] == self.source)
            .collect()
    }

    /// Appends a fresh slot.
    fn new_tree(&mut self, edges: Vec<usize>, now: Nanos, generation: u16) -> usize {
        let k = self.trees.len();
        let first_hop = self.first_hop_of(&edges);
        let path = self.path_order(&edges);
        self.trees.push(Tree {
            edges,
            first_hop,
            depth: path_depth(&path),
            path,
            active: true,
            announced: false,
            w: self.p.w_init,
            limited: false,
            ramped: false,
            rtt: self.p.rtt_init_s,
            sent: AssignLog::default(),
            update_d: 0,
            idle_since: None,
            activations: 1,
            first_added: now,
            warm_until: now.saturating_add(ticks(DELAY_WARM_RTTS * self.p.rtt_init_s.max(0.05))),
            last_retired: None,
            extras: 0,
            generation,
        });
        self.share_valid = false;
        for u in 0..self.nodes {
            self.report_r[u].push(0);
            self.rate[u].push(0.0);
            self.rate_eg[u].push(0.0);
            self.eg_quiet[u].push(0.0);
            self.base_delay[u].push(f64::INFINITY);
        }
        self.known_d.push(0);
        self.gate_d.push(0);
        self.catch_held.push(vec![false; self.nodes]);
        self.catch_count.push(0);
        self.at_min.push(self.receivers.len() as u32);
        self.pc_valid = false;
        self.delay_valid = false;
        self.counters.trees_added += 1;
        self.counters.activations += 1;
        k
    }

    /// Reuses the inactive slot `k` (F-hat_k = 0) for a new edge set: a new epoch with
    /// the per-epoch state reset and the cumulative counters kept.
    fn recycle_slot(&mut self, k: usize, edges: Vec<usize>, now: Nanos) {
        debug_assert!(!self.trees[k].active && self.fhat_min(k) == 0);
        let first_hop = self.first_hop_of(&edges);
        let path = self.path_order(&edges);
        self.refresh_gate(k, self.gate_horizon(now));
        let d = self.gate(k);
        let t = &mut self.trees[k];
        t.edges = edges;
        t.first_hop = first_hop;
        t.depth = path_depth(&path);
        t.path = path;
        self.pc_valid = false;
        self.delay_valid = false;
        self.share_valid = false;
        t.active = true;
        t.announced = false;
        t.w = self.p.w_init;
        t.limited = false;
        t.ramped = false;
        t.rtt = self.p.rtt_init_s;
        t.update_d = d;
        t.idle_since = None;
        t.activations += 1;
        t.first_added = now;
        t.warm_until = now.saturating_add(ticks(DELAY_WARM_RTTS * t.rtt.max(0.05)));
        t.generation = t.generation.wrapping_add(1).max(1);
        // S_k (`sent`), D-hat_k and every r_u[k] are cumulative across epochs: kept.
        for u in 0..self.nodes {
            self.rate[u][k] = 0.0;
            self.rate_eg[u][k] = 0.0;
            self.eg_quiet[u][k] = 0.0;
            self.base_delay[u][k] = f64::INFINITY;
        }
        self.counters.trees_added += 1;
        self.counters.activations += 1;
        self.counters.recycles += 1;
    }

    /// Activates `edges`: re-activates the inactive slot with the same edges, else
    /// recycles the inactive slot retired longest ago (F-hat = 0), else appends a slot
    /// below the slot cap. Returns false when no slot is free.
    fn install_tree(&mut self, edges: Vec<usize>, now: Nanos, out: &mut Vec<Action>) -> bool {
        if let Some(k) = self.trees.iter().position(|t| t.edges == edges) {
            debug_assert!(!self.trees[k].active);
            self.refresh_gate(k, self.gate_horizon(now));
            let d = self.gate(k);
            let t = &mut self.trees[k];
            t.active = true;
            t.activations += 1;
            t.idle_since = None;
            t.w = self.p.w_init;
            t.limited = false;
            t.ramped = false;
            t.announced = false;
            self.share_valid = false;
            t.warm_until = now.saturating_add(ticks(DELAY_WARM_RTTS * t.rtt.max(0.05)));
            // Cumulative counters persist across a retirement.
            t.update_d = d;
            self.counters.activations += 1;
            if self.p.price_delay {
                // the delay scale sums the rates of active trees
                self.pc_valid = false;
                self.delay_valid = false;
            }
            out.push(Action::Added {
                tree: k as u32,
                reactivated: true,
            });
            return true;
        }
        let victim = (0..self.trees.len())
            .filter(|&k| !self.trees[k].active && self.fhat_min(k) == 0)
            .min_by_key(|&k| (self.trees[k].last_retired.unwrap_or(0), k));
        let k = if let Some(k) = victim {
            self.recycle_slot(k, edges, now);
            k
        } else if self.trees.len() < self.slot_cap {
            self.new_tree(edges, now, 1)
        } else {
            return false;
        };
        out.push(Action::Added {
            tree: k as u32,
            reactivated: false,
        });
        true
    }

    fn generation_call(&mut self, now: Nanos, out: &mut Vec<Action>) -> Result<(), String> {
        if self.p.price_delay && !self.delay_valid {
            // the search prices queues with the rates of the reports just received
            self.refresh_delay_scale();
        }
        let v = self.v_eff();
        let pf = self.p.pend_fraction;
        self.counters.generator_calls += 1;
        let pend_ticks = ticks(self.p.pend_s);
        while self
            .pend
            .front()
            .is_some_and(|(t, _, _)| now.saturating_sub(*t) >= pend_ticks)
        {
            self.pend.pop_front();
        }
        let mut pend = vec![0.0; self.edge_q.len()];
        for (t, edges, scale) in &self.pend {
            let charge = v * pf * scale * (1.0 - secs(now.saturating_sub(*t)) / self.p.pend_s);
            for &e in edges {
                pend[e] += charge;
            }
        }
        let mut local = vec![0.0; pend.len()];
        // every source edge of a tree is one more copy the source sends
        let full: Vec<f64> = (0..pend.len())
            .map(|e| {
                if self.edge_from[e] == self.source {
                    self.p.eps_s * v
                } else {
                    0.0
                }
            })
            .collect();
        // with straggle_catch, a receiver held on an active tree is never skipped by a
        // candidate's admission price either
        let held_any: Vec<bool> = (0..self.nodes)
            .map(|d| {
                self.p.straggle_catch
                    && (0..self.trees.len()).any(|k| self.trees[k].active && self.held(k, d))
            })
            .collect();
        let mut rejections = 0;
        for _ in 0..self.p.m_gen {
            if self.p.price_delay && !self.delay_valid {
                // a replacement just retired or added a tree
                self.refresh_delay_scale();
            }
            let costs: Vec<f64> = (0..pend.len())
                .map(|e| {
                    self.priced(e, self.source_queue(e)) as f64
                        + pend[e]
                        + local[e]
                        + full[e]
                        + self.p.eps_h
                })
                .collect();
            self.counters.oracle_calls += 1;
            let answer = if self.p.spt_oracle {
                self.oracle.price_spt(&costs, self.p.eps_d)?
            } else {
                self.oracle.price(&costs, self.p.eps_d)?
            };
            let charge = |e: usize| self.priced(e, self.source_queue(e)) as f64 + pend[e] + full[e];
            let path_admission = self.p.path_admission && self.p.price_path;
            let mut costliest: Vec<usize> = Vec::new();
            let mut depth = 1usize;
            let price: f64 = if path_admission {
                let order = self.path_order(&answer.edges);
                let mut cost: Vec<f64> = Vec::with_capacity(order.len());
                let mut level: Vec<usize> = Vec::with_capacity(order.len());
                let mut best = (0.0f64, usize::MAX);
                for (i, &(e, parent)) in order.iter().enumerate() {
                    let (c, l) = if parent == usize::MAX {
                        (charge(e), 1)
                    } else {
                        (charge(e) + cost[parent], level[parent] + 1)
                    };
                    cost.push(c);
                    level.push(l);
                    depth = depth.max(l);
                    if best.1 == usize::MAX || c > best.0 {
                        best = (c, i);
                    }
                }
                let m = self.lag_allow();
                if m > 0 {
                    best = self.straggle_costliest(&order, &cost, m, &held_any);
                }
                let mut i = best.1;
                while i != usize::MAX {
                    costliest.push(order[i].0);
                    i = order[i].1;
                }
                best.0
            } else {
                answer.edges.iter().map(|&e| charge(e)).sum()
            };
            if price >= self.p.theta_add * v {
                // The oracle minimises the sum over the tree's edges, so under path admission a
                // tree it ranks lower can still be admissible. What the sum misses is depth:
                // charge the failed path below its first hop (which every path under it
                // shares), or the first hop of a one-edge path, and try again, a bounded
                // number of times. `costliest` runs from the receiver up to the source.
                if path_admission && rejections < PATH_RETRIES {
                    rejections += 1;
                    let deep = costliest.len().saturating_sub(1).max(1);
                    for &e in &costliest[..deep] {
                        local[e] += v * pf;
                    }
                    continue;
                }
                break;
            }
            let present = self
                .trees
                .iter()
                .any(|t| t.active && t.edges == answer.edges);
            if present {
                for &e in &answer.edges {
                    local[e] += v * pf;
                }
            } else if self.active_count() >= self.p.n_max
                && !(self.p.replace_at_cap && self.replace_idle_tree(now, out))
            {
                self.counters.cap_refusals += 1;
                for &e in &answer.edges {
                    local[e] += v * pf;
                }
            } else if self.install_tree(answer.edges.clone(), now, out) {
                // The path price sees a path, not an edge: spread the pending charge over the
                // new tree's depth, so a candidate sharing a whole path of it pays pf V once
                // however deep the trees are.
                let scale = if path_admission && self.p.pend_per_path {
                    1.0 / depth as f64
                } else {
                    1.0
                };
                for &e in &answer.edges {
                    pend[e] += v * pf * scale;
                }
                self.pend.push_back((now, answer.edges, scale));
            } else {
                self.counters.slot_refusals += 1;
                for &e in &answer.edges {
                    local[e] += v * pf;
                }
            }
        }
        Ok(())
    }

    /// Retires every active tree that has had W < 1 and F-hat = 0 for T_idle.
    fn generation_idle(&mut self, now: Nanos, out: &mut Vec<Action>) {
        let idle = ticks(self.p.idle_s);
        for k in 0..self.trees.len() {
            if !self.trees[k].active {
                continue;
            }
            // every receiver, not only the one the window follows: a slot with symbols in
            // flight to a straggler cannot be reused
            let eligible = self.trees[k].w < 1.0 && self.fhat_min(k) == 0;
            let t = &mut self.trees[k];
            if !eligible {
                t.idle_since = None;
            } else if t.idle_since.is_none() {
                t.idle_since = Some(now);
            } else if now.saturating_sub(t.idle_since.unwrap()) >= idle {
                self.retire(k, now, false, out);
            }
        }
    }

    fn retire(&mut self, k: usize, now: Nanos, replaced: bool, out: &mut Vec<Action>) {
        let t = &mut self.trees[k];
        t.active = false;
        t.last_retired = Some(now);
        t.idle_since = None;
        t.w = 0.0;
        t.limited = false;
        self.share_valid = false;
        self.counters.retirements += 1;
        if self.p.price_delay {
            // the delay scale sums the rates of active trees
            self.pc_valid = false;
            self.delay_valid = false;
        }
        out.push(Action::Retired {
            tree: k as u32,
            replaced,
        });
    }

    /// Replacement: retire the retirable tree (W < 1, F-hat = 0) idle
    /// longest; one whose idle time is not recorded yet counts as idle since now;
    /// ties go to the lower id.
    fn replace_idle_tree(&mut self, now: Nanos, out: &mut Vec<Action>) -> bool {
        let victim = (0..self.trees.len())
            .filter(|&k| self.trees[k].active && self.trees[k].w < 1.0 && self.fhat_min(k) == 0)
            .min_by_key(|&k| (self.trees[k].idle_since.unwrap_or(now), k));
        let Some(k) = victim else {
            return false;
        };
        self.retire(k, now, true, out);
        self.counters.replacements += 1;
        true
    }

    // ----- logging -----

    /// Per-tree state and totals for a periodic log snapshot.
    pub fn snapshot(&self) -> Snapshot {
        let trees = (0..self.trees.len())
            .filter(|&k| self.trees[k].active || self.fhat_min(k) > 0)
            .map(|k| {
                let t = &self.trees[k];
                TreeSnapshot {
                    tree: k,
                    generation: t.generation,
                    active: t.active,
                    s: t.sent.count,
                    dhat: self.known_d[k],
                    fhat: self.fhat_min(k),
                    w: t.w,
                    price: self.price(k),
                    rtt_s: t.rtt,
                }
            })
            .collect();
        Snapshot {
            v_eff: self.v_eff(),
            source_assigned: self.next_source,
            extras: self.extra,
            active_trees: self.active_count(),
            trees_known: self.trees.len(),
            in_flight: (0..self.trees.len()).map(|k| self.fhat_min(k)).sum(),
            trees,
            edge_q: (0..self.edge_q.len()).map(|e| self.edge_queue(e)).collect(),
            edge_in_q: self.edge_in_q.clone(),
            counters: self.counters.clone(),
        }
    }

    /// End-of-run state.
    pub fn summary(&self) -> Summary {
        let trees = self
            .trees
            .iter()
            .enumerate()
            .map(|(k, t)| TreeSummary {
                tree: k,
                generation: t.generation,
                edges: t.edges.clone(),
                active: t.active,
                s: t.sent.count,
                extras: t.extras,
                dhat: self.known_d[k],
                w: t.w,
                rtt_s: t.rtt,
                activations: t.activations,
                first_added_s: secs(t.first_added),
                last_retired_s: t.last_retired.map(secs),
            })
            .collect();
        Summary {
            source_assigned: self.next_source,
            source_total: self.total_source,
            extras: self.extra,
            extra_limit: self.extra_limit,
            sweep_s: self.sweep.map(secs),
            sweep_in_flight: self.sweep_fhat,
            taper_began_s: self.taper_began.map(secs),
            v_eff_at_sweep: self.v_eff_at_sweep,
            session_complete_s: self.session_complete.map(secs),
            all_delivered: self.all_delivered(),
            counters: self.counters.clone(),
            trees,
        }
    }
}

/// Each family tree's share of the symbols under a static dispatch: equal, or in
/// proportion to `weights` (slot order; every tree needs an entry and the total must be
/// positive).
fn static_shares(dispatch: TbpDispatch, weights: &[f64], trees: usize) -> Result<Vec<f64>, String> {
    let raw: Vec<f64> = match dispatch {
        TbpDispatch::Price => return Ok(vec![]),
        TbpDispatch::StaticEqual => vec![1.0; trees],
        TbpDispatch::StaticWeighted => {
            if weights.len() != trees {
                return Err(format!(
                    "static-weighted dispatch needs one weight per family tree ({trees}), got {}",
                    weights.len()
                ));
            }
            weights.to_vec()
        }
    };
    let total: f64 = raw.iter().sum();
    if !(total.is_finite() && total > 0.0) {
        return Err("static weights must have a positive total".into());
    }
    Ok(raw.iter().map(|w| w / total).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Nanos = 1_000_000;
    const SYMBOL_BYTES: u32 = 8192;

    /// The default parameters with the reference transport's default FIFO cap.
    fn params() -> Params {
        Params {
            fifo_cap_symbols: 1_000_000,
            ..Params::default()
        }
    }

    fn params_inbound() -> Params {
        Params {
            inbound_backlog: true,
            ..params()
        }
    }

    /// E3(a): s = 0, r1 = 1, r2 = 2; edges s->r1, s->r2, r1->r2, r2->r1; trees
    /// A = {s->r1, s->r2}, B = {s->r1, r1->r2}, C = {s->r2, r2->r1}.
    fn e3() -> TbpTopology {
        TbpTopology {
            nodes: 3,
            source: 0,
            receivers: vec![1, 2],
            edges: vec![(0, 1), (0, 2), (1, 2), (2, 1)],
            trees: vec![vec![0, 1], vec![0, 2], vec![1, 3]],
        }
    }

    /// E3 plus a relay 3 with edges s->x (4), x->r1 (5), x->r2 (6).
    fn e3_relay() -> TbpTopology {
        let mut t = e3();
        t.nodes = 4;
        t.edges.extend([(0, 3), (3, 1), (3, 2)]);
        t
    }

    fn ctl(topo: &TbpTopology, p: Params, set: TreeSet, work: Workload) -> TbpController {
        TbpController::new(topo, p, set, work, 16, SYMBOL_BYTES).unwrap()
    }

    fn report(
        node: usize,
        seq: u64,
        at: Nanos,
        edges: &[(usize, u32)],
        trees: &[(usize, u64)],
    ) -> TbpReportIn {
        TbpReportIn {
            node,
            seq,
            node_mono_ns: at,
            receiver: true,
            complete: false,
            edges: edges.to_vec(),
            trees: trees.to_vec(),
            in_edges: vec![],
        }
    }

    fn assigns(actions: &[Action]) -> Vec<(u32, u64)> {
        actions
            .iter()
            .filter_map(|a| match a {
                Action::Assign { tree, seq, .. } => Some((*tree, *seq)),
                _ => None,
            })
            .collect()
    }

    /// Reports from both receivers of e3 that every symbol assigned so far has
    /// arrived, with the given queue on every non-source edge.
    fn ack_all(c: &mut TbpController, now: Nanos, seq: u64, q: u32) {
        let trees: Vec<(usize, u64)> = (0..c.tree_count()).map(|k| (k, c.assigned(k))).collect();
        // e3: node 1 owns edge 2 (r1->r2), node 2 owns edge 3 (r2->r1).
        assert!(c.on_report(now, &report(1, seq, now, &[(2, q)], &trees)));
        assert!(c.on_report(now, &report(2, seq, now, &[(3, q)], &trees)));
    }

    // ----- control-law tests ported from the reference controller -----

    #[test]
    fn family_trees_get_w_init_symbols_each_and_descriptors_first() {
        let mut c = ctl(&e3(), params(), TreeSet::Family, Workload::Saturated);
        let a = c.tick(0).unwrap();
        // Each tree is announced before its first symbol.
        let mut announced = [false; 3];
        for x in &a {
            match x {
                Action::Descriptor {
                    tree,
                    generation,
                    edges,
                } => {
                    assert_eq!(*generation, 0);
                    announced[*tree as usize] = true;
                    let mut want: Vec<u32> = e3().trees[*tree as usize]
                        .iter()
                        .map(|&e| e as u32)
                        .collect();
                    want.sort();
                    assert_eq!(edges, &want);
                }
                Action::Assign {
                    tree, generation, ..
                } => {
                    assert!(announced[*tree as usize]);
                    assert_eq!(*generation, 0);
                }
                _ => {}
            }
        }
        assert_eq!(c.counters.descriptors, 3);
        // W_init = 4: four symbols per tree, then nothing is writable.
        for k in 0..3 {
            assert_eq!(c.assigned(k), 4);
            assert_eq!(c.fhat(k), 4);
        }
        assert!(assigns(&c.tick(MS).unwrap()).is_empty());
        // Block and index follow the source symbol number in saturated mode.
        let blocks: Vec<(u32, u32)> = a
            .iter()
            .filter_map(|x| match x {
                Action::Assign { block, index, .. } => Some((*block, *index)),
                _ => None,
            })
            .collect();
        assert_eq!(blocks.len(), 12);
        for (n, (b, i)) in blocks.iter().enumerate() {
            assert_eq!((*b, *i), ((n / 16) as u32, (n % 16) as u32));
        }
    }

    #[test]
    fn lowest_price_writable_tree_gets_the_symbol() {
        let mut c = ctl(&e3(), params(), TreeSet::Family, Workload::Saturated);
        // Queue 100 on r1->r2 (tree 1 = B) and on r2->r1 (tree 2 = C): tree A is cheapest.
        assert!(c.on_report(0, &report(1, 1, 0, &[(2, 100)], &[])));
        assert!(c.on_report(0, &report(2, 1, 0, &[(3, 100)], &[])));
        let first = assigns(&c.tick(MS).unwrap());
        assert_eq!(first[0].0, 0);
        assert_eq!(c.price(1), c.edge_queue(0) + 100);
        // Local queues count: after tree A's four symbols, s->r1 and s->r2 hold 4 each.
        assert_eq!(c.edge_queue(0), 4 + 4);
    }

    #[test]
    fn windows_move_toward_the_target() {
        let p = Params {
            v: 64.0,
            ..params()
        };
        let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
        let mut now = 0;
        c.tick(now).unwrap();
        let w0: Vec<f64> = (0..3).map(|k| c.window(k)).collect();
        // Everything delivered, no queue: prices 0 << V, all trees limited -> windows grow.
        for i in 1..=20u64 {
            now = i * 5 * MS;
            for k in 0..3 {
                c.set_local_queue(c.first_hop(k)[0], 0);
            }
            ack_all(&mut c, now, i, 0);
            c.tick(now).unwrap();
        }
        for (k, &w) in w0.iter().enumerate() {
            assert!(c.window(k) > w * 4.0, "tree {k}: {} vs {w}", c.window(k));
        }
        // Now every non-source edge reports a queue of 200 > V on trees B and C, and the
        // source's edges hold 100 each: every price exceeds V, so every window shrinks
        // (the step is negative whether limited or not).
        let before: Vec<f64> = (0..3).map(|k| c.window(k)).collect();
        for i in 21..=40u64 {
            now = i * 5 * MS;
            c.set_local_queue(0, 100);
            c.set_local_queue(1, 100);
            ack_all(&mut c, now, i, 200);
            c.tick(now).unwrap();
            c.set_local_queue(0, 100);
            c.set_local_queue(1, 100);
        }
        for (k, &w) in before.iter().enumerate() {
            assert!(c.price(k) as f64 > 64.0);
            assert!(c.window(k) < w, "tree {k}: {} !< {w}", c.window(k));
        }
    }

    #[test]
    fn gamma_up_scales_window_increases_only() {
        // One window update of tree 0 with its first-hop queue at `q` (its price): below V
        // the step is gamma_up (V - P) dt / rtt, above V it is gamma (V - P) dt / rtt.
        let step = |gamma_up: f64, q: u64| {
            let p = Params {
                v: 64.0,
                gamma_up,
                ..params()
            };
            let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
            c.set_local_queue(c.first_hop(0)[0], q);
            let price = c.price(0) as f64;
            assert!(q == 0 || price > 64.0);
            c.trees[0].w = 100.0;
            c.trees[0].limited = true;
            c.trees[0].rtt = 0.1;
            c.update_windows(10 * MS);
            (c.window(0) - 100.0, price)
        };
        let expect = |g: f64, price: f64| g * (64.0 - price) * 0.01 / 0.1;
        for gamma_up in [0.0, 0.1] {
            let (d, price) = step(gamma_up, 0);
            let g = if gamma_up > 0.0 { gamma_up } else { 0.5 };
            assert!((d - expect(g, price)).abs() < 1e-9, "{d} at {price}");
            let (d, price) = step(gamma_up, 200);
            assert!((d - expect(0.5, price)).abs() < 1e-9, "{d} at {price}");
        }
    }

    #[test]
    fn with_beta_once_a_ramped_tree_grows_by_steering_alone() {
        // Everything delivered and no queue, as in windows_move_toward_the_target, from
        // trees marked as having reached theta_lo x V: with beta_once they grow only by the
        // steering term, so more slowly than with the fast start; a tree not yet ramped
        // still starts fast.
        let grow = |beta_once: bool, ramped: bool| {
            let p = Params {
                v: 64.0,
                beta_once,
                ..params()
            };
            let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
            c.tick(0).unwrap();
            for tree in &mut c.trees[..3] {
                tree.ramped = ramped;
            }
            for i in 1..=20u64 {
                let now = i * 5 * MS;
                for k in 0..3 {
                    c.set_local_queue(c.first_hop(k)[0], 0);
                }
                ack_all(&mut c, now, i, 0);
                c.tick(now).unwrap();
            }
            assert!(
                (0..3).all(|k| c.trees[k].ramped == ramped),
                "prices stayed low"
            );
            (0..3).map(|k| c.window(k)).sum::<f64>()
        };
        let fast = grow(false, true);
        assert!(grow(true, true) < fast);
        assert_eq!(grow(true, false), grow(false, false));
        assert_eq!(grow(false, false), fast);
    }

    #[test]
    fn a_window_that_is_not_binding_is_never_raised() {
        let p = Params {
            v: 64.0,
            ..params()
        };
        let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
        // Close trees B and C with a large price so that only A is used.
        c.on_report(0, &report(1, 1, 0, &[(2, 10_000)], &[]));
        c.on_report(0, &report(2, 1, 0, &[(3, 10_000)], &[]));
        c.tick(0).unwrap();
        // A tree whose F-hat stays below W - 1 is not limited: its window must not grow
        // even though its price is below V. Make tree A's window large first.
        c.trees[0].w = 1000.0;
        c.trees[0].limited = false;
        c.edge_q[0] = 0;
        c.edge_q[1] = 0;
        c.cursor = 0;
        // Halt assignment so F-hat stays small, then update.
        c.halt();
        let trees: Vec<(usize, u64)> = (0..3).map(|k| (k, c.assigned(k))).collect();
        c.on_report(10 * MS, &report(1, 2, 10 * MS, &[(2, 10_000)], &trees));
        c.on_report(10 * MS, &report(2, 2, 10 * MS, &[(3, 10_000)], &trees));
        c.update_windows(10 * MS);
        assert_eq!(c.window(0), 1000.0);
    }

    #[test]
    fn a_closed_tree_reopens_from_reports_alone() {
        let p = Params {
            v: 64.0,
            ..params()
        };
        let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
        c.tick(0).unwrap();
        let mut now = 5 * MS;
        ack_all(&mut c, now, 1, 0);
        c.tick(now).unwrap();
        // Close tree B (index 1) as an update would leave it: W = 0, not limited,
        // everything of it delivered at the next report.
        c.trees[1].w = 0.0;
        c.trees[1].limited = false;
        let s_before = c.assigned(1);
        // Reports keep arriving with an empty network. Nothing is sent on tree B while
        // W = 0 (F-hat = 0 is not below W) and no probe is sent, yet at every
        // assignment pass F-hat >= W - 1 marks it limited, so the next update opens it.
        let mut reopened_at = None;
        for i in 2..=40u64 {
            now = i * 5 * MS;
            for e in 0..2 {
                c.set_local_queue(e, 0);
            }
            ack_all(&mut c, now, i, 0);
            c.tick(now).unwrap();
            if c.assigned(1) > s_before {
                reopened_at = Some(i);
                break;
            }
            assert_eq!(c.assigned(1), s_before);
        }
        // The first update after closing cannot open it (not limited yet); the second can.
        assert_eq!(reopened_at, Some(3), "window stayed at {}", c.window(1));
        assert!(c.window(1) > 0.0);
    }

    #[test]
    fn taper_follows_the_equation() {
        let p = params();
        let total = 32 * 1024;
        let mut c = ctl(
            &e3(),
            p.clone(),
            TreeSet::Family,
            Workload::Object {
                source_symbols: total,
            },
        );
        // R_rem = 32768: R_rem/16 = 2048 > V.
        assert_eq!(c.v_eff(), 1024.0);
        for (assigned, want) in [
            (16 * 1024, 1024.0),
            (24 * 1024, 512.0),
            (31 * 1024, 64.0),
            (total, 64.0),
        ] {
            c.next_source = assigned;
            let r_rem = (total - assigned) as f64;
            assert_eq!(c.v_eff(), p.v.min(p.v_min.max(r_rem / 16.0)));
            assert_eq!(c.v_eff(), want);
        }
        // No taper for a stream, or with the taper off.
        let one = Params {
            fifo_cap_symbols: 1,
            ..p.clone()
        };
        let s = ctl(&e3(), one.clone(), TreeSet::Family, Workload::Saturated);
        assert_eq!(s.v_eff(), 1024.0);
        let mut off = ctl(
            &e3(),
            Params {
                taper: false,
                ..one
            },
            TreeSet::Family,
            Workload::Object {
                source_symbols: total,
            },
        );
        off.next_source = total;
        assert_eq!(off.v_eff(), 1024.0);
    }

    #[test]
    fn generation_starts_from_nothing_and_adds_the_least_price_tree_first() {
        let mut c = ctl(&e3(), params(), TreeSet::Generated, Workload::Saturated);
        assert_eq!(c.tree_count(), 0);
        let a = c.tick(0).unwrap();
        // All costs equal: the shallowest tree {s->r1, s->r2} comes first, then the two
        // relayed trees under the pending charge on the source edges.
        let added: Vec<u32> = a
            .iter()
            .filter_map(|x| match x {
                Action::Added {
                    tree,
                    reactivated: false,
                } => Some(*tree),
                _ => None,
            })
            .collect();
        assert_eq!(added, vec![0, 1, 2]);
        assert_eq!(c.tree_edges(0), &[0, 1]);
        let mut rest: Vec<Vec<usize>> = vec![c.tree_edges(1).to_vec(), c.tree_edges(2).to_vec()];
        rest.sort();
        assert_eq!(rest, vec![vec![0, 2], vec![1, 3]]);
        // The new trees are used in the same tick, each announced first.
        assert!(matches!(
            a.iter()
                .find(|x| matches!(x, Action::Descriptor { .. } | Action::Assign { .. })),
            Some(Action::Descriptor { .. })
        ));
        assert_eq!((0..3).map(|k| c.assigned(k)).sum::<u64>(), 12);
        // Generated slots start at generation 1.
        assert!((0..3).all(|k| c.generation(k) == 1));
    }

    #[test]
    fn generation_picks_the_least_price_tree_under_reported_queues() {
        let mut c = ctl(&e3(), params(), TreeSet::Generated, Workload::Saturated);
        // Before the first call, r1->r2 is loaded and s->r1 is loaded: the cheapest tree
        // is {s->r2, r2->r1}.
        c.on_report(0, &report(1, 1, 0, &[(2, 500)], &[]));
        c.edge_q[0] = 500;
        let a = c.tick(0).unwrap();
        let first = a.iter().find_map(|x| match x {
            Action::Added { tree, .. } => Some(*tree as usize),
            _ => None,
        });
        assert_eq!(c.tree_edges(first.unwrap()), &[1, 3]);
    }

    #[test]
    fn generation_replaces_the_idle_tree_at_the_cap_and_refuses_without_replacement() {
        for replace in [true, false] {
            let p = Params {
                n_max: 2,
                replace_at_cap: replace,
                ..params()
            };
            let mut c = ctl(&e3(), p, TreeSet::Seeded, Workload::Saturated);
            // Seeded with all three e3 trees; retire tree 2 by hand so that two remain
            // active (the cap), then close tree 0 and leave it idle and empty.
            let mut out = vec![];
            c.retire(2, 0, false, &mut out);
            c.trees[0].w = 0.0;
            c.trees[1].w = 4.0;
            // Queues make tree 2 = {s->r2, r2->r1} the only one priced below V.
            c.edge_q = vec![2000, 0, 2000, 0];
            c.pc_valid = false; // a direct write, as a report would
            c.next_gen = 50 * MS;
            c.tick(10 * MS).unwrap(); // records idle_since of tree 0
            assert!(c.trees[0].idle_since.is_some());
            let a = c.tick(50 * MS).unwrap();
            if replace {
                assert_eq!(c.counters.replacements, 1);
                assert!(!c.is_active(0), "the idle tree was not replaced");
                assert!(c.is_active(2), "the least-price tree was not re-activated");
                assert!(a.contains(&Action::Retired {
                    tree: 0,
                    replaced: true
                }));
                assert!(a.contains(&Action::Added {
                    tree: 2,
                    reactivated: true
                }));
                assert_eq!(c.trees[2].activations, 2);
                assert_eq!(c.active_count(), 2);
                // Re-activation keeps the slot's epoch.
                assert_eq!(c.generation(2), 0);
                assert_eq!(c.counters.recycles, 0);
            } else {
                assert_eq!(c.counters.replacements, 0);
                assert!(c.counters.cap_refusals > 0);
                assert!(c.is_active(0) && !c.is_active(2));
            }
        }
    }

    #[test]
    fn idle_trees_retire_after_t_idle_and_come_back_under_their_old_id() {
        let mut c = ctl(&e3(), params(), TreeSet::Seeded, Workload::Saturated);
        c.next_gen = u64::MAX; // no generation in this test
        c.trees[1].w = 0.0;
        c.tick(0).unwrap();
        assert_eq!(c.assigned(1), 0);
        c.tick(MS).unwrap();
        assert!(c.is_active(1));
        // Idle (W < 1, F-hat = 0) since the tick at 0: retired at T_idle = 2 s.
        c.tick(1_999 * MS).unwrap();
        assert!(c.is_active(1));
        let a = c.tick(2_000 * MS).unwrap();
        assert!(!c.is_active(1));
        assert!(a.contains(&Action::Retired {
            tree: 1,
            replaced: false
        }));
        let mut out = vec![];
        assert!(c.install_tree(vec![0, 2], 3_000 * MS, &mut out));
        assert_eq!(
            out,
            vec![Action::Added {
                tree: 1,
                reactivated: true
            }]
        );
        assert!(c.is_active(1));
        assert_eq!(c.window(1), 4.0);
        // Re-announced before its next symbol.
        let a = c.tick(3_001 * MS).unwrap();
        let pos_d = a
            .iter()
            .position(|x| matches!(x, Action::Descriptor { tree: 1, .. }));
        let pos_s = a
            .iter()
            .position(|x| matches!(x, Action::Assign { tree: 1, .. }));
        assert!(pos_d.is_some() && pos_d < pos_s);
    }

    #[test]
    fn end_game_estimate_and_extras() {
        // Trees A = {s->r1, s->r2} (id 0) and C = {s->r2, r2->r1} (id 1).
        let mut s = e3();
        s.trees.remove(1);
        let p = Params {
            v: 64.0,
            ..params()
        };
        let mut c = ctl(
            &s,
            p,
            TreeSet::Family,
            Workload::Object { source_symbols: 32 },
        );
        // All 32 originals go to tree 0 (tree 1 is closed).
        c.trees[0].w = 100.0;
        c.trees[1].w = 0.0;
        let a = c.tick(0).unwrap();
        assert_eq!(assigns(&a).len(), 32);
        assert!(assigns(&a).iter().all(|&(k, _)| k == 0));
        assert_eq!(c.sweep(), Some(0));
        assert_eq!(c.extra_limit, 32);
        // eta: nothing reported yet, so the rate floor 1e-6 applies.
        assert_eq!(c.eta(0, 0, 1, 1, false), 1.0 / 1e-6);
        // Receiver 1 has everything, receiver 2 the first 20 symbols of tree 0.
        c.on_report(100 * MS, &report(1, 1, 100 * MS, &[], &[(0, 32), (1, 0)]));
        c.on_report(100 * MS, &report(2, 1, 100 * MS, &[], &[(0, 20), (1, 0)]));
        c.rate[2][0] = 100.0;
        assert_eq!(c.eta(100 * MS, 0, 20, 2, false), 0.0);
        let e = c.eta(150 * MS, 0, 30, 2, false);
        assert!((e - (10.0 / 100.0 - 0.05)).abs() < 1e-9, "{e}");
        // A fresh symbol is not expected before the base delay.
        c.base_delay[2][0] = 0.2;
        assert!(
            (c.eta(150 * MS, 0, 33, 2, true) - (13.0_f64 / 100.0 - 0.05).max(0.2)).abs() < 1e-9
        );
        // Block 0 is complete at both; block 1 waits for 12 symbols at receiver 2,
        // expected within 0.12 s. Tree 1 stays closed and a fresh symbol on tree 0 is
        // queued behind those 12, so no extra is sent.
        c.trees[1].limited = false;
        let a = c.tick(100 * MS).unwrap();
        assert!(assigns(&a).is_empty());
        assert_eq!(c.window(1), 0.0);
        // Now receiver 2's rate on tree 0 collapses (the late symbols are expected after
        // 2 s each, the last after 24 s), and tree 1 opens with a fast path to both:
        // fresh symbols there arrive after 0.05 s. Each extra advances block 1 by 2 s,
        // more than RTT_1, until receiver 2 holds 16: 4 delivered + 12 extras.
        c.rate[2][0] = 0.5;
        c.trees[1].w = 1000.0;
        for d in [1, 2] {
            c.rate[d][1] = 1000.0;
            c.base_delay[d][1] = 0.05;
        }
        let a = c.tick(101 * MS).unwrap();
        let extras: Vec<_> = a
            .iter()
            .filter_map(|x| match x {
                Action::Assign {
                    tree,
                    block,
                    index,
                    extra: true,
                    ..
                } => Some((*tree, *block, *index)),
                _ => None,
            })
            .collect();
        assert_eq!(extras.len(), 12, "{extras:?}");
        assert!(
            extras.iter().all(|&(k, b, i)| k == 1 && b == 1 && i >= 16),
            "{extras:?}"
        );
        assert!(c.extras() <= c.extra_limit);
        // Each extra covers a distinct late original of block 1, latest first.
        let covered: Vec<u64> = c.syms.iter().filter(|x| x.covered).map(|x| x.seq).collect();
        assert_eq!(covered.len() as u64, c.extras());
        assert_eq!(covered, (21..=32).collect::<Vec<u64>>());
        // The descriptor of tree 1 went out before its first symbol.
        assert!(matches!(a[0], Action::Descriptor { tree: 1, .. }));
    }

    /// e3 with trees A = {s->r1, s->r2} (0), B = {s->r1, r1->r2} (1) and
    /// C = {s->r2, r2->r1} (2); all 32 originals on A. Receiver 1 then holds everything,
    /// receiver 2 the first 20 of A, and A's rate to receiver 2 has collapsed: block 1
    /// waits there for 12 originals expected 2 s apart.
    fn late_block_on_a(p: Params, keep_b: bool) -> TbpController {
        let mut s = e3();
        if !keep_b {
            s.trees.remove(1);
        }
        let mut c = ctl(
            &s,
            Params { v: 64.0, ..p },
            TreeSet::Family,
            Workload::Object { source_symbols: 32 },
        );
        c.trees[0].w = 100.0;
        for k in 1..c.tree_count() {
            c.trees[k].w = 0.0;
        }
        let a = c.tick(0).unwrap();
        assert_eq!(assigns(&a).len(), 32);
        assert_eq!(c.extra_limit, 32);
        let none: Vec<(usize, u64)> = (1..c.tree_count()).map(|k| (k, 0)).collect();
        let at = |n: u64| [vec![(0, n)], none.clone()].concat();
        c.on_report(100 * MS, &report(1, 1, 100 * MS, &[], &at(32)));
        c.on_report(100 * MS, &report(2, 1, 100 * MS, &[], &at(20)));
        c.rate[2][0] = 0.5;
        c.rate_eg[2][0] = 0.5;
        c
    }

    fn extras_of(a: &[Action]) -> Vec<(u32, u32)> {
        a.iter()
            .filter_map(|x| match x {
                Action::Assign {
                    tree,
                    block,
                    extra: true,
                    ..
                } => Some((*tree, *block)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn extras_can_go_on_the_tree_fastest_to_the_late_receiver() {
        // Trees A (0) and C (1). C is fast to both receivers but pricier than A (a queue
        // of 100 on r2->r1, which only C uses), so A would get the next symbol, and a
        // fresh symbol on A waits behind A's 12 late originals at receiver 2.
        for eg_trees in [0, 1] {
            let mut c = late_block_on_a(
                Params {
                    eg_trees,
                    ..params()
                },
                false,
            );
            c.trees[1].w = 1000.0;
            for d in [1, 2] {
                c.rate[d][1] = 1000.0;
                c.base_delay[d][1] = 0.05;
            }
            assert!(c.on_report(
                101 * MS,
                &report(2, 2, 101 * MS, &[(3, 100)], &[(0, 20), (1, 0)])
            ));
            c.rate[2][0] = 0.5;
            c.rate[2][1] = 1000.0;
            let gain_stops = c.counters.eg_stop_gain;
            let a = c.tick(101 * MS).unwrap();
            assert!(c.price(1) > c.price(0), "{} {}", c.price(1), c.price(0));
            let extras = extras_of(&a);
            if eg_trees == 0 {
                // Only A is examined: no fresh symbol on it advances block 1.
                assert!(extras.is_empty(), "{extras:?}");
                assert_eq!(c.counters.eg_stop_gain, gain_stops + 1);
                assert_eq!(c.counters.eg_other_tree, 0);
            } else {
                // Receiver 2 holds block 1 back and C reaches it first: 12 extras on C.
                assert_eq!(extras.len(), 12, "{extras:?}");
                assert!(extras.iter().all(|&(k, b)| k == 1 && b == 1), "{extras:?}");
                assert_eq!(c.counters.eg_other_tree, 12);
                assert!(c.extras() <= c.extra_limit);
            }
        }
    }

    #[test]
    fn a_batch_of_extras_counts_where_one_would_not() {
        // As above, but A delivers to receiver 2 at 50 symbols/s: its 12 missing symbols of
        // block 1 arrive 20 ms apart, the last in 240 ms. One extra on C (50 ms) only moves
        // the block's completion to the second-to-last symbol, 20 ms earlier: less than
        // C's RTT of 100 ms. Ten extras on C (a base delay away, then 1 ms apart at 1000
        // symbols/s) complete it by 59 ms. With eg_batch they are sent, each covering a
        // late original: the ten expected after 59 ms.
        for eg_batch in [false, true] {
            let mut c = late_block_on_a(
                Params {
                    eg_trees: 1,
                    eg_batch,
                    ..params()
                },
                false,
            );
            c.trees[1].w = 1000.0;
            for d in [1, 2] {
                c.rate[d][1] = 1000.0;
                c.base_delay[d][1] = 0.05;
            }
            assert!(c.on_report(
                101 * MS,
                &report(2, 2, 101 * MS, &[(3, 100)], &[(0, 20), (1, 0)])
            ));
            c.rate[2][0] = 50.0;
            c.rate[2][1] = 1000.0;
            c.trees[0].rtt = 0.1;
            c.trees[1].rtt = 0.1;
            let e = c.eta(101 * MS, 0, 32, 2, false);
            assert!((e - 0.24).abs() < 1e-9, "{e}");
            let gain_stops = c.counters.eg_stop_gain;
            let extras = extras_of(&c.tick(101 * MS).unwrap());
            if !eg_batch {
                assert!(extras.is_empty(), "{extras:?}");
                assert_eq!(c.counters.eg_stop_gain, gain_stops + 1);
                continue;
            }
            assert_eq!(extras.len(), 10, "{extras:?}");
            assert!(extras.iter().all(|&(k, b)| k == 1 && b == 1), "{extras:?}");
            // the originals expected within 50 ms (seq 21 and 22) are not covered
            let covered: Vec<u64> = c
                .syms
                .iter()
                .filter(|x| !x.extra && x.covered && x.tree == 0)
                .map(|x| x.seq)
                .collect();
            assert_eq!(covered, (23..=32).collect::<Vec<u64>>());
        }
    }

    #[test]
    fn a_batch_is_spaced_and_capped_by_budget_and_window() {
        // A block needing 5 (as a short last block would), receiver 2's arrivals at 0, 0.1,
        // 0.2, 0.3, 0.4 and 0.5 s. Tree C reaches it in 50 ms at 100 symbols/s: fresh
        // symbols at 50, 60, 70, ... ms, so the 5th earliest is 80 ms (a batch at the base
        // delay alone would claim 50 ms).
        let mut c = late_block_on_a(
            Params {
                eg_batch: true,
                ..params()
            },
            false,
        );
        c.block_k[1] = 5;
        c.trees[1].w = 1000.0;
        c.rate[2][1] = 100.0;
        c.base_delay[2][1] = 0.05;
        let now = c.report_rx_local[2];
        let entry = EgEntry {
            b: 1,
            rx: vec![(2, vec![0.0, 0.1, 0.2, 0.3, 0.4, 0.5], 5)],
            late: 0,
            completion: 0.4,
            orig: 0.5,
            at: None,
        };
        assert!((c.eta(now, 1, c.trees[1].sent.count + 1, 2, true) - 0.05).abs() < 1e-12);
        let gain = |c: &TbpController| {
            let mut fresh = vec![f64::NAN; c.nodes];
            c.eg_gain(now, &entry, 1, &mut fresh, usize::MAX)
        };
        let (g, done) = gain(&c);
        assert!((done - 0.08).abs() < 1e-9, "{done}");
        assert!((g - 0.32).abs() < 1e-9, "{g}");
        // room for two in C's window: 0, 50, 60 ms, then 0.1 and 0.2 s
        c.trees[1].w = c.fhat(1) as f64 + 2.0;
        assert!((gain(&c).1 - 0.2).abs() < 1e-9);
        // one extra left in the budget: 0, 50 ms, then 0.1, 0.2 and 0.3 s
        c.trees[1].w = 1000.0;
        c.extra = c.extra_limit - 1;
        assert!((gain(&c).1 - 0.3).abs() < 1e-9);
    }

    #[test]
    fn a_batch_pays_for_no_marginal_replacement() {
        // The batch of the test above: ten extras on C cover the ten late originals and are
        // expected 50 to 59 ms out. Then B opens, reaching receiver 2 in 29 ms: eleven fresh
        // symbols on B would complete the block at 39 ms, 20 ms sooner, but all but one
        // would have to cover C's extras, which takes a gain over the RTT. The one symbol B
        // may cover (original 22, at 40 ms) saves 1 ms, after which it is not late: nothing
        // is sent. eg_recover is on: C's extras could be covered, but only late by more than
        // the RTT (50 to 59 ms out against a 39 ms batch and 100 ms). Covering any late
        // extra, as eg_recover does without eg_batch, or with no margin, eleven would be.
        let mut c = late_block_on_a(
            Params {
                eg_trees: 1,
                eg_batch: true,
                eg_recover: true,
                eg_rate_hold: true,
                ..params()
            },
            true,
        );
        // trees A (0), B (1, closed: its window does not grow), C (2)
        c.trees[1].limited = false;
        c.trees[2].w = 1000.0;
        for d in [1, 2] {
            for k in [1, 2] {
                c.rate[d][k] = 1000.0;
                c.rate_eg[d][k] = 1000.0;
                c.base_delay[d][k] = 0.05;
            }
        }
        assert!(c.on_report(
            101 * MS,
            &report(2, 2, 101 * MS, &[(3, 100)], &[(0, 20), (1, 0), (2, 0)])
        ));
        c.rate_eg[2][0] = 50.0;
        c.rate_eg[2][2] = 1000.0;
        for t in &mut c.trees {
            t.rtt = 0.1;
        }
        let extras = extras_of(&c.tick(101 * MS).unwrap());
        assert_eq!(extras.len(), 10, "{extras:?}");
        assert!(extras.iter().all(|&(k, b)| k == 2 && b == 1), "{extras:?}");
        c.trees[1].w = 1000.0;
        c.base_delay[2][1] = 0.029;
        c.trees[2].limited = false;
        assert!((c.eta(101 * MS, 1, 1, 2, true) - 0.029).abs() < 1e-12);
        let e = c.eta(101 * MS, 2, 10, 2, false);
        assert!((e - 0.059).abs() < 1e-9, "{e}");
        assert!(extras_of(&c.tick(101 * MS).unwrap()).is_empty());
    }

    #[test]
    fn a_batch_tree_is_chosen_by_the_end_of_the_batch_a_receiver_needs() {
        // Receiver 3 lacks two symbols of block 1 on A (k0), due at 90 and 180 ms. B reaches
        // it first (45 ms) but 45 ms apart, D starts at 100 ms 1 ms apart, C at 55 ms 20
        // ms apart: for the two symbols it needs C ends first (75 ms; B 90, D 101). A batch
        // of a whole block (16) would end first on D.
        let topo = TbpTopology {
            nodes: 4,
            source: 0,
            receivers: vec![1, 2, 3],
            edges: vec![
                (0, 1),
                (0, 2),
                (0, 3),
                (1, 2),
                (1, 3),
                (2, 1),
                (2, 3),
                (3, 1),
                (3, 2),
            ],
            trees: vec![vec![0, 1, 2], vec![0, 3, 4], vec![1, 5, 6], vec![2, 7, 8]],
        };
        for eg_batch in [false, true] {
            let mut c = ctl(
                &topo,
                Params {
                    v: 64.0,
                    eg_trees: 1,
                    eg_batch,
                    ..params()
                },
                TreeSet::Family,
                Workload::Object { source_symbols: 32 },
            );
            for (k, f0, gap) in [(1, 0.045, 0.045), (2, 0.055, 0.02), (3, 0.1, 0.001)] {
                c.trees[k].w = 1000.0;
                c.base_delay[3][k] = f0;
                c.rate[3][k] = 1.0 / gap;
                assert!((c.eta(0, k, 1, 3, true) - f0).abs() < 1e-12);
            }
            let mut eta = vec![0.0; 16];
            eta[14] = 0.09;
            eta[15] = 0.18;
            c.eg = vec![EgEntry {
                b: 1,
                rx: vec![(3, eta, 16)],
                late: 0,
                completion: 0.18,
                orig: 0.18,
                at: None,
            }];
            let trees = c.eg_candidate_trees(0, 0);
            assert_eq!(trees, if eg_batch { vec![0, 1, 2] } else { vec![0, 1] });
        }
    }

    #[test]
    fn a_receiver_complete_through_extras_leaves_the_originals_baseline() {
        // Receiver 1 holds 22 of A, receiver 2 20; A is slow to 1 (0.5/s) and fast to 2.
        // The batch sends extras on C for block 1. Then receiver 1 reports ten of them:
        // with A's 17..22 it holds 16 and is done, though A's 23..32 are still 2..20 s
        // away there. The block's originals-only completion is receiver 2's.
        let mut s = e3();
        s.trees.remove(1);
        let mut c = ctl(
            &s,
            Params {
                v: 64.0,
                eg_trees: 1,
                eg_batch: true,
                ..params()
            },
            TreeSet::Family,
            Workload::Object { source_symbols: 32 },
        );
        c.trees[0].w = 100.0;
        c.trees[1].w = 0.0;
        assert_eq!(assigns(&c.tick(0).unwrap()).len(), 32);
        c.on_report(100 * MS, &report(1, 1, 100 * MS, &[], &[(0, 22), (1, 0)]));
        c.on_report(100 * MS, &report(2, 1, 100 * MS, &[], &[(0, 20), (1, 0)]));
        c.trees[1].w = 1000.0;
        c.trees[0].rtt = 0.1;
        c.trees[1].rtt = 0.1;
        for d in [1, 2] {
            c.rate[d][1] = 1000.0;
            c.base_delay[d][1] = 0.05;
        }
        c.rate[1][0] = 0.5;
        c.rate[2][0] = 50.0;
        let extras = extras_of(&c.tick(101 * MS).unwrap());
        assert!(extras.len() >= 10, "{extras:?}");
        assert!(c.on_report(150 * MS, &report(1, 2, 150 * MS, &[], &[(0, 22), (1, 10)])));
        let entry = c.eg_entry(150 * MS, 1).unwrap();
        assert!(entry.orig < 1.0, "{}", entry.orig);
        assert!(c.eta(150 * MS, 0, 32, 1, false) > 10.0);
    }

    #[test]
    fn a_capped_batch_is_ranked_by_its_capped_gain() {
        // 48 originals on A; receiver 2 holds the first 20 and A's rate there has collapsed:
        // block 1 waits for 12 (the last in 24 s), block 2 for 16 (the last in 56 s), 2 s
        // apart. All but two of block 2's originals are already covered, and all but one of
        // block 1's. Block 2 leads (56 s); a batch on C may cover only two there, which
        // moves its completion to its 14th original (52 s): 4 s, below block 1's 24 s. Block
        // 1 then may cover only one: 2 s. Block 2 comes back and gets the first extra. With
        // three of block 1's coverable (30 to 32), its capped gain is 6 s and it goes first.
        for open1 in [1u64, 3] {
            let mut s = e3();
            s.trees.remove(1);
            let mut c = ctl(
                &s,
                Params {
                    v: 64.0,
                    eg_trees: 1,
                    eg_batch: true,
                    ..params()
                },
                TreeSet::Family,
                Workload::Object { source_symbols: 48 },
            );
            c.trees[0].w = 100.0;
            c.trees[1].w = 0.0;
            assert_eq!(assigns(&c.tick(0).unwrap()).len(), 48);
            c.on_report(100 * MS, &report(1, 1, 100 * MS, &[], &[(0, 48), (1, 0)]));
            c.on_report(100 * MS, &report(2, 1, 100 * MS, &[], &[(0, 20), (1, 0)]));
            c.rate[2][0] = 0.5;
            c.rate_eg[2][0] = 0.5;
            for x in c.syms.iter_mut() {
                if x.tree == 0 && ((21..33 - open1).contains(&x.seq) || (33..47).contains(&x.seq)) {
                    x.covered = true;
                }
            }
            c.trees[1].w = 1000.0;
            for d in [1, 2] {
                c.rate[d][1] = 1000.0;
                c.base_delay[d][1] = 0.05;
            }
            c.trees[0].rtt = 0.1;
            c.trees[1].rtt = 0.1;
            let extras = extras_of(&c.tick(101 * MS).unwrap());
            let first = if open1 == 1 { 2 } else { 1 };
            assert_eq!(extras.first(), Some(&(1, first)), "{extras:?}");
        }
    }

    #[test]
    fn a_burst_after_a_gap_is_spaced_behind_its_first_symbol() {
        // C delivers to receiver 2 at 100 symbols/s, 50 ms after assignment. One symbol
        // assigned at 100 ms, two more at 140 ms; none acknowledged. At 140 ms they are
        // expected in 10, 50 and 60 ms (the third behind the second, not the first), and
        // a fresh one in 70 ms.
        let mut c = late_block_on_a(
            Params {
                eg_batch: true,
                ..params()
            },
            false,
        );
        c.rate_eg[2][1] = 100.0;
        c.rate[2][1] = 100.0;
        c.base_delay[2][1] = 0.05;
        for at in [100, 140, 140] {
            c.trees[1].sent.push(at * MS);
        }
        let now = 140 * MS;
        let got: Vec<f64> = (1..=4).map(|q| c.eta(now, 1, q, 2, q == 4)).collect();
        for (g, want) in got.iter().zip([0.01, 0.05, 0.06, 0.07]) {
            assert!((g - want).abs() < 1e-9, "{got:?}");
        }
        // A long burst: at 1000 symbols/s, one symbol at 100 ms and 33 at
        // 140 ms. The 34th is expected 33 intervals behind the burst's first (83 ms), also
        // when a 35th goes out a tick later: at 141 ms it is expected 82 ms out, behind the
        // burst's first, not a base delay out.
        c.rate_eg[2][1] = 1000.0;
        c.rate[2][1] = 1000.0;
        c.trees[1].sent = AssignLog::default();
        c.trees[1].sent.push(100 * MS);
        for _ in 0..33 {
            c.trees[1].sent.push(140 * MS);
        }
        assert!((c.eta(now, 1, 34, 2, false) - 0.082).abs() < 1e-9);
        assert!((c.eta(now, 1, 35, 2, true) - 0.083).abs() < 1e-9);
        c.trees[1].sent.push(141 * MS);
        let e = c.eta(141 * MS, 1, 35, 2, false);
        assert!((e - 0.082).abs() < 1e-9, "{e}");
        // More assignment times than any fixed scan: one symbol at 132 ms, four at 140 ms,
        // then one per ms from 141 to 171 ms. At 172 ms the 37th (fresh) is expected in 53
        // ms and the 38th in 54; once the 37th is assigned, still 54 for the 38th.
        c.trees[1].sent = AssignLog::default();
        c.trees[1].sent.push(132 * MS);
        for _ in 0..4 {
            c.trees[1].sent.push(140 * MS);
        }
        for t in 141..=171 {
            c.trees[1].sent.push(t * MS);
        }
        let now = 172 * MS;
        assert_eq!(c.trees[1].sent.count, 36);
        assert!((c.eta(now, 1, 36, 2, false) - 0.052).abs() < 1e-9);
        assert!((c.eta(now, 1, 37, 2, true) - 0.053).abs() < 1e-9);
        c.trees[1].sent.push(now);
        assert!((c.eta(now, 1, 37, 2, false) - 0.053).abs() < 1e-9);
        assert!((c.eta(now, 1, 38, 2, true) - 0.054).abs() < 1e-9);
        // Assignments at the last representable time end the pass too.
        c.trees[1].sent = AssignLog::default();
        c.trees[1].sent.push(Nanos::MAX);
        c.trees[1].sent.push(Nanos::MAX);
        c.report_rx_local[2] = Nanos::MAX;
        assert!((c.eta(Nanos::MAX, 1, 2, 2, false) - 0.051).abs() < 1e-9);
        assert!((c.eta(Nanos::MAX, 1, 3, 2, true) - 0.052).abs() < 1e-9);
    }

    #[test]
    fn fifo_bounds_do_not_depend_on_when_they_are_computed() {
        // C delivers to receiver 2 at 1000 symbols/s, 50 ms after assignment. Seven symbols
        // assigned at one instant: the fresh eighth is expected 57 ms out, to the bit,
        // whether the bounds were extended after each assignment or computed once.
        let mut c = late_block_on_a(
            Params {
                eg_batch: true,
                ..params()
            },
            false,
        );
        c.rate_eg[2][1] = 1000.0;
        c.rate[2][1] = 1000.0;
        c.base_delay[2][1] = 0.05;
        let now = 140 * MS;
        for _ in 0..7 {
            c.trees[1].sent.push(now);
            c.eta(now, 1, c.trees[1].sent.count + 1, 2, true);
        }
        let warm = c.eta(now, 1, 8, 2, true);
        // only the current group is kept for a lookup of the newest symbols
        assert!(c.eg_fifo.borrow().map[&(2, 1)].groups.is_none());
        c.eg_fifo.borrow_mut().map.clear();
        let cold = c.eta(now, 1, 8, 2, true);
        assert_eq!(warm.to_bits(), cold.to_bits());
        assert!((cold - 0.057).abs() < 1e-12, "{cold}");
        // One symbol at 132 ms, four at 140, one per ms from 141 to 171: looked up at 172
        // ms after the newest, older symbols get the bounds of a cold pass (3: 19 ms, 20:
        // 36 ms), the groups kept from then on.
        c.trees[1].sent = AssignLog::default();
        c.trees[1].sent.push(132 * MS);
        for _ in 0..4 {
            c.trees[1].sent.push(140 * MS);
        }
        for t in 141..=171 {
            c.trees[1].sent.push(t * MS);
        }
        let now = 172 * MS;
        c.eta(now, 1, 37, 2, true);
        let warm: Vec<u64> = [3, 20, 36]
            .iter()
            .map(|&q| c.eta(now, 1, q, 2, false).to_bits())
            .collect();
        assert!(c.eg_fifo.borrow().map[&(2, 1)].groups.is_some());
        let cold: Vec<u64> = [3, 20, 36]
            .iter()
            .map(|&q| {
                c.eg_fifo.borrow_mut().map.clear();
                c.eta(now, 1, q, 2, false).to_bits()
            })
            .collect();
        assert_eq!(warm, cold);
        for (b, want) in cold.iter().zip([0.019, 0.036, 0.052]) {
            assert!((f64::from_bits(*b) - want).abs() < 1e-12);
        }
        // With no room to keep groups, the same values, none kept.
        c.eg_fifo.borrow_mut().map.clear();
        c.eg_fifo.borrow_mut().budget = 0;
        c.eta(now, 1, 37, 2, true);
        let lean: Vec<u64> = [3, 20, 36]
            .iter()
            .map(|&q| c.eta(now, 1, q, 2, false).to_bits())
            .collect();
        assert_eq!(lean, cold);
        assert!(c.eg_fifo.borrow().map[&(2, 1)].groups.is_none());
        // With room for two group entries: 2 keeps none, then 1 keeps two, then 36 would add
        // 31 more and drops them; after that the 33 do not fit and none are kept. Every
        // lookup still gives the cold bits, and the kept count matches the live groups.
        *c.eg_fifo.borrow_mut() = EgFifoCache {
            budget: 2,
            ..Default::default()
        };
        let keeps = [false, true, false, false, false, false];
        for (q, keep) in [2, 1, 36, 3, 20, 1].into_iter().zip(keeps) {
            let got = c.eta(now, 1, q, 2, false).to_bits();
            {
                let cache = c.eg_fifo.borrow();
                let live: usize = cache
                    .map
                    .values()
                    .filter_map(|f| f.groups.as_ref())
                    .map(Vec::len)
                    .sum();
                assert_eq!(live, cache.kept, "{q}");
                assert!(cache.kept <= 2);
                assert_eq!(cache.map[&(2, 1)].groups.is_some(), keep, "{q}");
            }
            let mut cold = EgFifoCache::default();
            std::mem::swap(&mut cold, &mut c.eg_fifo.borrow_mut());
            let want = c.eta(now, 1, q, 2, false).to_bits();
            std::mem::swap(&mut cold, &mut c.eg_fifo.borrow_mut());
            assert_eq!(got, want, "{q}");
        }
    }

    #[test]
    fn with_a_batch_a_complete_receiver_does_not_make_a_symbol_late() {
        // Trees A (0), B (1) and C (2); all 32 originals on A, then ten extras of block 1 on
        // C at 50 ms (covering A's 22 and 24 to 32). Receiver 1 holds A's first 22 and the ten
        // extras: block 1 complete, though A's 23 is 2 s away there. Receiver 2 holds A's
        // first 31; its last symbol of block 1 is C's first extra, 51 ms out. B, idle, reaches
        // it in 50 ms: 1 ms sooner, but the only uncovered late original is late only at
        // receiver 1, which no longer needs it. Nothing is sent.
        let mut c = ctl(
            &e3(),
            Params {
                v: 64.0,
                eg_trees: 1,
                eg_batch: true,
                ..params()
            },
            TreeSet::Family,
            Workload::Object { source_symbols: 32 },
        );
        c.trees[0].w = 100.0;
        c.trees[1].w = 0.0;
        c.trees[2].w = 0.0;
        assert_eq!(assigns(&c.tick(0).unwrap()).len(), 32);
        c.trees[2].w = 1000.0;
        let mut out = Vec::new();
        for _ in 0..10 {
            c.assign(50 * MS, 2, 1, true, &mut out);
        }
        for x in c.syms.iter_mut() {
            if x.tree == 0 && (x.seq == 22 || x.seq >= 24) {
                x.covered = true;
            }
        }
        assert!(c.on_report(
            100 * MS,
            &report(1, 1, 100 * MS, &[], &[(0, 22), (1, 0), (2, 10)])
        ));
        assert!(c.on_report(
            100 * MS,
            &report(2, 1, 100 * MS, &[], &[(0, 31), (1, 0), (2, 0)])
        ));
        for t in &mut c.trees {
            t.rtt = 0.1;
        }
        c.rate[1][0] = 0.5;
        c.rate[2][0] = 1.0;
        c.rate[2][2] = 1000.0;
        c.base_delay[2][2] = 0.102;
        c.trees[1].w = 1000.0;
        c.rate[2][1] = 1000.0;
        c.base_delay[2][1] = 0.05;
        let now = 101 * MS;
        assert!((c.eta(now, 2, 1, 2, false) - 0.051).abs() < 1e-9);
        assert!((c.eta(now, 1, 1, 2, true) - 0.05).abs() < 1e-9);
        assert!(c.eta(now, 0, 23, 1, false) > 1.0);
        let extras = extras_of(&c.tick(now).unwrap());
        assert!(extras.is_empty(), "{extras:?}");
    }

    #[test]
    fn a_held_rate_keeps_an_idle_tree_usable_in_the_end_game() {
        // As above, but C delivered at 1000 symbols/s (base delay 50 ms) long ago and has
        // carried nothing for 2 s of reports since. Without eg_rate_hold its rate decays
        // toward 0 over those reports, a fresh symbol on C looks ~1e5 s away, A stays the
        // fastest tree to receiver 2 and nothing is sent.
        for eg_rate_hold in [false, true] {
            let mut c = late_block_on_a(
                Params {
                    eg_trees: 1,
                    eg_recover: true,
                    eg_rate_hold,
                    ..params()
                },
                false,
            );
            c.trees[1].w = 1000.0;
            for d in [1, 2] {
                c.rate[d][1] = 1000.0;
                c.rate_eg[d][1] = 1000.0;
                c.base_delay[d][1] = 0.05;
            }
            for i in 0..20u64 {
                let t = (200 + 100 * i) * MS;
                assert!(c.on_report(t, &report(1, 2 + i, t, &[], &[(0, 32), (1, 0)])));
                assert!(c.on_report(t, &report(2, 2 + i, t, &[(3, 100)], &[(0, 20), (1, 0)])));
            }
            let now = 2_100 * MS;
            // A at receiver 2 has had 12 symbols outstanding for 2 s: its rate decays
            // either way; set it back to the collapse of the scenario.
            c.rate[2][0] = 0.5;
            c.rate_eg[2][0] = 0.5;
            // The shared rate (pricing) decays either way.
            assert!(c.rate[2][1] < 1e-3, "{}", c.rate[2][1]);
            if !eg_rate_hold {
                assert!(c.eta(now, 1, 1, 2, true) > 1e3);
                assert!(extras_of(&c.tick(now).unwrap()).is_empty());
                continue;
            }
            assert_eq!(c.rate_eg[2][1], 1000.0);
            assert!((c.eta(now, 1, 1, 2, true) - 0.05).abs() < 1e-9);
            let extras = extras_of(&c.tick(now).unwrap());
            assert_eq!(extras.len(), 12, "{extras:?}");
            assert!(extras.iter().all(|&(k, b)| k == 1 && b == 1), "{extras:?}");
            // An extra in flight is not expected before a base delay after its assignment.
            assert!((c.eta(now, 1, 1, 2, false) - 0.05).abs() < 1e-9);
            // Reports arriving 10 ms later cannot show the extras yet: the rate is held,
            // they are still expected 40 ms (the first) to 51 ms (the 12th, 11 intervals
            // behind) out, and nothing more is sent.
            let t = now + 10 * MS;
            assert!(c.on_report(t, &report(1, 30, t, &[], &[(0, 32), (1, 0)])));
            assert!(c.on_report(t, &report(2, 30, t, &[], &[(0, 20), (1, 0)])));
            c.rate_eg[2][0] = 0.5;
            assert_eq!(c.rate_eg[2][1], 1000.0);
            assert!((c.eta(t, 1, 1, 2, false) - 0.04).abs() < 1e-9);
            assert!((c.eta(t, 1, 12, 2, false) - 0.051).abs() < 1e-9);
            assert!(extras_of(&c.tick(t).unwrap()).is_empty());
            // Receiver 2's next report comes 50 ms later (60 ms after the extras), still
            // without them: they are 10 ms overdue, so the end game's rate decays for 10 ms
            // of the 50 ms since the last report, not for all of it.
            let t = now + 60 * MS;
            assert!(c.on_report(t, &report(2, 31, t, &[], &[(0, 20), (1, 0)])));
            let tau = c.trees[1].rtt.max(0.05);
            let want = 1000.0 * (-0.01 / tau).exp();
            assert!((c.rate_eg[2][1] - want).abs() < 1e-6, "{}", c.rate_eg[2][1]);
        }
    }

    /// 66 receivers (above EG_ALL_RECEIVERS) and three trees: star A (0 -> every
    /// receiver), B through receiver 1 and C through receiver 2.
    fn wide_three_trees() -> TbpTopology {
        wide_three_trees_n(66)
    }

    /// Source 0 and receivers 1..=n: star A from 0, tree B from 0 through receiver 1 to every
    /// other receiver, tree C from 0 through receiver 2 to every other receiver.
    fn wide_three_trees_n(n: usize) -> TbpTopology {
        let mut edges: Vec<(usize, usize)> = (1..=n).map(|d| (0, d)).collect();
        edges.extend((2..=n).map(|d| (1, d)));
        edges.extend((1..=n).filter(|&d| d != 2).map(|d| (2, d)));
        let star: Vec<usize> = (0..n).collect();
        let b: Vec<usize> = std::iter::once(0).chain(n..2 * n - 1).collect();
        let c: Vec<usize> = std::iter::once(1).chain(2 * n - 1..3 * n - 2).collect();
        TbpTopology {
            nodes: n + 1,
            source: 0,
            receivers: (1..=n).collect(),
            edges,
            trees: vec![star, b, c],
        }
    }

    #[test]
    fn with_recovery_a_recomputed_block_is_rescored_on_every_tree() {
        // Receivers 65 and 66 each lack A's last symbol, expected in 2 s when the cache is
        // built. B reaches both in 0.5 s; C reaches 65 in 1.8 s and 66 in 50 ms: cached
        // gains 1.5 s on B, 0.2 s on C. Then 65 reports the symbol before the cache is
        // rebuilt: on the recomputed block C saves 1.95 s and B still 1.5 s.
        let topo = wide_three_trees();
        let (r1, r2) = (65, 66);
        for eg_recover in [false, true] {
            let mut c = ctl(
                &topo,
                Params {
                    v: 64.0,
                    eg_trees: 2,
                    eg_recover,
                    ..params()
                },
                TreeSet::Family,
                Workload::Object { source_symbols: 32 },
            );
            c.trees[0].w = 100.0;
            c.trees[1].w = 0.0;
            c.trees[2].w = 0.0;
            assert_eq!(assigns(&c.tick(0).unwrap()).len(), 32);
            for d in 1..=66 {
                let held = if d == r1 || d == r2 { 31 } else { 32 };
                assert!(c.on_report(
                    100 * MS,
                    &report(d, 1, 100 * MS, &[], &[(0, held), (1, 0), (2, 0)])
                ));
            }
            c.rate[r1][0] = 0.5;
            c.rate[r2][0] = 0.5;
            assert!(extras_of(&c.tick(100 * MS).unwrap()).is_empty());
            assert!((c.eg[0].completion - 2.0).abs() < 1e-9);
            let now = 100 * MS + MS / 2;
            assert!(c.on_report(now, &report(r1, 2, now, &[], &[(0, 32), (1, 0), (2, 0)])));
            c.trees[0].w = 0.0;
            for (k, d, eta) in [(1, r1, 0.5), (1, r2, 0.5), (2, r1, 1.8), (2, r2, 0.05)] {
                c.trees[k].w = 1000.0;
                c.trees[k].rtt = 0.1;
                c.base_delay[d][k] = 0.01;
                let age = secs(now.saturating_sub(c.report_rx_local[d]));
                c.rate[d][k] = 1.0 / (eta + age);
            }
            let extras = extras_of(&c.tick(now).unwrap());
            // Without recovery the cached gains rank B first; with it, C.
            let want = if eg_recover { 2 } else { 1 };
            assert_eq!(extras, vec![(want, 1)], "eg_recover {eg_recover}");
        }
    }

    #[test]
    fn with_recovery_a_stale_cached_gain_is_rescored_before_use() {
        // Above EG_ALL_RECEIVERS the end game reuses its cache for a report period (1 ms).
        // Receiver 66 lacks A's last two symbols. At the rebuild (160 ms) they are expected
        // in 50 and 160 ms. Half a millisecond later 66 reports the first, its rate on A
        // rises and the last is now expected in about 80 ms, while B opens with a 50 ms
        // delivery: an extra on B saves about 30 ms, less than B's RTT of 100 ms. The
        // cached arrivals say it saves 110 ms.
        // With eg_batch the cached entry is refreshed the same way, and so when the report
        // arrives at the rebuild's own time (only the report then makes the entry stale).
        let topo = wide_three_trees();
        let n = 66;
        let modes = [(false, false), (true, false), (false, true)];
        for ((eg_recover, eg_batch), later) in modes.into_iter().flat_map(|m| [(m, MS / 2), (m, 0)])
        {
            let mut c = ctl(
                &topo,
                Params {
                    v: 64.0,
                    eg_trees: 1,
                    eg_recover,
                    eg_batch,
                    ..params()
                },
                TreeSet::Family,
                Workload::Object { source_symbols: 32 },
            );
            c.trees[0].w = 100.0;
            c.trees[1].w = 0.0;
            c.trees[2].w = 0.0;
            assert_eq!(assigns(&c.tick(0).unwrap()).len(), 32);
            for d in 1..=n {
                let held = if d == n { 30 } else { 32 };
                assert!(c.on_report(
                    100 * MS,
                    &report(d, 1, 100 * MS, &[], &[(0, held), (1, 0), (2, 0)])
                ));
            }
            c.trees[0].rtt = 0.1;
            c.rate[n][0] = 1.0 / 0.110;
            assert!(extras_of(&c.tick(100 * MS).unwrap()).is_empty());
            // Rebuilt at 160 ms; a fresh symbol on A, behind the late ones, saves nothing.
            assert!(extras_of(&c.tick(160 * MS).unwrap()).is_empty());
            assert_eq!(c.eg.len(), 1);
            assert!((c.eg[0].completion - 0.16).abs() < 1e-9);
            let now = 160 * MS + later;
            assert!(c.on_report(now, &report(n, 2, now, &[], &[(0, 31), (1, 0), (2, 0)])));
            let e = c.eta(now, 0, 32, n, false);
            assert!(e > 0.075 && e < 0.085, "{e}");
            c.trees[1].w = 1000.0;
            c.trees[1].rtt = 0.1;
            c.rate[n][1] = 1.0 / 0.05;
            c.base_delay[n][1] = 0.01;
            let (gain0, cover0) = (c.counters.eg_stop_gain, c.counters.eg_stop_cover);
            let extras = extras_of(&c.tick(now).unwrap());
            if eg_recover || eg_batch {
                assert!(extras.is_empty(), "{extras:?}");
                assert!((c.eg[0].completion - e).abs() < 1e-9);
                // the one candidate fell to the RTT: a gain stop, not a cover stop
                assert_eq!(c.counters.eg_stop_gain, gain0 + 1);
                assert_eq!(c.counters.eg_stop_cover, cover0);
            } else {
                assert_eq!(extras, vec![(1, 1)]);
            }
        }
    }

    /// The stale-cache scenario of `with_recovery_a_stale_cached_gain_is_rescored_before_use`
    /// on `wide_three_trees_n(n)`: the cache is built at 160 ms, receiver n reports at
    /// 160 ms + `later`, and the tick at that time either sends an extra on B or not.
    /// Returns (extras, gain stops added, cover stops added, eg_at after the tick).
    fn stale_lead_case(
        n: usize,
        later: Nanos,
        eg_recover: bool,
        eg_batch: bool,
        eg_refresh_s: f64,
    ) -> (Vec<(u32, u32)>, u64, u64, Option<Nanos>) {
        let topo = wide_three_trees_n(n);
        let mut c = ctl(
            &topo,
            Params {
                v: 64.0,
                eg_trees: 1,
                eg_recover,
                eg_batch,
                eg_refresh_s,
                ..params()
            },
            TreeSet::Family,
            Workload::Object { source_symbols: 32 },
        );
        c.trees[0].w = 100.0;
        c.trees[1].w = 0.0;
        c.trees[2].w = 0.0;
        assert_eq!(assigns(&c.tick(0).unwrap()).len(), 32);
        for d in 1..=n {
            let held = if d == n { 30 } else { 32 };
            assert!(c.on_report(
                100 * MS,
                &report(d, 1, 100 * MS, &[], &[(0, held), (1, 0), (2, 0)])
            ));
        }
        c.trees[0].rtt = 0.1;
        c.rate[n][0] = 1.0 / 0.110;
        assert!(extras_of(&c.tick(100 * MS).unwrap()).is_empty());
        assert!(extras_of(&c.tick(160 * MS).unwrap()).is_empty());
        assert_eq!(c.eg_at, Some(160 * MS));
        assert!((c.eg[0].completion - 0.16).abs() < 1e-9);
        let now = 160 * MS + later;
        assert!(c.on_report(now, &report(n, 2, now, &[], &[(0, 31), (1, 0), (2, 0)])));
        c.trees[1].w = 1000.0;
        c.trees[1].rtt = 0.1;
        c.rate[n][1] = 1.0 / 0.05;
        c.base_delay[n][1] = 0.01;
        let (gain0, cover0) = (c.counters.eg_stop_gain, c.counters.eg_stop_cover);
        let extras = extras_of(&c.tick(now).unwrap());
        (
            extras,
            c.counters.eg_stop_gain - gain0,
            c.counters.eg_stop_cover - cover0,
            c.eg_at,
        )
    }

    #[test]
    fn with_eg_refresh_few_receivers_reuse_the_cache_like_many() {
        // Five receivers with eg_refresh_s = 1 ms behave as 66 do without it: the cache built
        // at 160 ms is reused half a millisecond later (no rebuild), and with eg_recover or
        // eg_batch the stale lead is recomputed before use, so the cached 110 ms saving of
        // an extra on B is found to be about 30 ms, below B's RTT: no extra, a gain stop.
        // (Without either option the cached gain would be used as it is above 64, so
        // eg_refresh_s is refused there: `eg_refresh_needs_batch_or_recover`.)
        // Without eg_refresh_s, five receivers rebuild at once and never send it.
        let modes = [(true, false), (false, true), (true, true)];
        for (eg_recover, eg_batch) in modes {
            for later in [MS / 2, 0] {
                let many = stale_lead_case(66, later, eg_recover, eg_batch, 0.0);
                let few = stale_lead_case(5, later, eg_recover, eg_batch, 0.001);
                assert_eq!(
                    few, many,
                    "recover {eg_recover} batch {eg_batch} later {later}"
                );
                assert_eq!(few.3, Some(160 * MS), "reused, not rebuilt");
                assert_eq!((few.0.len(), few.1, few.2), (0, 1, 0));
                // the default rebuilds at the report's instant and sees the true saving
                let exact = stale_lead_case(5, later, eg_recover, eg_batch, 0.0);
                assert!(exact.0.is_empty(), "{exact:?}");
                if later > 0 {
                    assert_eq!(exact.3, Some(160 * MS + later));
                }
            }
        }
    }

    #[test]
    fn eg_refresh_bounds_the_rebuilds_to_one_per_period() {
        // Five receivers, reports every 0.4 ms, a tick at every report (steps 0..8, 0 to 2.8
        // ms): with eg_refresh_s = 2 ms the cache is rebuilt at step 0 and next at 2 ms (step
        // 5), without it at every instant.
        for (refresh, want) in [(0.002, vec![0, 5]), (0.0, vec![0, 1, 2, 3, 4, 5, 6, 7])] {
            let topo = wide_three_trees_n(5);
            let mut c = ctl(
                &topo,
                Params {
                    v: 64.0,
                    eg_trees: 1,
                    eg_batch: true,
                    eg_refresh_s: refresh,
                    ..params()
                },
                TreeSet::Family,
                Workload::Object { source_symbols: 32 },
            );
            c.trees[0].w = 100.0;
            c.trees[1].w = 0.0;
            c.trees[2].w = 0.0;
            assert_eq!(assigns(&c.tick(0).unwrap()).len(), 32);
            let (rebuilds0, reuses0) = (c.counters.eg_rebuilds, c.counters.eg_reuses);
            let t0 = 100 * MS;
            let mut rebuilt = vec![];
            let mut last = None;
            for i in 0..8u64 {
                let now = t0 + i * 2 * MS / 5;
                for d in 1..=5 {
                    let held = if d == 5 { 30 } else { 32 };
                    assert!(c.on_report(
                        now,
                        &report(d, i + 1, now, &[], &[(0, held), (1, 0), (2, 0)])
                    ));
                }
                c.tick(now).unwrap();
                if c.eg_at != last {
                    rebuilt.push(i);
                    last = c.eg_at;
                }
            }
            assert_eq!(rebuilt, want, "eg_refresh_s {refresh}");
            // every other step reused the cache built at an earlier instant
            let reuses = if refresh > 0.0 {
                8 - want.len() as u64
            } else {
                0
            };
            assert_eq!(
                c.counters.eg_reuses - reuses0,
                reuses,
                "eg_refresh_s {refresh}"
            );
            assert_eq!(c.counters.eg_rebuilds - rebuilds0, want.len() as u64);
        }
    }

    #[test]
    fn eg_refresh_needs_batch_or_recover() {
        let with = |eg_batch, eg_recover| Params {
            eg_refresh_s: 0.001,
            eg_batch,
            eg_recover,
            ..params()
        };
        assert!(with(false, false).validate().is_err());
        for (b, r) in [(true, false), (false, true), (true, true)] {
            assert!(with(b, r).validate().is_ok());
        }
        // static dispatch turns recovery off, so there only eg_batch will do
        for dispatch in [TbpDispatch::StaticEqual, TbpDispatch::StaticWeighted] {
            for (b, r, ok) in [
                (false, true, false),
                (true, false, true),
                (true, true, true),
            ] {
                let p = Params {
                    dispatch,
                    ..with(b, r)
                };
                assert_eq!(
                    p.validate().is_ok(),
                    ok,
                    "{dispatch:?} batch {b} recover {r}"
                );
            }
        }
        // off needs neither
        let off = Params {
            eg_refresh_s: 0.0,
            ..params()
        };
        assert!(off.validate().is_ok());
    }

    #[test]
    fn gain_share_divides_the_gain_among_trees_on_a_shared_edge() {
        // Relay x = 3: trees {s->x, x->r1, x->r2}, {s->x, x->r1, r1->r2} share x->r1, the
        // star {s->r1, s->r2} has only source edges. With gain_share 0.5 the two sharing
        // trees steer at 0.5 / 2, the star at min(gamma, 0.5 / 1) = gamma; once one sharing
        // tree retires the other steers at gamma again. Zero queues: each step is
        // gamma V dt / rtt.
        let mut topo = e3_relay();
        topo.trees = vec![vec![4, 5, 6], vec![4, 5, 2], vec![0, 1]];
        let steps = |c: &mut TbpController, at: Nanos| {
            for tree in &mut c.trees[..3] {
                tree.w = 100.0;
                tree.limited = true;
                tree.rtt = 0.1;
            }
            c.update_windows(at);
            (0..3).map(|k| c.window(k) - 100.0).collect::<Vec<_>>()
        };
        let up = |g: f64| g * 64.0 * 0.01 / 0.1;
        let p = |gain_share: f64| Params {
            v: 64.0,
            gain_share,
            ..params()
        };
        let mut off = ctl(&topo, p(0.0), TreeSet::Family, Workload::Saturated);
        let d = steps(&mut off, 10 * MS);
        assert!(d.iter().all(|&x| (x - up(0.5)).abs() < 1e-9), "{d:?}");
        let mut c = ctl(&topo, p(0.5), TreeSet::Family, Workload::Saturated);
        let d = steps(&mut c, 10 * MS);
        assert!((d[0] - up(0.25)).abs() < 1e-9, "{d:?}");
        assert!((d[1] - up(0.25)).abs() < 1e-9, "{d:?}");
        assert!((d[2] - up(0.5)).abs() < 1e-9, "{d:?}");
        let mut out = Vec::new();
        c.retire(1, 15 * MS, false, &mut out);
        let d = steps(&mut c, 20 * MS);
        assert!((d[0] - up(0.5)).abs() < 1e-9, "{d:?}");
    }

    #[test]
    fn gain_depth_divides_the_gain_by_the_tree_depth() {
        // E3: the star {s->1, s->2} is one hop deep, {s->1, 1->2} and {s->2, 2->1} two. With
        // gain_depth 0.5 the star keeps gamma = min(0.5, 0.5 / 1), the others steer at
        // 0.5 / 2. Zero queues: each step is gamma V dt / rtt.
        let steps = |gain_depth: f64| {
            let p = Params {
                v: 64.0,
                gain_depth,
                ..params()
            };
            let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
            assert_eq!(
                (0..3).map(|k| c.trees[k].depth).collect::<Vec<_>>(),
                vec![1, 2, 2]
            );
            for tree in &mut c.trees[..3] {
                tree.w = 100.0;
                tree.limited = true;
                tree.rtt = 0.1;
            }
            c.update_windows(10 * MS);
            (0..3).map(|k| c.window(k) - 100.0).collect::<Vec<_>>()
        };
        let up = |g: f64| g * 64.0 * 0.01 / 0.1;
        let d = steps(0.0);
        assert!(d.iter().all(|&x| (x - up(0.5)).abs() < 1e-9), "{d:?}");
        let d = steps(0.5);
        assert!((d[0] - up(0.5)).abs() < 1e-9, "{d:?}");
        assert!((d[1] - up(0.25)).abs() < 1e-9, "{d:?}");
        assert!((d[2] - up(0.25)).abs() < 1e-9, "{d:?}");
        // a recycled slot takes the depth of its new edges
        let mut c = ctl(&e3(), params(), TreeSet::Family, Workload::Saturated);
        let mut out = Vec::new();
        c.retire(1, 5 * MS, false, &mut out);
        c.recycle_slot(1, vec![0, 1], 10 * MS);
        assert_eq!(c.trees[1].depth, 1);
        assert_eq!(path_depth(&[]), 0);
    }

    #[test]
    fn gain_cong_counts_only_congested_hops() {
        // E3 trees: 0 = {s->1, s->2}, 1 = {s->1, 1->2}, 2 = {s->2, 2->1}. Queues of 8 on
        // s->1 and 1->2: tree 1 has two congested hops on one path, tree 0 one, tree 2 none.
        // By depth the gains are 0.5 / 1, 0.5 / 2, 0.5 / 2; counting congested hops (8 or
        // more symbols) tree 2 regains 0.5 / 1, and the others keep theirs.
        let steps = |gain_cong: f64| {
            let p = Params {
                v: 64.0,
                gain_depth: 0.5,
                gain_cong,
                ..params()
            };
            let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
            c.edge_q[0] = 8;
            c.edge_q[2] = 8;
            for tree in &mut c.trees[..3] {
                tree.w = 100.0;
                tree.limited = true;
                tree.rtt = 0.1;
            }
            let hops = (0..3).map(|k| c.gain_hops(k)).collect::<Vec<_>>();
            c.update_windows(10 * MS);
            (
                hops,
                (0..3).map(|k| c.window(k) - 100.0).collect::<Vec<_>>(),
            )
        };
        let (h, by_depth) = steps(0.0);
        assert_eq!(h, vec![1, 2, 2]);
        let (h, by_cong) = steps(8.0);
        assert_eq!(h, vec![1, 2, 0]);
        assert!(by_depth.iter().all(|&x| x > 0.0), "{by_depth:?}");
        assert!(
            (by_cong[0] - by_depth[0]).abs() < 1e-9,
            "{by_cong:?} {by_depth:?}"
        );
        assert!(
            (by_cong[1] - by_depth[1]).abs() < 1e-9,
            "{by_cong:?} {by_depth:?}"
        );
        assert!(
            (by_cong[2] - 2.0 * by_depth[2]).abs() < 1e-9,
            "{by_cong:?} {by_depth:?}"
        );
        // a queue just below the threshold does not count
        let (h, _) = steps(9.0);
        assert_eq!(h, vec![0, 0, 0]);
    }

    #[test]
    fn gain_depth_up_caps_only_increases() {
        // E3 trees: 0 = {s->1, s->2} (depth 1), 1 = {s->1, 1->2} and 2 = {s->2, 2->1}
        // (depth 2). With gain_depth 0.5 a depth-2 tree steers at 0.25 instead of 0.5.
        let steps = |gain_depth_up: bool, q: u64| {
            let p = Params {
                v: 64.0,
                gain_depth: 0.5,
                gain_depth_up,
                ..params()
            };
            let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
            c.edge_q[0] = q;
            for tree in &mut c.trees[..3] {
                tree.w = 100.0;
                tree.limited = true;
                tree.rtt = 0.1;
            }
            c.update_windows(10 * MS);
            (0..3).map(|k| c.window(k) - 100.0).collect::<Vec<_>>()
        };
        // Below the target (no queues) every tree grows, and the cap acts either way.
        let (a, b) = (steps(false, 0), steps(true, 0));
        assert!(a.iter().all(|&x| x > 0.0), "{a:?}");
        for k in 0..3 {
            assert!((a[k] - b[k]).abs() < 1e-9, "{a:?} {b:?}");
        }
        // s->1 far above the target: trees 0 and 1 shrink. With gain_depth_up the depth-2
        // tree 1 shrinks at the full gain, twice its capped step; tree 0 (depth 1) is unchanged.
        let (a, b) = (steps(false, 1000), steps(true, 1000));
        assert!(a[0] < 0.0 && a[1] < 0.0, "{a:?}");
        assert!((a[0] - b[0]).abs() < 1e-9, "{a:?} {b:?}");
        assert!((b[1] - 2.0 * a[1]).abs() < 1e-9, "{a:?} {b:?}");
        // tree 2 avoids s->1 and grows in the same update, capped in both modes
        assert!(a[2] > 0.0 && (a[2] - b[2]).abs() < 1e-9, "{a:?} {b:?}");
        // the flag needs a depth cap to act on
        let p = Params {
            gain_depth_up: true,
            ..params()
        };
        assert!(p.validate().is_err());
    }

    #[test]
    fn gamma_up_must_be_nonnegative_and_needs_gamma() {
        for x in [-0.1, f64::NAN, f64::INFINITY] {
            let p = Params {
                gamma_up: x,
                ..params()
            };
            assert!(p.validate().is_err(), "{x}");
        }
        let p = Params {
            gamma_up: 0.25,
            gamma: 0.0,
            ..params()
        };
        assert!(p.validate().is_err());
        for x in [0.0, 0.25] {
            let p = Params {
                gamma_up: x,
                ..params()
            };
            assert!(p.validate().is_ok());
        }
    }

    #[test]
    fn the_ramp_is_reached_at_theta_lo_and_reset_when_a_slot_is_reused() {
        // V = 64, theta_lo = 0.25: a tree is ramped once its price reaches 16 in an update,
        // stays ramped when its price falls again, and starts unramped when its slot is
        // reactivated (same edges) or recycled (new edges).
        let p = Params {
            v: 64.0,
            beta_once: true,
            ..params()
        };
        let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
        assert!((0..3).all(|k| !c.trees[k].ramped));
        let e = c.first_hop(0)[0];
        c.set_local_queue(e, 0);
        c.update_windows(5 * MS);
        assert!(!c.trees[0].ramped);
        c.set_local_queue(e, 16);
        assert!(c.price(0) >= 16);
        c.update_windows(10 * MS);
        assert!(c.trees[0].ramped);
        c.set_local_queue(e, 0);
        c.update_windows(15 * MS);
        assert!(
            c.trees[0].ramped,
            "a low price later does not undo the ramp"
        );
        let mut out = Vec::new();
        let edges = c.trees[0].edges.clone();
        c.retire(0, 20 * MS, false, &mut out);
        assert!(c.install_tree(edges.clone(), 25 * MS, &mut out));
        assert!(c.trees[0].active);
        assert!(!c.trees[0].ramped, "reactivated");
        c.trees[0].ramped = true;
        c.retire(0, 30 * MS, false, &mut out);
        c.recycle_slot(0, edges, 35 * MS);
        assert!(c.trees[0].active);
        assert!(!c.trees[0].ramped, "recycled");
    }

    #[test]
    fn eg_refresh_must_be_nonnegative() {
        let p = Params {
            eg_refresh_s: -0.001,
            ..params()
        };
        assert!(p.validate().is_err());
        for x in [0.0, 0.001] {
            let p = Params {
                eg_refresh_s: x,
                eg_recover: true,
                ..params()
            };
            assert!(p.validate().is_ok());
        }
    }

    #[test]
    fn with_recovery_many_stale_blocks_rebuild_the_cache() {
        // 12 blocks of 16 on A; receiver 66 holds none of them, at 1 symbol/s: an extra on
        // B (50 ms) saves 1 s on every block in the cache built at 160 ms. Then 66 reports
        // two symbols and its rate on A rises past 15/s: every saving falls below B's RTT.
        // Recomputing the lead blocks one by one would take all 12; past EG_RECOMPUTE_MAX
        // the cache is rebuilt instead.
        let topo = wide_three_trees();
        let n = 66;
        let mut c = ctl(
            &topo,
            Params {
                v: 1000.0,
                eg_trees: 1,
                eg_recover: true,
                ..params()
            },
            TreeSet::Family,
            Workload::Object {
                source_symbols: 192,
            },
        );
        c.trees[0].w = 1000.0;
        c.trees[1].w = 0.0;
        c.trees[2].w = 0.0;
        assert_eq!(assigns(&c.tick(0).unwrap()).len(), 192);
        for d in 1..=n {
            let held = if d == n { 0 } else { 192 };
            assert!(c.on_report(
                100 * MS,
                &report(d, 1, 100 * MS, &[], &[(0, held), (1, 0), (2, 0)])
            ));
        }
        c.trees[0].rtt = 0.1;
        c.rate[n][0] = 1.0;
        // The source's queues have drained (nothing else blocks A).
        c.edge_q.iter_mut().for_each(|q| *q = 0);
        assert!(extras_of(&c.tick(160 * MS).unwrap()).is_empty());
        assert_eq!(c.eg_at, Some(160 * MS));
        assert_eq!(c.eg.len(), 12);
        let now = 160 * MS + MS / 2;
        assert!(c.on_report(now, &report(n, 2, now, &[], &[(0, 2), (1, 0), (2, 0)])));
        assert!(c.rate[n][0] > 15.0, "{}", c.rate[n][0]);
        c.trees[1].w = 1000.0;
        c.trees[1].rtt = 0.1;
        c.rate[n][1] = 1.0 / 0.05;
        c.base_delay[n][1] = 0.01;
        let gain0 = c.counters.eg_stop_gain;
        assert!(extras_of(&c.tick(now).unwrap()).is_empty());
        assert_eq!(c.eg_at, Some(now));
        assert_eq!(c.counters.eg_stop_gain, gain0 + 1);
    }

    #[test]
    fn a_late_extra_can_itself_be_covered() {
        // Trees A (0), B (1) and C (2). First C is open and fast: 12 extras on C cover A's
        // 12 late originals. Receiver 2 gets 6 of them, then C's rate to it collapses too
        // and only B is open, fast to both receivers. Block 1 still needs 6 at receiver 2,
        // and every late original is covered: only an extra may be covered now.
        for eg_recover in [false, true] {
            let mut c = late_block_on_a(
                Params {
                    eg_recover,
                    ..params()
                },
                true,
            );
            c.trees[2].w = 1000.0;
            for d in [1, 2] {
                c.rate[d][2] = 1000.0;
                c.base_delay[d][2] = 0.05;
            }
            // B stays closed: a tree not window-limited cannot grow its window.
            c.trees[1].limited = false;
            let a = c.tick(101 * MS).unwrap();
            assert_eq!(c.window(1), 0.0);
            let first = extras_of(&a);
            assert_eq!(first.len(), 12, "{first:?}");
            assert!(first.iter().all(|&(k, b)| k == 2 && b == 1), "{first:?}");
            // Receiver 2 holds C's first 6 extras; the rest are late.
            c.on_report(
                102 * MS,
                &report(1, 2, 102 * MS, &[], &[(0, 32), (1, 0), (2, 12)]),
            );
            c.on_report(
                102 * MS,
                &report(2, 2, 102 * MS, &[], &[(0, 20), (1, 0), (2, 6)]),
            );
            // C's late extras 3.3 s apart (not A's 2 s: a tie between the two would leave
            // a single extra no gain).
            c.rate[2][0] = 0.5;
            c.rate[2][2] = 0.3;
            for k in [0, 2] {
                c.trees[k].w = 0.0;
                c.trees[k].limited = false;
            }
            c.trees[1].w = 1000.0;
            for d in [1, 2] {
                c.rate[d][1] = 1000.0;
                c.base_delay[d][1] = 0.05;
            }
            let cover_stops = c.counters.eg_stop_cover;
            let a = c.tick(103 * MS).unwrap();
            assert!(!c.writable(0) && !c.writable(2));
            let second = extras_of(&a);
            if !eg_recover {
                assert!(second.is_empty(), "{second:?}");
                assert_eq!(c.counters.eg_stop_cover, cover_stops + 1);
            } else {
                // Six extras on B, each covering one of C's six late extras.
                assert_eq!(second.len(), 6, "{second:?}");
                assert!(second.iter().all(|&(k, b)| k == 1 && b == 1), "{second:?}");
                let covered: Vec<(u32, u64)> = c
                    .syms
                    .iter()
                    .filter(|x| x.covered && x.extra)
                    .map(|x| (x.tree, x.seq))
                    .collect();
                assert_eq!(covered, (7..=12).map(|q| (2, q)).collect::<Vec<_>>());
            }
            assert!(c.extras() <= c.extra_limit);
        }
    }

    #[test]
    fn with_a_batch_a_stuck_extra_is_covered_only_with_its_whole_slot_late() {
        // Trees A (0), B (1) and C (2). First C is open and fast: 12 extras on C cover A's
        // late originals 21 to 32 in turn (C's j-th covers A's 20 + j). Then receiver 2
        // reports A through 28 and nothing of C, C's rate to it collapses, and only B is
        // open, fast to both. Block 1 needs 4 more there. Every original is covered, so
        // without eg_recover nothing may be sent. With it, the slots still late there are
        // those of A's 29 to 32: B's 4 extras cover C's 9 to 12. C's 1 to 8 are as late,
        // but their originals have arrived, and replacing them would gain nothing. With C
        // still at 50 symbols/s to receiver 2 instead, C's 1 to 4 complete the block there in
        // 108 ms: C's 9 to 12 (from 208 ms) are later than B's batch (52 ms) by more than
        // the RTT, but the receiver is not, and nothing is sent.
        for (eg_recover, c_rate) in [(false, 0.3), (true, 0.3), (true, 50.0)] {
            let mut c = late_block_on_a(
                Params {
                    eg_batch: true,
                    eg_recover,
                    eg_rate_hold: true,
                    ..params()
                },
                true,
            );
            c.trees[2].w = 1000.0;
            for d in [1, 2] {
                c.rate[d][2] = 1000.0;
                c.rate_eg[d][2] = 1000.0;
                c.base_delay[d][2] = 0.05;
            }
            c.trees[1].limited = false;
            for t in &mut c.trees {
                t.rtt = 0.1;
            }
            let first = extras_of(&c.tick(101 * MS).unwrap());
            assert_eq!(first.len(), 12, "{first:?}");
            assert!(first.iter().all(|&(k, b)| k == 2 && b == 1), "{first:?}");
            let slots: Vec<(u64, u64)> = c
                .syms
                .iter()
                .filter(|x| x.extra)
                .map(|x| (x.seq, c.syms[x.slot as usize].seq))
                .collect();
            assert_eq!(slots, (1..=12).map(|j| (j, 20 + j)).collect::<Vec<_>>());
            c.on_report(
                102 * MS,
                &report(1, 2, 102 * MS, &[], &[(0, 32), (1, 0), (2, 12)]),
            );
            c.on_report(
                102 * MS,
                &report(2, 2, 102 * MS, &[], &[(0, 28), (1, 0), (2, 0)]),
            );
            c.rate[2][0] = 0.5;
            c.rate_eg[2][0] = 0.5;
            c.rate[2][2] = c_rate;
            c.rate_eg[2][2] = c_rate;
            for k in [0, 2] {
                c.trees[k].w = 0.0;
                c.trees[k].limited = false;
            }
            c.trees[1].w = 1000.0;
            for d in [1, 2] {
                c.rate[d][1] = 1000.0;
                c.rate_eg[d][1] = 1000.0;
                c.base_delay[d][1] = 0.05;
            }
            let now = 103 * MS;
            if c_rate > 1.0 {
                for (seq, want) in [(4, 0.108), (9, 0.208)] {
                    let e = c.eta(now, 2, seq, 2, false);
                    assert!((e - want).abs() < 1e-9, "C's {seq}: {e}");
                }
            }
            let cover_stops = c.counters.eg_stop_cover;
            let second = extras_of(&c.tick(now).unwrap());
            if !eg_recover || c_rate > 1.0 {
                assert!(second.is_empty(), "{second:?}");
                assert!(c.counters.eg_stop_cover > cover_stops);
            } else {
                assert_eq!(second.len(), 4, "{second:?}");
                assert!(second.iter().all(|&(k, b)| k == 1 && b == 1), "{second:?}");
                let covered: Vec<(u32, u64)> = c
                    .syms
                    .iter()
                    .filter(|x| x.covered && x.extra)
                    .map(|x| (x.tree, x.seq))
                    .collect();
                assert_eq!(covered, (9..=12).map(|q| (2, q)).collect::<Vec<_>>());
                // each of B's extras joins the slot of the extra it covers
                let b_slots: Vec<u64> = c
                    .syms
                    .iter()
                    .filter(|x| x.extra && x.tree == 1)
                    .map(|x| c.syms[x.slot as usize].seq)
                    .collect();
                assert_eq!(b_slots, vec![29, 30, 31, 32]);
            }
            assert!(c.extras() <= c.extra_limit);
        }
    }

    /// e3 plus relay x (3): trees A [0,1] (0), B [0,2] (1), C [1,3] (2), D [4,5,6] (3).
    /// All 32 originals on A; only the sweep has happened.
    fn four_trees_late_on_a(p: Params) -> TbpController {
        let mut s = e3_relay();
        s.trees.push(vec![4, 5, 6]);
        let mut c = ctl(
            &s,
            Params { v: 64.0, ..p },
            TreeSet::Family,
            Workload::Object { source_symbols: 32 },
        );
        c.trees[0].w = 100.0;
        for k in 1..c.tree_count() {
            c.trees[k].w = 0.0;
        }
        assert_eq!(assigns(&c.tick(0).unwrap()).len(), 32);
        assert_eq!(c.extra_limit, 32);
        c
    }

    /// An end-game extra on tree k for `block` covering sym `cov`, as `schedule` does it.
    fn cover_with_extra(
        c: &mut TbpController,
        now: Nanos,
        k: usize,
        block: usize,
        cov: usize,
    ) -> usize {
        let mut out = Vec::new();
        let w = c.trees[k].w;
        c.trees[k].w = 1e9;
        c.assign(now, k, block, true, &mut out);
        c.trees[k].w = w;
        c.syms[cov].covered = true;
        let n = c.syms.len() - 1;
        c.syms[n].slot = c.syms[cov].slot;
        n
    }

    fn set_eg_rate(c: &mut TbpController, d: usize, k: usize, r: f64, delay: f64) {
        c.rate[d][k] = r;
        c.rate_eg[d][k] = r;
        if delay > 0.0 {
            c.base_delay[d][k] = delay;
        }
    }

    fn open_only(c: &mut TbpController, open: usize) {
        for (k, t) in c.trees.iter_mut().enumerate() {
            t.rtt = 0.1;
            t.limited = false;
            t.w = if k == open { 1000.0 } else { 0.0 };
        }
    }

    fn covered_extras(c: &TbpController) -> Vec<(u32, u64)> {
        c.syms
            .iter()
            .filter(|x| x.extra && x.covered)
            .map(|x| (x.tree, x.seq))
            .collect()
    }

    fn slot_params() -> Params {
        Params {
            eg_trees: 1,
            eg_batch: true,
            eg_recover: true,
            eg_rate_hold: true,
            ..params()
        }
    }

    #[test]
    fn with_a_batch_a_slot_is_late_only_where_all_its_copies_are() {
        // C's j-th extra covers A's 20 + j. Slot 29: receiver 1 holds C9 but not A29,
        // receiver 2 holds A29 but not C9. Both lack block 1 by 3; slots 30..32 have no copy
        // at either. D is the only open tree. Only C10..12 may be covered.
        let mut c = four_trees_late_on_a(slot_params());
        for j in 1..=12 {
            cover_with_extra(&mut c, 101 * MS, 2, 1, 19 + j);
        }
        c.on_report(
            102 * MS,
            &report(1, 1, 102 * MS, &[], &[(0, 20), (1, 0), (2, 9), (3, 0)]),
        );
        c.on_report(
            102 * MS,
            &report(2, 1, 102 * MS, &[], &[(0, 29), (1, 0), (2, 0), (3, 0)]),
        );
        for d in [1, 2] {
            set_eg_rate(&mut c, d, 0, 0.5, 0.0);
            set_eg_rate(&mut c, d, 2, 0.3, 0.0);
            set_eg_rate(&mut c, d, 3, 1000.0, 0.05);
        }
        open_only(&mut c, 3);
        let sent = extras_of(&c.tick(103 * MS).unwrap());
        let cov: Vec<(u32, u64)> = covered_extras(&c)
            .into_iter()
            .filter(|x| x.0 == 2)
            .collect();
        assert_eq!(sent.len(), 3, "{sent:?}");
        assert_eq!(cov, vec![(2, 10), (2, 11), (2, 12)]);
    }

    #[test]
    fn with_a_batch_a_slot_with_any_copy_received_is_not_covered_again() {
        // Chain A -> C -> B: C's j covers A's 20 + j, B's i covers C's 8 + i (slots 29..32).
        // Receiver 2 holds A through 20 and C through 9 (13 of block 1): slot 29's middle copy
        // C9 arrived. D open and fast. B1 (slot 29) must not be covered; B2..B4 may.
        let mut c = four_trees_late_on_a(slot_params());
        for j in 1..=12 {
            cover_with_extra(&mut c, 101 * MS, 2, 1, 19 + j);
        }
        for i in 1..=4 {
            cover_with_extra(&mut c, 101 * MS, 1, 1, 32 + 8 + i - 1);
        }
        c.on_report(
            102 * MS,
            &report(1, 1, 102 * MS, &[], &[(0, 32), (1, 4), (2, 12), (3, 0)]),
        );
        c.on_report(
            102 * MS,
            &report(2, 1, 102 * MS, &[], &[(0, 20), (1, 0), (2, 9), (3, 0)]),
        );
        set_eg_rate(&mut c, 2, 0, 0.5, 0.0);
        set_eg_rate(&mut c, 2, 2, 0.3, 0.0);
        set_eg_rate(&mut c, 2, 1, 0.3, 0.0);
        for d in [1, 2] {
            set_eg_rate(&mut c, d, 3, 1000.0, 0.05);
        }
        open_only(&mut c, 3);
        let sent = extras_of(&c.tick(103 * MS).unwrap());
        let cov: Vec<(u32, u64)> = covered_extras(&c)
            .into_iter()
            .filter(|x| x.0 == 1)
            .collect();
        assert_eq!(sent.len(), 3, "{sent:?}");
        assert_eq!(cov, vec![(1, 2), (1, 3), (1, 4)]);
    }

    #[test]
    fn with_a_batch_no_slot_is_covered_again_for_a_receiver_finishing_in_time() {
        // Receiver 2 holds A17..31 (15) and needs one more. Slot 32: A32 (2 s) and its extra
        // C1 (3.3 s), both stuck. B1 (covering A31, which arrived) is due in 51 ms. D, the
        // only open tree, delivers a fresh symbol in 50 ms: the block completes 1 ms sooner.
        // The receiver completes in 51 ms anyway, within the RTT of the batch: no slot is
        // late for it, and no extra is sent for 1 ms.
        for eg_recover in [false, true] {
            let mut c = four_trees_late_on_a(Params {
                eg_recover,
                ..slot_params()
            });
            cover_with_extra(&mut c, 101 * MS, 2, 1, 31);
            cover_with_extra(&mut c, 101 * MS, 1, 1, 30);
            c.on_report(
                102 * MS,
                &report(1, 1, 102 * MS, &[], &[(0, 32), (1, 1), (2, 1), (3, 0)]),
            );
            c.on_report(
                102 * MS,
                &report(2, 1, 102 * MS, &[], &[(0, 31), (1, 0), (2, 0), (3, 0)]),
            );
            let now = 103 * MS;
            set_eg_rate(&mut c, 2, 0, 0.5, 0.0);
            set_eg_rate(&mut c, 2, 2, 0.3, 0.0);
            set_eg_rate(&mut c, 2, 1, 1000.0, 0.053);
            for d in [1, 2] {
                set_eg_rate(&mut c, d, 3, 1000.0, 0.05);
            }
            open_only(&mut c, 3);
            let b1 = c.eta(now, 1, 1, 2, false);
            let fresh = c.eta(now, 3, 1, 2, true);
            assert!((b1 - 0.051).abs() < 1e-9, "{b1}");
            assert!((fresh - 0.05).abs() < 1e-9, "{fresh}");
            let sent = extras_of(&c.tick(now).unwrap());
            // receiver 2 completes the block with B1 in 51 ms: no slot is late for it
            assert!(sent.is_empty(), "eg_recover {eg_recover}: {sent:?}");
        }
    }

    #[test]
    fn with_a_batch_re_covers_credited_together_are_sent_together() {
        // Receiver 2 holds A17..30 (14 of 16). A31 and A32 are due in 152 and 304 ms; B1 to
        // B3 cover A30 to A32 and are due in 150, 300 and 450 ms. D, the only open tree,
        // delivers in 50 ms with a 100 ms RTT. The block completes in 152 ms; two fresh
        // symbols (re-covering B2 and B3, whose slots are late by more than the RTT) bring it
        // to 51 ms. After the first, the receiver's completion counting it is 150 ms, within
        // the RTT of the 51 ms batch: judged before this instant's extras (152 ms), the
        // second still goes, and the batch is not cut to its first, 2 ms, step.
        let mut c = four_trees_late_on_a(slot_params());
        for i in 0..3 {
            cover_with_extra(&mut c, 101 * MS, 1, 1, 29 + i);
        }
        c.on_report(
            102 * MS,
            &report(1, 1, 102 * MS, &[], &[(0, 32), (1, 3), (2, 0), (3, 0)]),
        );
        c.on_report(
            102 * MS,
            &report(2, 1, 102 * MS, &[], &[(0, 30), (1, 0), (2, 0), (3, 0)]),
        );
        let now = 102 * MS;
        set_eg_rate(&mut c, 2, 0, 1.0 / 0.152, 0.0);
        set_eg_rate(&mut c, 2, 1, 1.0 / 0.15, 0.0);
        for d in [1, 2] {
            set_eg_rate(&mut c, d, 3, 1000.0, 0.05);
        }
        open_only(&mut c, 3);
        for (k, seq, want) in [(0, 31, 0.152), (0, 32, 0.304), (1, 1, 0.15), (1, 3, 0.45)] {
            let e = c.eta(now, k, seq, 2, false);
            assert!((e - want).abs() < 1e-9, "{k}/{seq}: {e}");
        }
        let sent = extras_of(&c.tick(now).unwrap());
        assert_eq!(sent, vec![(3, 1); 2]);
        let cov: Vec<(u32, u64)> = covered_extras(&c)
            .into_iter()
            .filter(|x| x.0 == 1)
            .collect();
        assert_eq!(cov, vec![(1, 2), (1, 3)]);
    }

    #[test]
    fn with_a_batch_a_slot_late_by_exactly_the_rtt_is_not_covered_again() {
        // Receiver 2 holds A17..31 and needs one more: A32 is due in 1 s, the extra C9 that
        // covers it in 450 ms (C1 to C8 went to block 0, complete there). D delivers in
        // exactly 350 ms with a 100 ms RTT: C9 is late by the RTT to rounding (350 + 100 ms
        // falls just below 450), a tie, and is not covered again.
        let mut c = four_trees_late_on_a(slot_params());
        for j in 0..8 {
            cover_with_extra(&mut c, 101 * MS, 2, 0, j);
        }
        cover_with_extra(&mut c, 101 * MS, 2, 1, 31);
        let now = 103 * MS;
        c.on_report(
            now,
            &report(1, 1, now, &[], &[(0, 32), (1, 0), (2, 9), (3, 0)]),
        );
        c.on_report(
            now,
            &report(2, 1, now, &[], &[(0, 31), (1, 0), (2, 0), (3, 0)]),
        );
        set_eg_rate(&mut c, 2, 0, 1.0, 0.0);
        set_eg_rate(&mut c, 2, 2, 20.0, 0.01);
        for d in [1, 2] {
            set_eg_rate(&mut c, d, 3, 1000.0, 0.35);
        }
        open_only(&mut c, 3);
        assert_eq!(c.eta(now, 0, 32, 2, false), 1.0);
        assert_eq!(c.eta(now, 2, 9, 2, false), 0.45);
        assert_eq!(c.eta(now, 3, 1, 2, true), 0.35);
        let (by, rtt) = (c.eta(now, 3, 1, 2, true), c.trees[3].rtt);
        assert!(by + rtt < 0.45, "{}", by + rtt);
        let sent = extras_of(&c.tick(now).unwrap());
        assert!(sent.is_empty(), "{sent:?}");
    }

    /// n receivers: star A (0 -> every receiver), B through receiver 1, C through receiver 2.
    fn wide_star_bc(n: usize) -> TbpTopology {
        let mut edges: Vec<(usize, usize)> = (1..=n).map(|d| (0, d)).collect();
        edges.extend((2..=n).map(|d| (1, d)));
        edges.extend((1..=n).filter(|&d| d != 2).map(|d| (2, d)));
        let star: Vec<usize> = (0..n).collect();
        let b: Vec<usize> = std::iter::once(0).chain(n..2 * n - 1).collect();
        let c: Vec<usize> = std::iter::once(1).chain(2 * n - 1..3 * n - 2).collect();
        TbpTopology {
            nodes: n + 1,
            source: 0,
            receivers: (1..=n).collect(),
            edges,
            trees: vec![star, b, c],
        }
    }

    #[test]
    #[ignore]
    fn bench_slot_recovery_in_the_cover_stop_regime() {
        // 1024 receivers, 64 blocks on A; every receiver holds the first 32 blocks. The 512
        // originals of blocks 32..63 are each covered by an extra on B, due in ~120 ms; A is
        // stuck (0.5/s). C, the only open tree, delivers fresh symbols in 50 ms: every block
        // is worth a batch (orig - new > RTT) but no B extra is late by the RTT: a cover stop.
        // With EG_BENCH_STUCK=1, B is stuck too (0.5/s) and every slot is late: each call
        // scans the slots of the leading block and, with eg_recover, chooses an extra.
        let n: usize = std::env::var("EG_BENCH_N")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(1024);
        let straggle: f64 = std::env::var("EG_BENCH_STRAGGLE")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0.1);
        let stuck = std::env::var("EG_BENCH_STUCK").is_ok_and(|v| v == "1");
        let topo = wide_star_bc(n);
        for eg_recover in [false, true] {
            let mut c = ctl(
                &topo,
                Params {
                    v: 4096.0,
                    eg_trees: 4,
                    eg_batch: true,
                    eg_recover,
                    eg_rate_hold: true,
                    straggle_frac: straggle,
                    price_path: true,
                    ..params()
                },
                TreeSet::Family,
                Workload::Object {
                    source_symbols: 1024,
                },
            );
            c.trees[0].w = 4096.0;
            c.trees[1].w = 0.0;
            c.trees[2].w = 0.0;
            assert_eq!(assigns(&c.tick(0).unwrap()).len(), 1024);
            assert_eq!(c.extra_limit, 1024);
            for d in 1..=n {
                assert!(c.on_report(
                    100 * MS,
                    &report(d, 1, 100 * MS, &[], &[(0, 512), (1, 0), (2, 0)])
                ));
            }
            for id in 512..1024usize {
                cover_with_extra(&mut c, 101 * MS, 1, id / 16, id);
            }
            let now = 103 * MS;
            for d in 1..=n {
                set_eg_rate(&mut c, d, 0, 0.5, 0.0);
                set_eg_rate(&mut c, d, 1, if stuck { 0.5 } else { 1e5 }, 0.122);
                set_eg_rate(&mut c, d, 2, 1e4, 0.05);
            }
            for t in &mut c.trees {
                t.rtt = 0.1;
                t.limited = false;
            }
            c.trees[0].w = 0.0;
            c.trees[1].w = 0.0;
            c.trees[2].w = 4096.0;
            c.edge_q.iter_mut().for_each(|q| *q = 0);
            c.edge_fifo.iter_mut().for_each(|q| *q = 0);
            let t0 = std::time::Instant::now();
            let first = c.substitute_choice(now);
            let t_first = t0.elapsed();
            assert_eq!(first.is_some(), stuck && eg_recover, "{first:?}");
            let rx: usize = c.eg.iter().map(|e| e.rx.len()).max().unwrap_or(0);
            let reps = 5;
            let t1 = std::time::Instant::now();
            for _ in 0..reps {
                assert_eq!(c.substitute_choice(now).is_some(), stuck && eg_recover);
            }
            let per = t1.elapsed() / reps;
            // with a choice made, send it as the schedule does and time the next choice,
            // which recounts the block's receivers before this instant's extra
            let mut after_send = None;
            if let Some((b, k, id)) = first {
                let id = id.expect("eg_decode is off: an extra covers a symbol");
                let mut out = Vec::new();
                c.assign(now, k, b, true, &mut out);
                c.syms[id].covered = true;
                let n = c.syms.len() - 1;
                c.syms[n].slot = c.syms[id].slot;
                let t2 = std::time::Instant::now();
                let _ = c.substitute_choice(now);
                after_send = Some(t2.elapsed());
            }
            eprintln!(
                "bench n={n} straggle={straggle} stuck={stuck} eg_recover={eg_recover}: blocks {} rx/entry {rx} first call {:?} per later call {:?} after a send {:?} cover stops {}",
                c.eg.len(),
                t_first,
                per,
                after_send,
                c.counters.eg_stop_cover
            );
        }
    }

    #[test]
    fn with_a_batch_a_slot_needs_every_copy_late_by_the_rtt_at_one_late_receiver() {
        // Chains A -> C -> B: C's j-th extra covers A's 20 + j, B's i-th covers C's 8 + i
        // (slots of A's 29 to 32 hold three copies each). Between C's and B's extras a
        // requested repair F goes on C (a slot of its own). Receiver 2 holds A through 20 and
        // C through 8 (12 of block 1). There C runs at 8 symbols/s (C9 in 124 ms, C10 249 ms,
        // ..., F 624 ms), A and B are stuck, D (the only open tree) delivers in 50 ms with a
        // 100 ms RTT. Receiver 1 holds A through 28 and gets A's rest at once, but C and B
        // are stuck there. D's batch of three (with C9) completes the block in 124 ms, and
        // receiver 2 would otherwise wait 499 ms: B2, B3 and B4 are covered, each with every
        // copy later than 224 ms at receiver 2. B1 is not: its middle copy C9 is due within
        // the RTT there (late only at receiver 1, which completes at once anyway). F is not:
        // a requested repair starts no slot that may be covered again.
        let mut c = four_trees_late_on_a(slot_params());
        for j in 1..=12 {
            cover_with_extra(&mut c, 101 * MS, 2, 1, 19 + j);
        }
        let mut out = Vec::new();
        c.trees[2].w = 1e9;
        c.assign(101 * MS, 2, 1, true, &mut out);
        c.trees[2].w = 0.0;
        let forced = c.syms.len() - 1;
        assert_eq!(c.syms[forced].slot as usize, forced);
        for i in 1..=4 {
            cover_with_extra(&mut c, 101 * MS, 1, 1, 39 + i);
        }
        let b1 = forced + 1;
        assert_eq!(c.syms[c.syms[b1].slot as usize].seq, 29);
        c.on_report(
            102 * MS,
            &report(1, 1, 102 * MS, &[], &[(0, 28), (1, 0), (2, 0), (3, 0)]),
        );
        c.on_report(
            102 * MS,
            &report(2, 1, 102 * MS, &[], &[(0, 20), (1, 0), (2, 8), (3, 0)]),
        );
        set_eg_rate(&mut c, 1, 0, 1000.0, 0.0);
        set_eg_rate(&mut c, 2, 0, 0.5, 0.0);
        set_eg_rate(&mut c, 1, 2, 0.3, 0.0);
        set_eg_rate(&mut c, 2, 2, 8.0, 0.0);
        for d in [1, 2] {
            set_eg_rate(&mut c, d, 1, 0.3, 0.0);
            set_eg_rate(&mut c, d, 3, 1000.0, 0.05);
        }
        open_only(&mut c, 3);
        let now = 103 * MS;
        for (seq, want) in [(9, 0.124), (10, 0.249), (12, 0.499), (13, 0.624)] {
            let e = c.eta(now, 2, seq, 2, false);
            assert!((e - want).abs() < 1e-9, "C's {seq}: {e}");
        }
        assert!(c.eta(now, 2, 9, 1, false) > 1.0);
        assert!(c.eta(now, 0, 32, 1, false) < 0.01);
        let sent = extras_of(&c.tick(now).unwrap());
        assert_eq!(sent, vec![(3, 1); 3]);
        let cov: Vec<(u32, u64)> = covered_extras(&c)
            .into_iter()
            .filter(|x| x.0 == 1)
            .collect();
        assert_eq!(cov, vec![(1, 2), (1, 3), (1, 4)]);
        assert!(!c.syms[forced].covered);
    }

    #[test]
    fn stale_reports_are_ignored_and_completion_ends_the_session() {
        let mut c = ctl(
            &e3(),
            params(),
            TreeSet::Family,
            Workload::Object { source_symbols: 16 },
        );
        c.trees.iter_mut().for_each(|t| t.w = 100.0);
        c.tick(0).unwrap();
        assert_eq!(c.source_symbols_assigned(), 16);
        let all: Vec<(usize, u64)> = (0..3).map(|k| (k, c.assigned(k))).collect();
        let mut done = report(1, 5, MS, &[], &all);
        done.complete = true;
        assert!(c.on_report(MS, &done));
        assert!(!c.on_report(MS, &report(1, 4, MS, &[], &[])));
        assert_eq!(c.counters.reports_stale, 1);
        assert!(c.session_complete().is_none());
        let mut done2 = report(2, 1, 2 * MS, &[], &all);
        done2.complete = true;
        assert!(c.on_report(2 * MS, &done2));
        assert_eq!(c.session_complete(), Some(2 * MS));
        let a = c.tick(2 * MS).unwrap();
        assert_eq!(a, vec![Action::SessionComplete]);
        assert!(c.all_delivered());
        // Reports from the source itself or unknown nodes are rejected.
        assert!(!c.on_report(MS, &report(0, 9, MS, &[], &[])));
        assert!(!c.on_report(MS, &report(7, 9, MS, &[], &[])));
    }

    #[test]
    fn a_window_increase_is_paced_by_the_oldest_symbol_in_flight() {
        // Tree 0's symbols are assigned at 0 and none is reported delivered by 400 ms, with
        // no queue anywhere: with the age bound, the increase at 400 ms is paced by 0.4 s,
        // not by rtt_init (0.1 s).
        let mut grow = vec![];
        for rtt_age_bound in [false, true] {
            let p = Params {
                rtt_age_bound,
                ..params()
            };
            let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
            c.tick(0).unwrap();
            let w0 = c.window(0);
            c.set_local_queue(0, 0);
            c.set_local_queue(1, 0);
            let trees = [(0usize, 0u64), (1, 0), (2, 0)];
            c.on_report(400 * MS, &report(1, 1, 399 * MS, &[(2, 0)], &trees));
            c.on_report(400 * MS, &report(2, 1, 399 * MS, &[(3, 0)], &trees));
            c.tick(400 * MS).unwrap();
            grow.push(c.window(0) - w0);
        }
        assert!(grow[0] > 0.0, "{grow:?}");
        assert!((grow[1] / grow[0] - 0.1 / 0.4).abs() < 1e-9, "{grow:?}");
    }

    #[test]
    fn rtt_follows_the_newest_delivered_symbol() {
        let mut c = ctl(&e3(), params(), TreeSet::Family, Workload::Saturated);
        c.tick(0).unwrap();
        // Tree 0's four symbols assigned at 0, acknowledged by reports made at 40 ms
        // (node clocks) and received at 60 ms, window update at 60 ms: sample 60 ms.
        let trees = [(0usize, 4u64)];
        c.on_report(60 * MS, &report(1, 1, 40 * MS, &[], &trees));
        c.on_report(60 * MS, &report(2, 1, 40 * MS, &[], &trees));
        c.tick(60 * MS).unwrap();
        let want = 0.875 * 0.1 + 0.125 * 0.06;
        assert!((c.rtt_s(0) - want).abs() < 1e-12, "{}", c.rtt_s(0));
        // The base delay runs from assignment to the report's receipt, both on the
        // source's clock (the reference measures to the report's own time stamp, 40 ms).
        assert!((c.base_delay[1][0] - 0.06).abs() < 1e-12);
    }

    #[test]
    fn the_source_cap_blocks_a_tree() {
        let p = Params {
            fifo_cap_symbols: 2,
            ..params()
        };
        let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
        c.set_local_queue(0, 2);
        let a = c.tick(0).unwrap();
        // Trees A and B use s->r1, which is at the cap; only C gets symbols.
        assert!(assigns(&a).iter().all(|&(k, _)| k == 2));
        assert!(c.counters.source_blocked_passes > 0);
    }

    #[test]
    fn late_binding_counts_only_the_user_space_part_of_a_source_queue() {
        let p = Params {
            source_cap_symbols: 2,
            ..params()
        };
        let mut c = ctl(&e3(), p.clone(), TreeSet::Family, Workload::Saturated);
        assert!(c.late_binding());
        // s->r1 holds 1 frame in user space and 50 symbols of unsent kernel bytes
        c.set_local_queue_parts(0, 1, 50);
        assert_eq!(c.edge_queue(0), 51, "the price counts the whole queue");
        assert!(!c.source_full(0));
        let a = assigns(&c.tick(0).unwrap());
        let on = |e: usize| {
            a.iter()
                .filter(|&&(k, _)| c.first_hop(k as usize).contains(&e))
                .count()
        };
        // each assignment adds one frame in user space: one more fits on s->r1, two on s->r2
        assert!(on(0) <= 1 && on(1) <= 2 && !a.is_empty(), "{a:?}");
        assert!(c.source_full(1));
        // the static baselines keep the FIFO cap
        let s = Params {
            dispatch: TbpDispatch::StaticEqual,
            ..p
        };
        let c = ctl(&e3(), s, TreeSet::Family, Workload::Saturated);
        assert!(!c.late_binding());
    }

    #[test]
    fn the_path_price_is_the_costliest_source_to_receiver_path() {
        for path in [false, true] {
            let p = Params {
                price_path: path,
                ..params()
            };
            let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
            c.tick(0).unwrap();
            assert!(c.on_report(MS, &report(1, 1, MS, &[(2, 7)], &[])));
            assert!(c.on_report(MS, &report(2, 1, MS, &[(3, 0)], &[])));
            c.tick(2 * MS).unwrap();
            c.set_local_queue(0, 10);
            c.set_local_queue(1, 30);
            // A = {s->r1, s->r2}: paths 10 and 30. B = {s->r1, r1->r2}: 10 + 7.
            // C = {s->r2, r2->r1}: 30 + 0.
            let want = if path { [30, 17, 30] } else { [40, 17, 30] };
            for (k, &want) in want.iter().enumerate() {
                assert_eq!((c.price(k), c.price_direct(k)), (want, want), "{path} {k}");
            }
        }
    }

    #[test]
    fn eps_s_prefers_trees_with_fewer_source_edges() {
        // e3 with empty queues: A = {s->r1, s->r2} has two source edges, B and C one. The
        // oracle's depth term (eps_d per receiver and hop) favours A by one, so a charge of
        // 2 symbols per source edge (eps_s = 2 / V) makes B and C strictly cheaper (7
        // against 8).
        let p = Params {
            eps_s: 2.0 / 1024.0,
            ..params()
        };
        let mut c = ctl(&e3(), p, TreeSet::Generated, Workload::Saturated);
        c.tick(0).unwrap();
        assert!(c.tree_count() >= 2);
        assert_eq!(
            c.first_hop(0).len(),
            1,
            "the first tree uses one source edge"
        );
        assert_eq!(c.first_hop(1).len(), 1);
    }

    #[test]
    fn path_admission_prices_a_candidate_by_its_costliest_path() {
        // s = 0 -> r1 -> {r2, r3}: one spanning tree, two branches of queue 4 each. Its
        // edge sum (8) is above V = 6, its costliest path (4) below.
        let topo = TbpTopology {
            nodes: 4,
            source: 0,
            receivers: vec![1, 2, 3],
            edges: vec![(0, 1), (1, 2), (1, 3)],
            trees: vec![],
        };
        for path_admission in [false, true] {
            let p = Params {
                v: 6.0,
                price_path: true,
                path_admission,
                ..params()
            };
            let mut c = ctl(&topo, p, TreeSet::Generated, Workload::Saturated);
            c.edge_q[1] = 4;
            c.edge_q[2] = 4;
            c.pc_valid = false;
            c.tick(0).unwrap();
            assert_eq!(c.tree_count(), usize::from(path_admission));
        }
    }

    #[test]
    fn virtual_queues_keep_the_price_of_a_bound_symbol() {
        for virtual_queues in [false, true] {
            let p = Params {
                source_cap_symbols: 2,
                virtual_queues,
                ..params()
            };
            let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
            c.trees.iter_mut().for_each(|t| t.w = 10.0);
            let a = assigns(&c.tick(0).unwrap());
            // the symbols fill both source edges (cap 2); every tree keeps open room behind
            // a full edge
            assert!((3..=4).contains(&a.len()), "{a:?}");
            assert!(c.source_full(0) && c.source_full(1));
            if virtual_queues {
                // Each edge's trees had 20 symbols of room; binding moves a symbol from the
                // virtual to the real queue, so the edge's price stays 20.
                assert_eq!((c.source_queue(0), c.source_queue(1)), (20, 20));
                assert!(
                    c.trees.iter().all(|t| t.limited),
                    "blocked trees are limited"
                );
            } else {
                assert_eq!(c.source_queue(0), c.edge_queue(0));
                assert!(c.trees.iter().all(|t| !t.limited));
            }
        }
    }

    #[test]
    fn path_admission_looks_past_a_rejected_chain() {
        // e3 with source edges at 600 and cross edges at 500: the oracle (edge sum) ranks the
        // chains s->r1->r2 and s->r2->r1 (1100) below the star (1200), but their costliest
        // path (1100) is above V = 1024 while the star's (600) is below. The search charges
        // each rejected chain's path and finds the star.
        let p = Params {
            price_path: true,
            path_admission: true,
            ..params()
        };
        let mut c = ctl(&e3(), p, TreeSet::Generated, Workload::Saturated);
        c.set_local_queue(0, 600);
        c.set_local_queue(1, 600);
        assert!(c.on_report(MS, &report(1, 1, MS, &[(2, 500)], &[])));
        assert!(c.on_report(MS, &report(2, 1, MS, &[(3, 500)], &[])));
        c.tick(MS).unwrap();
        assert_eq!(c.tree_count(), 1, "{:?}", c.counters);
        assert_eq!(c.first_hop(0).len(), 2, "the star");
        assert!(c.counters.oracle_calls >= 3, "{:?}", c.counters);
    }

    #[test]
    fn the_shortest_path_oracle_finds_the_star_first() {
        // Same overlay and queues as above: the shortest-path tree reaches each receiver
        // on its cheapest path (600 each), so its first candidate is the star.
        let p = Params {
            price_path: true,
            path_admission: true,
            spt_oracle: true,
            ..params()
        };
        let mut c = ctl(&e3(), p, TreeSet::Generated, Workload::Saturated);
        c.set_local_queue(0, 600);
        c.set_local_queue(1, 600);
        assert!(c.on_report(MS, &report(1, 1, MS, &[(2, 500)], &[])));
        assert!(c.on_report(MS, &report(2, 1, MS, &[(3, 500)], &[])));
        c.tick(MS).unwrap();
        assert_eq!(c.tree_count(), 1, "{:?}", c.counters);
        assert_eq!(c.first_hop(0).len(), 2, "the star");
    }

    #[test]
    fn the_shortest_path_oracle_keeps_trees_shallow_where_the_edge_sum_builds_a_chain() {
        // A source with an edge to each of four receivers, and the chain 1->2->3->4. With
        // every source edge charged V/4, the least edge sum is the chain (one source edge);
        // every path of a tree crosses exactly one source edge, so the shortest-path tree
        // is the star.
        let edges = vec![(0, 1), (0, 2), (0, 3), (0, 4), (1, 2), (2, 3), (3, 4)];
        let topo = TbpTopology {
            nodes: 5,
            source: 0,
            receivers: vec![1, 2, 3, 4],
            edges,
            trees: vec![vec![0, 1, 2, 3]],
        };
        for spt_oracle in [false, true] {
            let p = Params {
                price_path: true,
                path_admission: true,
                eps_s: 0.25,
                spt_oracle,
                ..params()
            };
            let mut c = ctl(&topo, p, TreeSet::Generated, Workload::Saturated);
            c.tick(MS).unwrap();
            assert!(c.tree_count() >= 1, "{:?}", c.counters);
            let depth = c.tree_edges(0).len() - c.first_hop(0).len();
            if spt_oracle {
                assert_eq!((c.first_hop(0).len(), depth), (4, 0), "the star");
            } else {
                assert_eq!(c.first_hop(0).len(), 1, "the chain");
            }
        }
    }

    #[test]
    fn the_virtual_queue_counts_every_symbol_a_window_still_admits() {
        // W = 3.5 admits a fourth symbol (F-hat = 3 < 3.5), so the room is ceil(W) - F-hat.
        let p = Params {
            source_cap_symbols: 2,
            virtual_queues: true,
            ..params()
        };
        let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
        c.trees.iter_mut().for_each(|t| t.w = 3.5);
        let room: Vec<u64> = (0..3).map(|k| 4 - c.fhat(k)).collect();
        c.refresh_virtual_queues();
        assert_eq!((c.vq[0], c.vq[1]), (room[0] + room[1], room[0] + room[2]));
    }

    #[test]
    fn a_delay_price_charges_a_queue_on_a_slow_edge_more() {
        // e3 family: tree 1 reaches node 2 over 1->2 (edge 2), tree 2 reaches node 1 over
        // 2->1 (edge 3). Both edges hold 50 symbols; edge 2 delivers 100 symbols/s, edge 3
        // 1000, the source edges 2000 each (median 2000): edge 2 is priced 16x (the cap),
        // edge 3 2x.
        for price_delay in [false, true] {
            let p = Params {
                price_path: true,
                price_delay,
                ..params()
            };
            let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
            c.tick(0).unwrap();
            c.set_local_queue(0, 0);
            c.set_local_queue(1, 0);
            assert!(c.on_report(MS, &report(1, 1, MS, &[(2, 50)], &[])));
            assert!(c.on_report(MS, &report(2, 1, MS, &[(3, 50)], &[])));
            // receipt rates [node][tree]
            c.rate[1] = vec![1000.0, 1000.0, 1000.0];
            c.rate[2] = vec![1000.0, 100.0, 1000.0];
            // two seconds on: every tree's rate estimates have warmed up
            c.clock = 2_000 * MS;
            c.delay_valid = false;
            c.pc_valid = false;
            c.refresh_price_cache();
            let (p1, p2) = (c.price(1), c.price(2));
            assert_eq!((p1, p2), (c.price_direct(1), c.price_direct(2)));
            if price_delay {
                assert_eq!((p1, p2), (800, 100));
            } else {
                assert_eq!((p1, p2), (50, 50));
            }
            // Tree 1 just reactivated: its rate on edge 2 is warming up, so edge 2 is priced
            // at its symbols, not 16x.
            let rtt = c.trees[1].rtt.max(0.05);
            c.trees[1].warm_until = c.clock + ticks(DELAY_WARM_RTTS * rtt);
            c.pc_valid = false;
            c.delay_valid = false;
            c.refresh_price_cache();
            let (p1, p2) = (c.price(1), c.price(2));
            assert_eq!((p1, p2), (c.price_direct(1), c.price_direct(2)));
            if price_delay {
                assert_eq!((p1, p2), (50, 100));
                // the scale is recomputed when tree 1 stops warming up
                assert_eq!(c.delay_until, c.trees[1].warm_until);
            } else {
                assert_eq!((p1, p2), (50, 50));
            }
        }
    }

    /// Source 0 and receivers 1-4; one tree 0->1 (e0), 1->2 (e1), 1->3 (e2), 3->4 (e3).
    fn fork4() -> TbpTopology {
        TbpTopology {
            nodes: 5,
            source: 0,
            receivers: vec![1, 2, 3, 4],
            edges: vec![(0, 1), (1, 2), (1, 3), (3, 4)],
            trees: vec![vec![0, 1, 2, 3]],
        }
    }

    #[test]
    fn a_straggler_tolerant_price_skips_the_costliest_receiver() {
        // Path costs: r1 0, r2 100 (behind e1), r3 10, r4 15. The path price is the
        // largest (100); with one receiver allowed behind (m = 1) it is the second (15).
        for (frac, want) in [(0.0, 100), (0.25, 15)] {
            let p = Params {
                price_path: true,
                straggle_frac: frac,
                ..params()
            };
            let mut c = ctl(&fork4(), p, TreeSet::Family, Workload::Saturated);
            c.tick(0).unwrap();
            c.set_local_queue(0, 0);
            assert!(c.on_report(MS, &report(1, 1, MS, &[(1, 100), (2, 10)], &[])));
            assert!(c.on_report(MS, &report(3, 1, MS, &[(3, 5)], &[])));
            c.refresh_price_cache();
            assert_eq!(c.price(0), want);
            assert_eq!(c.price_direct(0), want);
            // the source queue counts on every path
            c.set_local_queue(0, 3);
            assert_eq!(c.price(0), want + 3);
            assert_eq!(c.price_direct(0), want + 3);
        }
    }

    #[test]
    fn a_straggler_tolerant_window_counts_from_the_second_slowest() {
        // Receiver 2 has nothing of tree 0, the others have every symbol assigned. With
        // m = 1 the window counts in flight from the second slowest, so the tree may send;
        // the slowest still decides what is known delivered.
        for frac in [0.0, 0.25] {
            let p = Params {
                straggle_frac: frac,
                price_path: true,
                ..params()
            };
            let mut c = ctl(&fork4(), p, TreeSet::Family, Workload::Saturated);
            c.tick(0).unwrap();
            let sent = c.assigned(0);
            assert!(sent > 0);
            for (u, got) in [(1, sent), (2, 0), (3, sent), (4, sent)] {
                assert!(c.on_report(MS, &report(u, 1, MS, &[], &[(0, got)])));
            }
            c.tick(MS).unwrap();
            assert_eq!(c.dhat(0), 0);
            assert!(!c.all_delivered());
            if frac > 0.0 {
                assert_eq!(c.gate(0), sent);
                assert_eq!(c.fhat(0), c.assigned(0) - sent);
            } else {
                assert_eq!(c.gate(0), 0);
                assert_eq!(c.fhat(0), c.assigned(0));
            }
            assert_eq!(c.fhat_min(0), c.assigned(0));
        }
    }

    #[test]
    fn the_lag_bound_stops_a_tree_its_slowest_receiver_lags() {
        // As above (receiver 2 has nothing of tree 0, the others all of it, m = 1), with the
        // window set so the gated count is below it and the slowest's is between W and 2W.
        for lag in [0.0, 1.0, 2.0] {
            let p = Params {
                straggle_frac: 0.25,
                straggle_lag: lag,
                price_path: true,
                ..params()
            };
            let mut c = ctl(&fork4(), p, TreeSet::Family, Workload::Saturated);
            c.tick(0).unwrap();
            let sent = c.assigned(0);
            assert!(sent > 2);
            for (u, got) in [(1, sent), (2, 0), (3, sent), (4, sent)] {
                assert!(c.on_report(MS, &report(u, 1, MS, &[], &[(0, got)])));
            }
            c.refresh_gate(0, f64::INFINITY);
            assert_eq!((c.fhat(0), c.fhat_min(0)), (0, sent));
            let w = (sent as f64 * 0.75).ceil();
            c.trees[0].w = w;
            c.trees[0].limited = false;
            // off: room is the window; 1: none (the slowest's count is above W); 2: up to 2W
            let room = if lag == 0.0 {
                w as u64
            } else if lag == 1.0 {
                0
            } else {
                (2.0 * w) as u64 - sent
            };
            assert_eq!(c.room(0), room, "lag {lag}");
            assert_eq!(c.writable(0), room > 0, "lag {lag}");
            // what schedule sends, and a tree the bound stops is not window-limited
            let before = c.assigned(0);
            let mut out = vec![];
            c.schedule(2 * MS, &mut out);
            let took = c.assigned(0) - before;
            assert_eq!(took, room, "lag {lag}");
            assert_eq!(c.trees[0].limited, took as f64 >= w - 1.0, "lag {lag}");
            if lag == 1.0 {
                assert!(!c.trees[0].limited);
            }
        }
        let p = Params {
            straggle_lag: 1.0,
            price_path: true,
            ..params()
        };
        assert!(p.validate().is_err(), "the bound needs straggle_frac");
    }

    #[test]
    fn a_tree_with_symbols_in_flight_to_a_straggler_is_not_retired() {
        // m = 1: receiver 2 lacks every symbol of tree 0, the others have them all, and the
        // window is closed. The gated F-hat is 0, but the slot could not be reused, so the
        // tree must not retire as idle.
        let p = Params {
            straggle_frac: 0.25,
            price_path: true,
            idle_s: 0.001,
            end_game: false,
            ..params()
        };
        let w = Workload::Object { source_symbols: 4 };
        let mut c = ctl(&fork4(), p, TreeSet::Seeded, w);
        c.tick(0).unwrap();
        let sent = c.assigned(0);
        assert_eq!(sent, 4);
        for (u, got) in [(1, sent), (2, 0), (3, sent), (4, sent)] {
            assert!(c.on_report(MS, &report(u, 1, MS, &[], &[(0, got)])));
        }
        c.trees[0].w = 0.5;
        for step in 1..=20 {
            c.tick(MS + step * MS).unwrap();
            c.trees[0].w = 0.5;
        }
        assert_eq!(c.fhat(0), 0);
        assert!(c.fhat_min(0) > 0);
        assert!(c.trees[0].active);
        assert_eq!(c.counters.retirements, 0);
    }

    /// Receiver 2's delivery delay on tree 0 in the catch tests (a rate sample exists).
    const CATCH_DELAY: f64 = 0.002;

    /// fork4 with m = 1 and `straggle_catch`, an object of `total` symbols: the first tick
    /// sends, then receiver 2 reports nothing of tree 0 and the others everything. Receiver
    /// 2 counts as sampled (delay CATCH_DELAY). The clock of the horizon is moved to 0 with
    /// nothing assigned, so H = (total - a) x t / a.
    fn catch_fork4(total: u64, catch: bool) -> (TbpController, u64) {
        let p = Params {
            straggle_frac: 0.25,
            straggle_catch: catch,
            price_path: true,
            end_game: false,
            ..params()
        };
        let w = Workload::Object {
            source_symbols: total,
        };
        let mut c = ctl(&fork4(), p, TreeSet::Family, w);
        c.tick(0).unwrap();
        let sent = c.assigned(0);
        assert!(sent > 0 && sent < total);
        for (u, got) in [(1, sent), (2, 0), (3, sent), (4, sent)] {
            assert!(c.on_report(MS, &report(u, 1, MS, &[], &[(0, got)])));
        }
        c.base_delay[2][0] = CATCH_DELAY;
        c.src_first = Some((0, 0));
        (c, sent)
    }

    /// The rate at which receiver 2 drains `sent` symbols in `ratio` x (h + its delay).
    fn catch_rate(sent: u64, h: f64, ratio: f64) -> f64 {
        ratio * sent as f64 / (h + CATCH_DELAY)
    }

    #[test]
    fn the_catch_horizon_is_the_originals_left_at_their_average_rate() {
        // the clock starts at the first delivery, with the originals assigned by then
        let p = Params {
            straggle_frac: 0.25,
            straggle_catch: true,
            price_path: true,
            ..params()
        };
        let w = Workload::Object {
            source_symbols: 1000,
        };
        let mut c = ctl(&fork4(), p, TreeSet::Family, w);
        c.tick(0).unwrap();
        let sent = c.assigned(0);
        assert_eq!(c.src_first, None);
        assert_eq!(c.catch_horizon(MS), f64::INFINITY);
        assert!(c.on_report(MS, &report(3, 1, MS, &[], &[(0, 0)])));
        assert_eq!(c.src_first, None, "no delivery yet");
        assert!(c.on_report(2 * MS, &report(3, 2, 2 * MS, &[], &[(0, 1)])));
        assert_eq!(c.src_first, Some((2 * MS, sent)));
        assert_eq!(
            c.catch_horizon(3 * MS),
            f64::INFINITY,
            "nothing assigned since"
        );
        // H = (total - a) x t / (a - a0)
        let (mut c, sent) = catch_fork4(1000, true);
        let t = 10 * MS;
        let h = (1000 - sent) as f64 * secs(t) / sent as f64;
        assert!((c.catch_horizon(t) - h).abs() < 1e-12);
        c.src_first = Some((0, sent));
        assert_eq!(c.catch_horizon(t), f64::INFINITY);
        c.src_first = Some((0, 0));
        assert_eq!(c.catch_horizon(0), f64::INFINITY);
        // every original assigned: no original can join a backlog, nothing is held
        c.next_source = 1000;
        assert_eq!(c.catch_horizon(t), f64::INFINITY);
        // no object: no end
        let p = Params {
            straggle_frac: 0.25,
            straggle_catch: true,
            price_path: true,
            ..params()
        };
        let mut c = ctl(&fork4(), p, TreeSet::Family, Workload::Saturated);
        c.tick(0).unwrap();
        for u in 1..=4 {
            assert!(c.on_report(MS, &report(u, 1, MS, &[], &[(0, 1)])));
        }
        c.tick(2 * MS).unwrap();
        assert_eq!(c.catch_horizon(2 * MS), f64::INFINITY);
        assert!(
            Params {
                straggle_catch: true,
                price_path: true,
                ..params()
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn a_receiver_that_cannot_catch_up_in_time_is_not_left_behind() {
        // Receiver 2 lacks all `sent` symbols of tree 0. At rate r it has them in
        // sent / r; the bulk ends in H, plus its delivery delay. Sooner: it may be left
        // behind (the window counts from the second slowest), later: from it.
        let t = 10 * MS;
        for (catch, ratio, held) in [
            (false, 0.5, false),
            (true, 2.0, false),
            (true, 1.01, false),
            (true, 0.99, true),
            (true, 0.5, true),
            (true, 0.0, true),
        ] {
            let (mut c, sent) = catch_fork4(1000, catch);
            let h = c.catch_horizon(t);
            c.rate[2][0] = catch_rate(sent, h, ratio);
            let before = c.counters.clone();
            c.refresh_gate(0, c.gate_horizon(t));
            assert_eq!(c.gate(0), if held { 0 } else { sent }, "{catch} {ratio}");
            assert_eq!(c.fhat(0), if held { sent } else { 0 });
            assert_eq!(c.held(0, 2), held);
            assert_eq!(c.catch_count[0], usize::from(held));
            // receivers with nothing in flight are never held
            assert!(!c.held(0, 1) && !c.held(0, 3) && !c.held(0, 4));
            if catch {
                let n = u64::from(held);
                assert_eq!(c.counters.catch_refreshes, before.catch_refreshes + 1);
                assert_eq!(c.counters.catch_held, before.catch_held + n);
                assert_eq!(c.counters.catch_trees_held, before.catch_trees_held + n);
            }
            // once every original is assigned, nothing is held
            c.next_source = 1000;
            c.refresh_gate(0, c.gate_horizon(t));
            assert_eq!(c.gate(0), sent);
            assert_eq!(c.catch_count[0], 0);
        }
    }

    #[test]
    fn only_a_sampled_incomplete_receiver_with_more_than_its_pipeline_is_held() {
        let t = 10 * MS;
        // with no delivery on the tree yet (no rate sample), a receiver is not held
        let (mut c, sent) = catch_fork4(1000, true);
        c.base_delay[2][0] = f64::INFINITY;
        c.rate[2][0] = 0.0;
        c.refresh_gate(0, c.catch_horizon(t));
        assert!(!c.held(0, 2));
        assert_eq!(c.gate(0), sent);
        // a receiver that reported completion is not held
        let (mut c, sent) = catch_fork4(1000, true);
        let mut r = report(2, 2, 2 * MS, &[], &[(0, 0)]);
        r.complete = true;
        assert!(c.on_report(2 * MS, &r));
        c.rate[2][0] = 0.0;
        c.refresh_gate(0, c.catch_horizon(t));
        assert!(!c.held(0, 2));
        assert_eq!(c.gate(0), sent);
        // at the bulk's end (H = 1/999 s), a receiver whose only backlog is what is in flight
        // over its delivery delay (up to 5 symbols at 1000/s, delay 4 ms) is not held; 6
        // behind, it is
        let p = Params {
            straggle_frac: 0.25,
            straggle_catch: true,
            price_path: true,
            end_game: false,
            ..params()
        };
        let w = Workload::Object {
            source_symbols: 1000,
        };
        let mut c = ctl(&fork4(), p, TreeSet::Family, w);
        c.trees[0].w = 16.0;
        c.tick(0).unwrap();
        let sent = c.assigned(0);
        assert!(sent >= 6, "{sent}");
        c.src_first = Some((0, 0));
        c.next_source = 999;
        let h = c.catch_horizon(1000 * MS);
        assert!((h - 1.0 / 999.0).abs() < 1e-12);
        for (behind, held) in [(6, true), (5, false), (4, false)] {
            for u in 1..=4 {
                assert!(c.report_r[u][0] <= sent - behind, "reports never decrease");
                c.report_r[u][0] = sent - behind;
                c.base_delay[u][0] = 0.004;
                c.rate[u][0] = 1000.0;
            }
            c.refresh_gate(0, h);
            assert_eq!(c.catch_count[0], if held { 4 } else { 0 }, "{behind}");
        }
    }

    #[test]
    fn holds_are_released_at_the_sweep_before_the_end_game() {
        // Receiver 2 is held at the start of the tick that assigns the last originals: the
        // sweep releases it in that same tick, so the first end-game choices see the
        // quantile gate.
        for catch in [false, true] {
            let (_, first) = catch_fork4(1000, catch);
            let total = first + 3;
            let (mut c, sent) = catch_fork4(total, catch);
            assert_eq!(sent, first);
            c.rate[2][0] = 0.0;
            c.trees[0].w = 1000.0;
            c.set_local_queue(0, 0);
            c.tick(10 * MS).unwrap();
            assert_eq!(c.next_source, total, "the last originals went out");
            assert!(c.sweep.is_some());
            assert_eq!(c.catch_count[0], 0);
            assert_eq!(c.gate(0), sent);
            if catch {
                // it was held at the tick's start
                assert_eq!(c.counters.catch_trees_held, 1);
            }
        }
    }

    /// e3 with every symbol on tree 0, receiver 2 holding 50 of them at 100 ms, then a report
    /// every 5 ms for 500 ms showing one more symbol per 100 ms; the held rate at receiver 2
    /// starts at 1000/s and the tree's RTT at `rtt`. Returns (rate_eg, rate) there after
    /// every report.
    fn slowed_tree_rates(cap: f64, rtt: f64) -> Vec<(f64, f64)> {
        let mut c = ctl(
            &e3(),
            Params {
                eg_rate_hold: true,
                eg_rate_tau_s: cap,
                ..params()
            },
            TreeSet::Family,
            Workload::Object {
                source_symbols: 400,
            },
        );
        c.trees[0].w = 1000.0;
        c.trees[1].w = 0.0;
        c.trees[2].w = 0.0;
        assert!(assigns(&c.tick(0).unwrap()).len() >= 300);
        let t0 = 100 * MS;
        assert!(c.on_report(t0, &report(2, 1, t0, &[], &[(0, 50)])));
        c.rate_eg[2][0] = 1000.0;
        c.rate[2][0] = 1000.0;
        let mut out = vec![];
        for i in 1..=100u64 {
            let t = t0 + i * 5 * MS;
            c.trees[0].rtt = rtt;
            assert!(c.on_report(t, &report(2, i + 1, t, &[], &[(0, 50 + i / 20)])));
            out.push((c.rate_eg[2][0], c.rate[2][0]));
        }
        out
    }

    #[test]
    fn with_eg_rate_tau_the_held_rate_follows_a_slowdown_within_the_cap() {
        // A tree queued behind a slowed link: its RTT is seconds and receiver 2 now gets 10
        // symbols/s. Averaged over the RTT, the held rate is still most of its old 1000/s
        // after 0.5 s, so eta expects the next 10 symbols in 1/100 s; capped at 0.1 s it
        // has come down near 10/s, and eta expects them over about a second. The bulk
        // phase's EWMA is not affected.
        let slow = slowed_tree_rates(0.0, 3.0);
        let capped = slowed_tree_rates(0.1, 3.0);
        // tau 0.1 s in the decay and in the growth: 95 ms of quiet decay, then one symbol
        // in 5 ms
        let first = 1000.0 * (-0.95f64).exp() * (-0.05f64).exp() + 200.0 * (1.0 - (-0.05f64).exp());
        assert!(
            (capped[19].0 - first).abs() < 1e-6,
            "{} vs {first}",
            capped[19].0
        );
        let (eg_slow, ewma_slow) = *slow.last().unwrap();
        let (eg_capped, ewma_capped) = *capped.last().unwrap();
        assert!(eg_slow > 500.0, "{eg_slow}");
        assert!(eg_capped < 50.0, "{eg_capped}");
        for (a, b) in slow.iter().zip(&capped) {
            assert_eq!(a.1.to_bits(), b.1.to_bits());
        }
        assert_eq!(ewma_slow.to_bits(), ewma_capped.to_bits());
    }

    #[test]
    fn with_eg_rate_tau_reports_drained_together_decay_only_for_the_overdue_time() {
        // Receiver 2 holds 50 symbols at 100 ms (the 51st, assigned at 0, is due then: base
        // delay 0.1 s). 40 unchanged reports, sent 5 ms apart by the receiver, all reach the
        // source at 105 ms. Each brings 5 ms of receiver time, but the 51st has been overdue
        // for only 5 ms: the held rate decays by 5 ms over tau, not 200 ms.
        let mut c = ctl(
            &e3(),
            Params {
                eg_rate_hold: true,
                eg_rate_tau_s: 0.1,
                ..params()
            },
            TreeSet::Family,
            Workload::Object {
                source_symbols: 400,
            },
        );
        c.trees[0].w = 1000.0;
        c.trees[1].w = 0.0;
        c.trees[2].w = 0.0;
        assert!(assigns(&c.tick(0).unwrap()).len() >= 300);
        let t0 = 100 * MS;
        assert!(c.on_report(t0, &report(2, 1, t0, &[], &[(0, 50)])));
        assert_eq!(c.base_delay[2][0], 0.1);
        c.rate_eg[2][0] = 1000.0;
        for i in 1..=40u64 {
            c.trees[0].rtt = 1.0;
            assert!(c.on_report(
                t0 + 5 * MS,
                &report(2, i + 1, t0 + i * 5 * MS, &[], &[(0, 50)])
            ));
        }
        let want = 1000.0 * (-0.05f64).exp();
        assert!(
            (c.rate_eg[2][0] - want).abs() < 1e-6,
            "{} vs {want}",
            c.rate_eg[2][0]
        );
        // a symbol received resets the charge: later quiet time counts again
        let t1 = t0 + 300 * MS;
        assert!(c.on_report(t1, &report(2, 42, t0 + 205 * MS, &[], &[(0, 51)])));
        assert_eq!(c.eg_quiet[2][0], 0.0);
        assert!(c.on_report(t1 + 5 * MS, &report(2, 43, t0 + 210 * MS, &[], &[(0, 51)])));
        assert!(c.eg_quiet[2][0] > 0.0);
        // so does one in a report that took no time on the receiver's clock
        assert!(c.on_report(t1 + 6 * MS, &report(2, 44, t0 + 210 * MS, &[], &[(0, 52)])));
        assert_eq!(c.eg_quiet[2][0], 0.0);
    }

    #[test]
    fn on_regular_reports_an_eg_rate_tau_above_the_rtt_changes_nothing_beyond_rounding() {
        // With the cap on, the quiet time is also bounded by the overdue time, which on
        // reports that arrive as sent binds only by rounding (it differs from dt in the
        // last bits). Reports drained together are the case it is for (test above).
        let off = slowed_tree_rates(0.0, 0.08);
        let cap = slowed_tree_rates(0.25, 0.08);
        for (a, b) in off.iter().zip(&cap) {
            assert!(
                (a.0 - b.0).abs() <= 1e-9 * a.0.abs().max(1.0),
                "{a:?} {b:?}"
            );
            assert_eq!(a.1.to_bits(), b.1.to_bits());
        }
        // and the rate does come down within the RTT there
        assert!(off.last().unwrap().0 < 50.0, "{:?}", off.last());
    }

    #[test]
    fn eg_rate_tau_needs_eg_rate_hold_and_a_nonnegative_value() {
        let hold = Params {
            eg_rate_hold: true,
            eg_rate_tau_s: 0.25,
            ..params()
        };
        assert!(hold.validate().is_ok());
        let without = Params {
            eg_rate_hold: false,
            ..hold.clone()
        };
        assert!(without.validate().unwrap_err().contains("eg_rate_hold"));
        for bad in [-0.1, f64::NAN, f64::INFINITY] {
            let p = Params {
                eg_rate_tau_s: bad,
                ..hold.clone()
            };
            assert!(p.validate().is_err(), "{bad}");
        }
        let catch = Params {
            price_path: true,
            straggle_frac: 0.1,
            straggle_catch: true,
            ..hold.clone()
        };
        assert!(catch.validate().unwrap_err().contains("straggle_catch"));
        assert!(
            Params {
                eg_rate_tau_s: 0.0,
                ..catch
            }
            .validate()
            .is_ok()
        );
    }

    #[test]
    fn with_eg_rate_tau_the_end_game_repairs_around_a_tree_that_has_slowed() {
        // Tree 0 (s->1, s->2) carries all 48 originals. Receiver 1 has them all; receiver 2
        // held 20 at 100 ms, at a held rate of 1000/s, and since then one more arrives per
        // 100 ms (s->2 has slowed; tree 0's RTT is 3 s). Tree 1 reaches 2 through 1->2, fast
        // and idle. Averaged over the RTT, the held rate still expects the remaining 26 within
        // about 30 ms, below an extra's arrival: no extra. With the cap it expects them over
        // seconds, and the end game repairs on tree 1.
        for (cap, want) in [(0.0, false), (0.1, true)] {
            let mut c = ctl(
                &e3(),
                Params {
                    v: 64.0,
                    eg_trees: 4,
                    eg_rate_hold: true,
                    eg_batch: true,
                    eg_rate_tau_s: cap,
                    ..params()
                },
                TreeSet::Family,
                Workload::Object { source_symbols: 48 },
            );
            c.trees[0].w = 100.0;
            c.trees[1].w = 0.0;
            c.trees[2].w = 0.0;
            assert_eq!(assigns(&c.tick(0).unwrap()).len(), 48);
            let t0 = 100 * MS;
            assert!(c.on_report(t0, &report(1, 1, t0, &[], &[(0, 48)])));
            assert!(c.on_report(t0, &report(2, 1, t0, &[], &[(0, 20)])));
            c.rate_eg[2][0] = 1000.0;
            let mut t = t0;
            for i in 1..=50u64 {
                t = t0 + i * 5 * MS;
                c.trees[0].rtt = 3.0;
                assert!(c.on_report(t, &report(2, i + 1, t, &[], &[(0, 20 + i / 20)])));
            }
            c.trees[1].w = 1000.0;
            c.trees[1].rtt = 0.1;
            for d in [1, 2] {
                c.rate[d][1] = 1000.0;
                c.rate_eg[d][1] = 1000.0;
                c.base_delay[d][1] = 0.05;
            }
            let extras = extras_of(&c.tick(t + MS).unwrap());
            assert_eq!(
                !extras.is_empty(),
                want,
                "cap {cap}: {extras:?}, rate {}",
                c.rate_eg[2][0]
            );
            assert!(extras.iter().all(|&(k, _)| k == 1), "{extras:?}");
        }
    }

    #[test]
    fn with_eg_rate_hold_the_held_rate_decides() {
        // the rate held over idle spells (rate_eg), not the decaying EWMA, judges a hold
        let t = 10 * MS;
        for (ratio, held) in [(2.0, false), (0.5, true)] {
            let (mut c, sent) = catch_fork4(1000, true);
            c.p.eg_rate_hold = true;
            let h = c.catch_horizon(t);
            c.rate[2][0] = if held { 1e9 } else { 0.0 };
            c.rate_eg[2][0] = catch_rate(sent, h, ratio);
            c.refresh_gate(0, h);
            assert_eq!(c.held(0, 2), held);
        }
    }

    #[test]
    fn a_gate_falling_back_to_a_held_receiver_does_not_grow_the_window() {
        // Receiver 2 lacks tree 0's symbols: first able to catch up (gate at the others'
        // count), then held (gate back at 0). Growth counts only progress past the
        // earlier mark, so the window takes no jump from the gate moving back and forth
        // (an unsigned difference across the fall would wrap and drive it to w_max); only
        // the price steer moves it.
        let t = 10 * MS;
        let (mut c, sent) = catch_fork4(1000, true);
        let h = c.catch_horizon(t);
        c.rate[2][0] = catch_rate(sent, h, 2.0);
        c.refresh_gate(0, h);
        c.update_windows(t);
        assert_eq!((c.gate(0), c.trees[0].update_d), (sent, sent));
        let mut w = c.trees[0].w;
        for (step, (ratio, got)) in [(0.0, 0), (0.0, sent / 2), (2.0, sent / 2), (0.0, sent)]
            .into_iter()
            .enumerate()
        {
            let now = t + (step as u64 + 1) * MS;
            assert!(c.on_report(now, &report(2, step as u64 + 2, now, &[], &[(0, got)])));
            c.rate[2][0] = catch_rate(sent, h, ratio);
            c.refresh_gate(0, h);
            c.trees[0].limited = true;
            c.update_windows(now);
            assert_eq!(c.trees[0].update_d, sent, "step {step}");
            let steer = c.p.gamma * (c.v_eff() - c.price(0) as f64) * secs(MS) / c.trees[0].rtt;
            assert!(
                c.trees[0].w <= w + steer.max(0.0) + 1e-9,
                "step {step}: {}",
                c.trees[0].w
            );
            w = c.trees[0].w;
        }
    }

    #[test]
    fn a_held_receiver_path_counts_in_the_price() {
        // As in the straggler-tolerant price test: path costs r1 0, r2 100 (behind e1),
        // r3 10, r4 15, so with m = 1 the price is 15; receiver 2 also lacks tree 0's
        // symbols. Held, its path counts (100); able to catch up, it does not.
        let t = 10 * MS;
        for (ratio, want) in [(2.0, 15), (0.5, 100)] {
            let (mut c, sent) = catch_fork4(1000, true);
            c.set_local_queue(0, 0);
            assert!(c.on_report(2 * MS, &report(1, 2, 2 * MS, &[(1, 100), (2, 10)], &[])));
            assert!(c.on_report(2 * MS, &report(3, 2, 2 * MS, &[(3, 5)], &[])));
            let h = c.catch_horizon(t);
            c.rate[2][0] = catch_rate(sent, h, ratio);
            c.refresh_gate(0, h);
            c.refresh_price_cache();
            assert_eq!(c.price(0), want, "ratio {ratio}");
            assert_eq!(c.price_direct(0), want);
            assert_eq!(c.pc_held[0].len(), usize::from(want == 100));
            c.set_local_queue(0, 3);
            assert_eq!(c.price(0), want + 3);
            assert_eq!(c.price_direct(0), want + 3);
            // a change of the held set invalidates the cache
            c.rate[2][0] = if want == 15 { 0.0 } else { 1e9 };
            c.refresh_gate(0, h);
            assert!(!c.pc_valid);
            let other = if want == 15 { 100 } else { 15 };
            assert_eq!(c.price(0), other + 3);
        }
    }

    #[test]
    fn a_candidate_counts_the_path_of_a_held_receiver() {
        // fork4's tree as a candidate with path costs r1 1, r2 100, r3 10, r4 15: with
        // m = 1 the admission price is 15, or 100 with receiver 2 held on an active tree.
        let (c, _) = catch_fork4(1000, true);
        let order = c.path_order(&[0, 1, 2, 3]);
        let cost: Vec<f64> = order
            .iter()
            .map(|&(e, _)| [1.0, 100.0, 10.0, 15.0][e])
            .collect();
        let mut held = vec![false; 5];
        let at = |i: usize| order[i].0;
        let (p, i) = c.straggle_costliest(&order, &cost, 1, &held);
        assert_eq!((p, at(i)), (15.0, 3));
        held[2] = true;
        let (p, i) = c.straggle_costliest(&order, &cost, 1, &held);
        assert_eq!((p, at(i)), (100.0, 1));
        // a held receiver below the (m+1)-th changes nothing
        held = vec![false, true, false, false, false];
        let (p, i) = c.straggle_costliest(&order, &cost, 1, &held);
        assert_eq!((p, at(i)), (15.0, 3));
        // with at most m receivers only a held one counts
        let (p, i) = c.straggle_costliest(&order, &cost, 4, &held);
        assert_eq!((p, at(i)), (1.0, 0));
        let (p, i) = c.straggle_costliest(&order, &cost, 4, &[false; 5]);
        assert_eq!((p, i), (0.0, usize::MAX));
    }

    #[test]
    fn catch_holds_stay_consistent_over_random_ticks() {
        // e3_relay, generated trees, receiver 2 slow:
        // every tick the price cache equals the direct price, the gate stays in
        // [D-hat, S], the held count matches the flags, nothing is held on an inactive
        // tree or after the last original, and windows stay finite.
        let mut total_held = 0u64;
        let mut back = 0u64;
        let total_src = 6000;
        for seed in [
            0x1234_5678_9abc_def1u64,
            0xdead_beef_0bad_f00d,
            0x0123_4567_89ab_cdee,
            0x5555_aaaa_3333_cccc,
        ] {
            let p = Params {
                v: 64.0,
                n_max: 2,
                idle_s: 0.05,
                gen_period_s: 0.01,
                price_path: true,
                path_admission: true,
                straggle_frac: 0.5,
                straggle_catch: true,
                eg_batch: seed % 2 == 1,
                eg_recover: seed % 2 == 1,
                ..params()
            };
            let w = Workload::Object {
                source_symbols: total_src,
            };
            let mut c = ctl(&e3_relay(), p, TreeSet::Generated, w);
            let mut x = seed;
            let mut rnd = move |n: u64| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x % n
            };
            let mut prev_gate: Vec<u64> = vec![];
            for step in 1..=3000u64 {
                let now = step * MS;
                let q = |r: u64| (r * r * 37 % 3000) as u32;
                for (node, edges) in [(1usize, vec![2usize]), (2, vec![3]), (3, vec![5, 6])] {
                    let edges: Vec<(usize, u32)> = edges.iter().map(|&e| (e, q(rnd(40)))).collect();
                    let t: Vec<(usize, u64)> = if node == 3 {
                        vec![]
                    } else {
                        // receiver 2 is slow: a few symbols per ms
                        let speed = if node == 2 { 3 } else { 40 };
                        (0..c.tree_count())
                            .map(|k| {
                                let r = c.report_r[node][k] + rnd(speed);
                                (k, r.min(c.assigned(k)))
                            })
                            .collect()
                    };
                    assert!(c.on_report(now, &report(node, step, now, &edges, &t)));
                }
                for e in [0, 1, 4] {
                    c.set_local_queue(e, rnd(50));
                }
                c.tick(now).unwrap();
                prev_gate.resize(c.tree_count(), 0);
                for k in 0..c.tree_count() {
                    assert_eq!(c.price(k), c.price_direct(k), "price cache at step {step}");
                    assert!(c.gate(k) >= c.dhat(k) && c.gate(k) <= c.assigned(k));
                    let n = (0..c.nodes).filter(|&d| c.catch_held[k][d]).count();
                    assert_eq!(n, c.catch_count[k]);
                    if !c.trees[k].active || c.next_source == total_src {
                        assert_eq!(c.catch_count[k], 0, "held at step {step}");
                    }
                    assert!(c.trees[k].update_d <= c.assigned(k));
                    assert!(c.trees[k].w.is_finite());
                    if c.trees[k].active && c.gate(k) < prev_gate[k] {
                        back += 1;
                    }
                    prev_gate[k] = c.gate(k);
                    total_held += c.catch_count[k] as u64;
                }
            }
            assert_eq!(c.next_source, total_src);
        }
        assert!(total_held > 0 && back > 0, "{total_held} {back}");
    }
    #[test]
    fn straggle_frac_must_be_a_fraction() {
        for (x, ok) in [
            (0.0, true),
            (0.05, true),
            (1.0, false),
            (5.0, false),
            (f64::NAN, false),
        ] {
            let p = Params {
                straggle_frac: x,
                price_path: true,
                ..params()
            };
            assert_eq!(p.validate().is_ok(), ok, "{x}");
        }
        let p = Params {
            straggle_frac: 0.05,
            ..params()
        };
        assert!(p.validate().is_err(), "needs price_path");
        for (x, ok) in [
            (0.0, true),
            (1.0, true),
            (2.5, true),
            (0.5, false),
            (-1.0, false),
            (f64::INFINITY, false),
            (f64::NAN, false),
        ] {
            let p = Params {
                straggle_frac: 0.05,
                straggle_lag: x,
                price_path: true,
                ..params()
            };
            assert_eq!(p.validate().is_ok(), ok, "lag {x}");
        }
    }

    #[test]
    fn the_end_game_cache_is_exact_for_few_receivers() {
        // An object whose last symbols never all arrive at receiver 2, random reports every
        // 3 ms and two ticks per instant: the cached end game (reused within an instant with
        // no new input) chooses exactly the extras of a rescan at every call.
        let run = |always: bool| -> Vec<String> {
            let p = Params {
                v: 64.0,
                ..params()
            };
            let w = Workload::Object {
                source_symbols: 2000,
            };
            let mut c = ctl(&e3(), p, TreeSet::Family, w);
            c.eg_always_rebuild = always;
            let mut x: u64 = 0x1234_5678_9abc_def1;
            let mut rnd = move |n: u64| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x % n
            };
            let mut log = vec![];
            for step in 1..=1500u64 {
                let now = step * MS;
                if step % 3 == 0 {
                    for (node, e) in [(1usize, 2usize), (2, 3)] {
                        let lag = if node == 2 { 40 } else { 0 };
                        let trees: Vec<(usize, u64)> = (0..c.tree_count())
                            .map(|k| (k, c.assigned(k).saturating_sub(rnd(3) + lag)))
                            .collect();
                        c.on_report(
                            now,
                            &report(node, step, now, &[(e, rnd(20) as u32)], &trees),
                        );
                    }
                }
                for e in [0, 1] {
                    c.set_local_queue(e, rnd(4));
                }
                for a in c.tick(now).unwrap() {
                    log.push(format!("{step} {a:?}"));
                }
                for a in c.tick(now).unwrap() {
                    log.push(format!("{step}b {a:?}"));
                }
            }
            log
        };
        let (cached, rescan) = (run(false), run(true));
        let extras = cached.iter().filter(|s| s.contains("extra: true")).count();
        assert!(extras > 10, "end game too short: {extras} extras");
        assert_eq!(cached, rescan);
    }

    /// Random reports and ticks through the end game of a 2000-symbol object; the log of
    /// every action. `wide`: `wide_three_trees_n(66)` (cached regime), with every seventh
    /// receiver lagging; else `e3()`, receiver 2 lagging. `mode` = (eg_batch, eg_recover).
    fn prune_log(wide: bool, mode: (bool, bool), refresh: f64, no_prune: bool) -> Vec<String> {
        let topo = if wide { wide_three_trees_n(66) } else { e3() };
        let p = Params {
            v: 64.0,
            eg_trees: 4,
            eg_rate_hold: true,
            eg_batch: mode.0,
            eg_recover: mode.1,
            eg_refresh_s: refresh,
            ..params()
        };
        let w = Workload::Object {
            source_symbols: 2000,
        };
        let mut c = ctl(&topo, p, TreeSet::Family, w);
        c.eg_no_prune = no_prune;
        let mut x: u64 = 0x0fed_cba9_8765_4321;
        let mut rnd = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        let mut log = vec![];
        for step in 1..=1500u64 {
            let now = step * MS;
            if step % 3 == 0 {
                let nodes = if wide {
                    (1..=66)
                        .map(|d| (d, vec![], if d % 7 == 0 { 150 } else { 0 }))
                        .collect()
                } else {
                    vec![
                        (1, vec![(2, rnd(20) as u32)], 0),
                        (2, vec![(3, rnd(20) as u32)], 40),
                    ]
                };
                for (node, edges, lag) in nodes {
                    let trees: Vec<(usize, u64)> = (0..c.tree_count())
                        .map(|k| (k, c.assigned(k).saturating_sub(rnd(3) + lag)))
                        .collect();
                    c.on_report(now, &report(node, step, now, &edges, &trees));
                }
            }
            for e in [0, 1] {
                c.set_local_queue(e, rnd(4));
            }
            for a in c.tick(now).unwrap() {
                log.push(format!("{step} {a:?}"));
            }
            for a in c.tick(now).unwrap() {
                log.push(format!("{step}b {a:?}"));
            }
        }
        log.push(format!("{:?}", c.counters));
        log
    }

    #[test]
    fn pruning_blocks_due_within_an_rtt_never_changes_the_extras() {
        // As `the_end_game_cache_is_exact_for_few_receivers`: skipping the blocks
        // `eg_may_gain` rules out chooses exactly the extras (and counters) of scoring every
        // block on every tree, in each end-game mode, with and without eg_refresh_s, with
        // few receivers (rebuilt per instant) and with 66 (cached). It fails when the prune
        // is widened to 2 x RTT (non-batch) or 1.5 x RTT (eg_batch); narrower widenings
        // pass, since a fresh symbol needs at least the tree's delivery delay to arrive and
        // so a block due within RTT plus that delay cannot gain enough here either.
        for wide in [false, true] {
            for mode in [(true, true), (true, false), (false, true), (false, false)] {
                for refresh in [0.0, 0.002] {
                    if refresh > 0.0 && !(mode.0 || mode.1) {
                        continue;
                    }
                    let pruned = prune_log(wide, mode, refresh, false);
                    let full = prune_log(wide, mode, refresh, true);
                    let extras = pruned.iter().filter(|s| s.contains("extra: true")).count();
                    let at = format!("wide {wide} mode {mode:?} refresh {refresh}");
                    assert!(extras > 10, "end game too short ({at}): {extras} extras");
                    assert_eq!(pruned, full, "{at}");
                }
            }
        }
    }

    #[test]
    fn virtual_queues_stay_exact_through_random_ticks() {
        // Late binding with generated trees, random reports and random source queues: after
        // every tick the incrementally kept virtual queues equal a fresh computation (new
        // trees, new windows and edges that fill mid-tick included), and no symbol is
        // assigned to a first hop at the cap.
        let p = Params {
            v: 64.0,
            gen_period_s: 0.01,
            price_path: true,
            path_admission: true,
            source_cap_symbols: 3,
            virtual_queues: true,
            eps_s: 0.25,
            ..params()
        };
        let mut c = ctl(&e3_relay(), p, TreeSet::Generated, Workload::Saturated);
        let mut x: u64 = 0x0bad_cafe_f00d_1234;
        let mut rnd = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        let mut assigned = 0;
        for step in 1..=2000u64 {
            let now = step * MS;
            let trees: Vec<(usize, u64)> = (0..c.tree_count())
                .map(|k| (k, c.assigned(k) - rnd(2) * c.fhat(k) / 2))
                .collect();
            for (node, edges) in [(1, vec![2]), (2, vec![3]), (3, vec![5, 6])] {
                let edges: Vec<(usize, u32)> = edges.iter().map(|&e| (e, rnd(60) as u32)).collect();
                let t = if node == 3 { vec![] } else { trees.clone() };
                assert!(c.on_report(now, &report(node, step, now, &edges, &t)));
            }
            for e in [0, 1, 4] {
                c.set_local_queue_parts(e, rnd(5), rnd(3));
            }
            let before: Vec<u64> = [0, 1, 4].iter().map(|&e| c.edge_fifo[e]).collect();
            let actions = c.tick(now).unwrap();
            for a in &actions {
                if let Action::Assign { tree, .. } = a {
                    assigned += 1;
                    for (i, &e) in [0, 1, 4].iter().enumerate() {
                        if c.first_hop(*tree as usize).contains(&e) {
                            assert!(before[i] < 3, "assigned onto a full first hop");
                        }
                    }
                }
            }
            let kept = c.vq.clone();
            c.refresh_virtual_queues();
            assert_eq!(kept, c.vq, "virtual queues at step {step}");
            for k in 0..c.tree_count() {
                assert_eq!(c.price(k), c.price_direct(k), "price cache at step {step}");
            }
        }
        assert!(assigned > 1000, "{assigned}");
        assert!(c.counters.source_blocked_passes > 0, "{:?}", c.counters);
    }

    #[test]
    fn a_blocked_tree_waits_only_on_its_full_first_hops() {
        let p = Params {
            source_cap_symbols: 2,
            virtual_queues: true,
            ..params()
        };
        let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
        c.trees.iter_mut().for_each(|t| t.w = 10.0);
        let room: Vec<u64> = (0..3).map(|k| 10 - c.fhat(k)).collect();
        c.edge_fifo[0] = 2; // s->r1 is at the cap, s->r2 is free
        c.refresh_virtual_queues();
        // A = {s->r1, s->r2} and B = {s->r1, r1->r2} wait on s->r1; A is not charged to
        // s->r2, where only C = {s->r2, r2->r1} waits.
        assert_eq!((c.vq[0], c.vq[1]), (room[0] + room[1], room[2]));
    }

    // ----- the deliberate deltas -----

    #[test]
    fn report_age_and_base_delay_use_the_sender_clock_only() {
        // Two controllers see the same reports; in the second, node 2's clock is
        // 1000 s ahead. Only differences of one node's own clock are used, so every
        // estimate is identical.
        let skew = 1_000_000 * MS;
        let mut plain = ctl(&e3(), params(), TreeSet::Family, Workload::Saturated);
        let mut skewed = ctl(&e3(), params(), TreeSet::Family, Workload::Saturated);
        for (c, off) in [(&mut plain, 0), (&mut skewed, skew)] {
            c.tick(0).unwrap();
            assert!(c.on_report(5 * MS, &report(2, 1, off + 2 * MS, &[], &[])));
            assert!(c.on_report(10 * MS, &report(2, 2, off + 7 * MS, &[], &[(0, 1)])));
            assert!(c.on_report(30 * MS, &report(2, 3, off + 27 * MS, &[], &[(0, 3)])));
        }
        for k in 0..3 {
            assert_eq!(plain.rate[2][k].to_bits(), skewed.rate[2][k].to_bits());
            assert_eq!(
                plain.base_delay[2][k].to_bits(),
                skewed.base_delay[2][k].to_bits()
            );
        }
        // Symbol 1 of tree 0 was assigned at 0 and first shown by the report received
        // at 10 ms.
        assert!((skewed.base_delay[2][0] - 0.010).abs() < 1e-12);
        // The age of the newest report is 50 - 30 ms on the sender's clock.
        let rate = skewed.rate[2][0];
        assert!(rate > 0.0);
        let e = skewed.eta(50 * MS, 0, 4, 2, false);
        assert!((e - (1.0 / rate - 0.020).max(0.0)).abs() < 1e-12);
        assert_eq!(e.to_bits(), plain.eta(50 * MS, 0, 4, 2, false).to_bits());
        assert_eq!(
            skewed.eta(50 * MS, 0, 5, 2, true).to_bits(),
            plain.eta(50 * MS, 0, 5, 2, true).to_bits()
        );
    }

    #[test]
    fn v_bytes_sets_the_target_in_symbols() {
        let p = Params {
            v_bytes: Some(8 << 20),
            ..params()
        };
        let v = |p: &Params, bytes: u32| {
            TbpController::new(
                &e3(),
                p.clone(),
                TreeSet::Family,
                Workload::Saturated,
                16,
                bytes,
            )
            .map(|c| c.params().v)
        };
        assert_eq!(v(&p, 8192), Ok(1024.0));
        assert_eq!(v(&p, 65536), Ok(128.0));
        assert_eq!(v(&p, 4096), Ok(2048.0));
        let tiny = Params {
            v_bytes: Some(100),
            ..params()
        };
        assert_eq!(v(&tiny, 8192), Ok(1.0));
        assert_eq!(v(&params(), 65536), Ok(1024.0));
        assert!(v(&p, 0).is_err());
    }

    #[test]
    fn a_retired_slot_is_recycled_with_a_new_epoch_and_cumulative_counters() {
        let p = Params {
            n_max: 2,
            ..params()
        };
        let mut c = ctl(&e3_relay(), p, TreeSet::Generated, Workload::Saturated);
        c.next_gen = u64::MAX; // trees installed by hand only
        let mut out = vec![];
        assert!(c.install_tree(vec![0, 1], 0, &mut out));
        assert!(c.install_tree(vec![1, 3], 0, &mut out));
        assert_eq!(c.slot_capacity(), 2);
        assert_eq!((c.generation(0), c.generation(1)), (1, 1));
        let a = c.tick(0).unwrap();
        assert!(a.contains(&Action::Descriptor {
            tree: 1,
            generation: 1,
            edges: vec![1, 3]
        }));
        // Everything delivered at 10 ms, with base delays and rates recorded.
        for (node, seq) in [(1, 1), (2, 1)] {
            assert!(c.on_report(10 * MS, &report(node, seq, 10 * MS, &[], &[])));
        }
        for (node, seq) in [(1, 2), (2, 2)] {
            let r = report(node, seq, 20 * MS, &[], &[(0, 4), (1, 4)]);
            assert!(c.on_report(20 * MS, &r));
        }
        assert_eq!(c.fhat(1), 0);
        assert!(c.rate[1][1] > 0.0 && c.base_delay[1][1].is_finite());
        c.halt();
        c.tick(20 * MS).unwrap();
        c.halted = false;
        c.trees[1].w = 7.0;
        c.trees[1].rtt = 0.3;
        // The slot is full and both trees are active: no slot for a third tree.
        out.clear();
        assert!(!c.install_tree(vec![4, 5, 6], 25 * MS, &mut out));
        assert!(out.is_empty());
        // Retire tree 1; the relay tree then takes over its slot as a new epoch.
        c.retire(1, 30 * MS, false, &mut out);
        out.clear();
        assert!(c.install_tree(vec![4, 5, 6], 40 * MS, &mut out));
        assert_eq!(
            out,
            vec![Action::Added {
                tree: 1,
                reactivated: false
            }]
        );
        assert_eq!(c.tree_count(), 2);
        assert_eq!(c.counters.recycles, 1);
        assert_eq!(c.generation(1), 2);
        assert_eq!(c.tree_edges(1), &[4, 5, 6]);
        assert_eq!(c.first_hop(1), &[4]);
        assert!(c.is_active(1));
        // Per-epoch state reset.
        assert_eq!(c.window(1), c.params().w_init);
        assert_eq!(c.rtt_s(1), c.params().rtt_init_s);
        assert!(!c.trees[1].limited && !c.trees[1].announced);
        assert!(c.trees[1].idle_since.is_none());
        for u in 0..4 {
            assert_eq!(c.rate[u][1], 0.0);
            assert_eq!(c.base_delay[u][1], f64::INFINITY);
        }
        // Cumulative counters kept: S_k, D-hat_k, r_d[k], and update_d = D-hat_k.
        assert_eq!(c.assigned(1), 4);
        assert_eq!(c.dhat(1), 4);
        assert_eq!((c.report_r[1][1], c.report_r[2][1]), (4, 4));
        assert_eq!(c.trees[1].update_d, 4);
        assert_eq!(c.per_tree_sent(), vec![(0, 4), (1, 4)]);
        // The new epoch is announced with its generation; its symbols continue S_k.
        c.edge_q = vec![0; 7];
        c.pc_valid = false; // a direct write, as a report would
        let a = c.tick(50 * MS).unwrap();
        let d = a
            .iter()
            .position(|x| {
                *x == Action::Descriptor {
                    tree: 1,
                    generation: 2,
                    edges: vec![4, 5, 6],
                }
            })
            .expect("no descriptor for the new epoch");
        let first = a
            .iter()
            .position(|x| matches!(x, Action::Assign { tree: 1, .. }))
            .unwrap();
        assert!(d < first);
        assert!(matches!(
            a[first],
            Action::Assign {
                tree: 1,
                generation: 2,
                seq: 5,
                ..
            }
        ));
        // A report still counting only the old epoch's symbols never moves r_d[k] back.
        assert!(c.on_report(60 * MS, &report(1, 3, 60 * MS, &[], &[(1, 2)])));
        assert_eq!(c.report_r[1][1], 4);
        // Re-activating identical edges keeps the epoch.
        let ack: Vec<(usize, u64)> = (0..2).map(|k| (k, c.assigned(k))).collect();
        for node in [1, 2] {
            assert!(c.on_report(70 * MS, &report(node, 4, 70 * MS, &[], &ack)));
        }
        c.retire(0, 80 * MS, false, &mut out);
        out.clear();
        assert!(c.install_tree(vec![0, 1], 90 * MS, &mut out));
        assert_eq!(
            out,
            vec![Action::Added {
                tree: 0,
                reactivated: true
            }]
        );
        assert_eq!(c.generation(0), 1);
    }

    #[test]
    fn the_generation_skips_zero_when_it_wraps() {
        let p = Params {
            n_max: 1,
            ..params()
        };
        let mut c = ctl(&e3_relay(), p, TreeSet::Generated, Workload::Saturated);
        let mut out = vec![];
        assert!(c.install_tree(vec![0, 1], 0, &mut out));
        c.trees[0].generation = u16::MAX;
        c.retire(0, 0, false, &mut out);
        assert!(c.install_tree(vec![4, 5, 6], 0, &mut out));
        assert_eq!(c.generation(0), 1);
    }

    #[test]
    fn generated_slots_stay_bounded_and_symbols_carry_the_slot_generation() {
        // A long run with random queues on the relay topology and two slots: trees are
        // generated, retired, replaced and recycled; slot ids stay below n_max and every
        // symbol carries its slot's current generation.
        let p = Params {
            v: 64.0,
            n_max: 2,
            idle_s: 0.05,
            gen_period_s: 0.01,
            ..params()
        };
        let mut c = ctl(&e3_relay(), p, TreeSet::Generated, Workload::Saturated);
        let mut x: u64 = 0x1234_5678_9abc_def1;
        let mut rnd = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        let mut generations = std::collections::BTreeSet::new();
        for step in 1..=2000u64 {
            let now = step * MS;
            // Reports: everything assigned so far delivered (or half of it), random
            // queues on the relay's and receivers' edges.
            let trees: Vec<(usize, u64)> = (0..c.tree_count())
                .map(|k| (k, c.assigned(k) - rnd(2) * c.fhat(k) / 2))
                .collect();
            let q = |r: u64| (r * r * 37 % 3000) as u32;
            for (node, edges) in [(1, vec![2]), (2, vec![3]), (3, vec![5, 6])] {
                let edges: Vec<(usize, u32)> = edges.iter().map(|&e| (e, q(rnd(40)))).collect();
                let t = if node == 3 { vec![] } else { trees.clone() };
                assert!(c.on_report(now, &report(node, step, now, &edges, &t)));
            }
            for e in [0, 1, 4] {
                c.set_local_queue(e, rnd(500));
            }
            for a in c.tick(now).unwrap() {
                match a {
                    Action::Assign {
                        tree, generation, ..
                    }
                    | Action::Descriptor {
                        tree, generation, ..
                    } => {
                        assert_eq!(generation, c.generation(tree as usize));
                        assert!(generation >= 1);
                        generations.insert((tree, generation));
                    }
                    _ => {}
                }
            }
            assert!(c.tree_count() <= 2);
            assert!(c.active_count() <= 2);
            for k in 0..c.tree_count() {
                assert_eq!(c.price(k), c.price_direct(k), "price cache at step {step}");
            }
        }
        assert!(c.counters.retirements > 0, "{:?}", c.counters);
        assert!(c.counters.recycles > 0, "{:?}", c.counters);
        assert_eq!(c.counters.slot_refusals, 0);
        assert!(generations.len() > 2, "{generations:?}");
    }

    #[test]
    fn requested_extras_go_first_respect_windows_and_count_as_extras() {
        let mut c = ctl(
            &e3(),
            params(),
            TreeSet::Family,
            Workload::Object { source_symbols: 32 },
        );
        assert!(c.request_extras(2, 1).is_err());
        let mut stream = ctl(&e3(), params(), TreeSet::Family, Workload::Saturated);
        assert!(stream.request_extras(0, 1).is_err());
        c.trees.iter_mut().for_each(|t| t.w = 100.0);
        let a = c.tick(0).unwrap();
        assert_eq!(assigns(&a).len(), 32);
        assert_eq!(c.extras(), 0);
        // Closed windows hold the request back.
        c.trees.iter_mut().for_each(|t| t.w = 0.0);
        c.request_extras(1, 3).unwrap();
        c.request_extras(0, 1).unwrap();
        assert_eq!(c.pending_extras(), 4);
        assert!(assigns(&c.tick(MS).unwrap()).is_empty());
        assert_eq!(c.pending_extras(), 4);
        // Open windows: three fresh symbols of block 1, then one of block 0, on the
        // lowest-price trees.
        c.trees.iter_mut().for_each(|t| t.w = 100.0);
        c.edge_q = vec![0, 0, 50, 50];
        c.pc_valid = false; // a direct write, as a report would
        let a = c.tick(2 * MS).unwrap();
        let extras: Vec<(u32, u32, u32)> = a
            .iter()
            .filter_map(|x| match x {
                Action::Assign {
                    tree,
                    block,
                    index,
                    extra: true,
                    ..
                } => Some((*tree, *block, *index)),
                _ => None,
            })
            .collect();
        assert_eq!(
            extras[..4],
            [(0, 1, 16), (0, 1, 17), (0, 1, 18), (0, 0, 16)],
            "{a:?}"
        );
        assert_eq!(c.pending_extras(), 0);
        assert!(c.extras() >= 4);
        assert_eq!(c.counters.extras_requested, 4);
    }

    #[test]
    fn session_layer_accessors() {
        let mut c = ctl(&e3(), params(), TreeSet::Family, Workload::Saturated);
        c.trees[2].w = 0.0;
        c.tick(0).unwrap();
        assert_eq!(c.per_tree_sent(), vec![(0, 4), (1, 4)]);
        assert!(!c.all_delivered());
        c.trees[1].rtt = 0.3;
        assert_eq!(c.max_rtt_s(), 0.3);
        let s = c.snapshot();
        assert_eq!((s.trees_known, s.active_trees, s.in_flight), (3, 3, 8));
        assert_eq!(s.trees.len(), 3);
        assert_eq!(s.trees[1].price, c.price(1));
        let m = c.summary();
        assert_eq!(m.trees[0].s, 4);
        assert_eq!(m.trees[2].edges, vec![1, 3]);
        assert_eq!(m.source_total, None);
        assert!(!m.all_delivered);
        let ack: Vec<(usize, u64)> = (0..3).map(|k| (k, c.assigned(k))).collect();
        for node in [1, 2] {
            assert!(c.on_report(MS, &report(node, 1, MS, &[], &ack)));
        }
        assert!(c.all_delivered());
    }

    #[test]
    fn topologies_are_validated() {
        let bad_tree = TbpTopology {
            trees: vec![vec![0, 1, 3]],
            ..e3()
        };
        let new = |t: &TbpTopology, set| {
            TbpController::new(t, params(), set, Workload::Saturated, 16, SYMBOL_BYTES).err()
        };
        assert!(new(&bad_tree, TreeSet::Family).is_some());
        let no_trees = TbpTopology {
            trees: vec![],
            ..e3()
        };
        assert!(new(&no_trees, TreeSet::Family).is_some());
        assert!(new(&no_trees, TreeSet::Generated).is_none());
        let missing = TbpTopology {
            trees: vec![vec![9]],
            ..e3()
        };
        assert!(new(&missing, TreeSet::Family).is_some());
        let partial = TbpTopology {
            trees: vec![vec![0]],
            ..e3()
        };
        assert!(new(&partial, TreeSet::Family).is_some());
        let source_receiver = TbpTopology {
            receivers: vec![0, 1],
            ..e3()
        };
        assert!(new(&source_receiver, TreeSet::Family).is_some());
        // More than 12 receivers and more than 10 relays: no exact pricing.
        let mut big = TbpTopology {
            nodes: 25,
            source: 0,
            receivers: (1..=13).collect(),
            edges: (1..25).map(|v| (0, v)).collect(),
            trees: vec![],
        };
        assert!(new(&big, TreeSet::Generated).is_some());
        big.nodes = 24;
        big.edges.pop();
        assert!(new(&big, TreeSet::Generated).is_none());
    }

    // ----- head-reported inbound backlog -----

    fn report_in(node: usize, seq: u64, at: Nanos, in_edges: &[(usize, u32)]) -> TbpReportIn {
        TbpReportIn {
            in_edges: in_edges.to_vec(),
            ..report(node, seq, at, &[], &[])
        }
    }

    #[test]
    fn the_heads_unread_bytes_add_to_the_tails_queue() {
        let mut c = ctl(
            &e3(),
            params_inbound(),
            TreeSet::Family,
            Workload::Saturated,
        );
        // edge 2 = r1->r2: tail 1 reports its queue, head 2 its unread bytes
        assert!(c.on_report(MS, &report(1, 1, MS, &[(2, 30)], &[])));
        assert!(c.on_report(MS, &report_in(2, 1, MS, &[(2, 12)])));
        assert_eq!(c.edge_queue(2), 30 + 12);
        assert_eq!(c.edge_inbound(2), 12);
        // edge 0 = s->r1: the source's local queue plus r1's unread bytes
        c.set_local_queue(0, 5);
        assert!(c.on_report(2 * MS, &report_in(1, 2, 2 * MS, &[(0, 40)])));
        assert_eq!(c.edge_queue(0), 5 + 40);
        // tree B = {s->r1, r1->r2} pays both parts of both edges
        assert_eq!(c.price(1), 45 + 42);
        assert_eq!(c.snapshot().edge_q[0], 45);
        assert_eq!(c.snapshot().edge_in_q[..3], [40, 0, 12]);
        // only the head of an edge may report its unread bytes (s->r2's head is r2)
        assert!(c.on_report(3 * MS, &report_in(1, 3, 3 * MS, &[(1, 99)])));
        assert_eq!(c.edge_inbound(1), 0);
        // the tail's next report replaces only the tail's part; a zero from the head clears its own
        assert!(c.on_report(4 * MS, &report(1, 4, 4 * MS, &[(2, 0)], &[])));
        assert_eq!(c.edge_queue(2), 12);
        assert!(c.on_report(5 * MS, &report_in(2, 2, 5 * MS, &[(2, 0)])));
        assert_eq!(c.edge_queue(2), 0);
        // the local queue of a first-hop edge keeps the head's part
        c.set_local_queue(0, 0);
        assert_eq!(c.edge_queue(0), 40);
    }

    #[test]
    fn inbound_backlog_off_ignores_head_reports() {
        let p = Params {
            inbound_backlog: false,
            ..params()
        };
        let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
        assert!(c.on_report(MS, &report_in(2, 1, MS, &[(2, 12)])));
        assert_eq!(c.edge_queue(2), 0);
        assert_eq!(c.price(1), 0);
    }

    #[test]
    fn unread_bytes_at_a_head_shrink_windows_like_a_queue() {
        let p = Params {
            v: 64.0,
            ..params_inbound()
        };
        let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
        c.tick(0).unwrap();
        let mut now;
        let reset_local = |c: &mut TbpController| {
            for k in 0..3 {
                let e = c.first_hop(k)[0];
                c.set_local_queue(e, 0);
            }
        };
        for i in 1..=20u64 {
            now = i * 5 * MS;
            reset_local(&mut c);
            ack_all(&mut c, now, i, 0);
            c.tick(now).unwrap();
        }
        let before: Vec<f64> = (0..3).map(|k| c.window(k)).collect();
        // Every queue the tails see is empty, but r1 and r2 hold 200 unread symbols on the
        // source's edges: every tree's price exceeds V and every window shrinks.
        for i in 21..=40u64 {
            now = i * 5 * MS;
            reset_local(&mut c);
            ack_all(&mut c, now, 2 * i - 20, 0);
            assert!(c.on_report(now, &report_in(1, 2 * i - 19, now, &[(0, 200)])));
            assert!(c.on_report(now, &report_in(2, 2 * i - 19, now, &[(1, 200)])));
            c.tick(now).unwrap();
        }
        for (k, &w) in before.iter().enumerate() {
            assert!(c.price(k) as f64 > 64.0);
            assert!(c.window(k) < w, "tree {k}: {} !< {w}", c.window(k));
        }
    }

    #[test]
    fn generation_avoids_an_edge_whose_head_holds_unread_bytes() {
        let mut c = ctl(
            &e3(),
            params_inbound(),
            TreeSet::Generated,
            Workload::Saturated,
        );
        // r1 holds 500 unread symbols from s and r2 holds 500 from r1: the cheapest tree
        // is {s->r2, r2->r1}, as when the tails report those queues.
        assert!(c.on_report(0, &report_in(1, 1, 0, &[(0, 500)])));
        assert!(c.on_report(0, &report_in(2, 1, 0, &[(2, 500)])));
        let a = c.tick(0).unwrap();
        let first = a.iter().find_map(|x| match x {
            Action::Added { tree, .. } => Some(*tree as usize),
            _ => None,
        });
        assert_eq!(c.tree_edges(first.unwrap()), &[1, 3]);
    }

    // ----- static baselines -----

    fn static_params(dispatch: TbpDispatch, window: f64, weights: Vec<f64>) -> Params {
        Params {
            dispatch,
            static_window_symbols: window,
            static_weights: weights,
            end_game: false,
            ..params()
        }
    }

    #[test]
    fn static_equal_splits_evenly_under_fixed_windows() {
        let p = static_params(TbpDispatch::StaticEqual, 300.0, vec![]);
        let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
        for k in 0..3 {
            assert_eq!(c.window(k), 100.0);
            assert_eq!(c.static_share(k), Some(1.0 / 3.0));
        }
        assert_eq!(assigns(&c.tick(0).unwrap()).len(), 300);
        for k in 0..3 {
            assert_eq!(c.assigned(k), 100);
        }
        // queues far above V and all symbols delivered: windows stay where they are
        for i in 1..=10u64 {
            ack_all(&mut c, i * 5 * MS, i, 5000);
            c.tick(i * 5 * MS).unwrap();
        }
        for k in 0..3 {
            assert_eq!(c.window(k), 100.0);
            assert_eq!(c.assigned(k), 100 * 11);
        }
    }

    #[test]
    fn static_weighted_splits_in_proportion_to_the_weights() {
        let p = static_params(TbpDispatch::StaticWeighted, 1.0e6, vec![1.0, 2.0, 1.0]);
        let mut c = ctl(
            &e3(),
            p,
            TreeSet::Family,
            Workload::Object { source_symbols: 64 },
        );
        assert_eq!(c.static_share(1), Some(0.5));
        c.tick(0).unwrap();
        assert_eq!(c.source_symbols_assigned(), 64);
        let n = [c.assigned(0), c.assigned(1), c.assigned(2)];
        assert!(n[0].abs_diff(16) <= 1 && n[2].abs_diff(16) <= 1, "{n:?}");
        assert!(n[1].abs_diff(32) <= 2, "{n:?}");
    }

    #[test]
    fn static_dispatch_skips_a_tree_whose_window_is_full() {
        let p = static_params(TbpDispatch::StaticEqual, 30.0, vec![]);
        let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
        c.tick(0).unwrap();
        assert_eq!((c.assigned(0), c.assigned(1), c.assigned(2)), (10, 10, 10));
        // only tree 0's symbols arrive: it alone is writable again
        assert!(c.on_report(MS, &report(1, 1, MS, &[], &[(0, 10)])));
        assert!(c.on_report(MS, &report(2, 1, MS, &[], &[(0, 10)])));
        c.tick(MS).unwrap();
        assert_eq!((c.assigned(0), c.assigned(1), c.assigned(2)), (20, 10, 10));
    }

    #[test]
    fn static_dispatch_needs_family_trees_and_one_weight_per_tree() {
        let new = |p: Params, set: TreeSet| {
            TbpController::new(&e3(), p, set, Workload::Saturated, 16, SYMBOL_BYTES).err()
        };
        let equal = static_params(TbpDispatch::StaticEqual, 64.0, vec![]);
        assert!(new(equal.clone(), TreeSet::Family).is_none());
        assert!(new(equal, TreeSet::Generated).is_some());
        let short = static_params(TbpDispatch::StaticWeighted, 64.0, vec![1.0, 1.0]);
        assert!(new(short, TreeSet::Family).is_some());
        let zero = static_params(TbpDispatch::StaticWeighted, 64.0, vec![0.0; 3]);
        assert!(new(zero, TreeSet::Family).is_some());
        let tiny_window = static_params(TbpDispatch::StaticEqual, 0.5, vec![]);
        assert!(new(tiny_window, TreeSet::Family).is_some());
        // a zero weight leaves that tree unused
        let p = static_params(TbpDispatch::StaticWeighted, 300.0, vec![1.0, 0.0, 1.0]);
        let mut c = ctl(&e3(), p, TreeSet::Family, Workload::Saturated);
        c.tick(0).unwrap();
        assert_eq!(c.assigned(1), 0);
        assert_eq!(c.assigned(0), 150);
    }

    /// Whether RaptorQ, as the dataplane's `fec` module drives it (one source block, symbols
    /// of 64 bytes, repair symbol `e` from the block encoder's repair index `e - k`), recovers
    /// a block of `k` symbols of random data from the symbols with these ESIs.
    fn real_decode(k: usize, esis: &[u32], seed: u64) -> bool {
        use raptorq::{
            EncodingPacket, ObjectTransmissionInformation, PayloadId, SourceBlockDecoder,
            SourceBlockEncoder,
        };
        let mut x = seed | 1;
        let data: Vec<u8> = (0..k * 64)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect();
        let oti = ObjectTransmissionInformation::new((k * 64) as u64, 64, 1, 1, 1);
        let enc = SourceBlockEncoder::new(0, &oti, &data);
        let packets: Vec<EncodingPacket> = esis
            .iter()
            .map(|&e| {
                if (e as usize) < k {
                    let at = e as usize * 64;
                    EncodingPacket::new(PayloadId::new(0, e), data[at..at + 64].to_vec())
                } else {
                    let p = enc.repair_packets(e - k as u32, 1).remove(0);
                    assert_eq!(p.payload_id().encoding_symbol_id(), e);
                    p
                }
            })
            .collect();
        let mut dec = SourceBlockDecoder::new(0, &oti, (k * 64) as u64);
        dec.decode(packets).is_some_and(|out| out == data)
    }

    #[test]
    fn decodability_on_zero_symbols_matches_the_real_decoder() {
        // Random sets of K or K + 1 distinct ESIs below 3K, for K = 16 and a short last
        // block; the 1-byte zero check must agree with decoding real data every time, and
        // the sample must contain sets that fail.
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        let mut rnd = |m: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % m
        };
        let mut fails = 0;
        for trial in 0..20000u64 {
            let k: u64 = if trial % 3 == 0 { 5 } else { 16 };
            let n = k + rnd(2);
            let mut esis: Vec<u32> = vec![];
            while (esis.len() as u64) < n {
                let e = rnd(3 * k) as u32;
                if !esis.contains(&e) {
                    esis.push(e);
                }
            }
            let zero = raptorq_decodes(k, &esis);
            assert_eq!(
                zero,
                real_decode(k as usize, &esis, trial),
                "k {k} esis {esis:?}"
            );
            fails += usize::from(!zero);
        }
        assert!(fails >= 20, "only {fails} failing sets");
    }

    /// The ESIs a receiver holds with originals 0..16-m and repairs 16+a..16+a+m.
    fn held_set(m: u32, a: u32) -> Vec<u32> {
        (0..16 - m).chain(16 + a..16 + a + m).collect()
    }

    #[test]
    fn with_eg_decode_a_receiver_holding_k_symbols_that_do_not_decode_gets_an_extra() {
        // One block of 16 originals on tree A (s->1, s->2), then `a` repairs on A and `m` on
        // B (s->1, 1->2). Receiver 1 holds everything; receiver 2 the first 16 - m originals
        // and B's m repairs: K symbols, while the rest of A reaches it at 1 symbol/s. When
        // those K do not decode, only eg_decode sees that receiver 2 lacks the block, and it
        // repairs on B (fast). When they decode, neither sends anything.
        let fail = (1..16)
            .flat_map(|m| (0..64).map(move |a| (m, a)))
            .find(|&(m, a)| !raptorq_decodes(16, &held_set(m, a)))
            .expect("a failing set");
        let ok = (1..16)
            .flat_map(|m| (0..64).map(move |a| (m, a)))
            .find(|&(m, a)| {
                raptorq_decodes(16, &held_set(m, a)) && held_set(m, a).iter().any(|&e| e >= 16)
            })
            .unwrap();
        // (covered: the originals receiver 2 lacks are those B's repairs stood in for, so
        // only an extra that covers nothing can help)
        for ((m, a), eg_decode, covered, want) in [
            (fail, false, false, false),
            (fail, true, false, true),
            (ok, true, false, false),
            (fail, false, true, false),
            (fail, true, true, true),
        ] {
            let mut c = ctl(
                &e3(),
                Params {
                    v: 64.0,
                    eg_trees: 4,
                    eg_rate_hold: true,
                    eg_batch: true,
                    eg_decode,
                    ..params()
                },
                TreeSet::Family,
                Workload::Object { source_symbols: 16 },
            );
            c.trees[0].w = 100.0;
            c.trees[1].w = 0.0;
            c.trees[2].w = 0.0;
            assert_eq!(assigns(&c.tick(0).unwrap()).len(), 16);
            c.trees[1].w = 100.0;
            c.trees[2].w = 100.0;
            let mut out = vec![];
            for _ in 0..a {
                c.assign(0, 0, 0, true, &mut out);
            }
            for i in 0..m {
                c.assign(0, 1, 0, true, &mut out);
                if covered {
                    let orig = c.by_block[0][(16 - m + i) as usize] as usize;
                    c.syms[orig].covered = true;
                    let n = c.syms.len() - 1;
                    c.syms[n].slot = orig as u32;
                }
            }
            let t = 100 * MS;
            let a = u64::from(a);
            let m = u64::from(m);
            assert!(c.on_report(t, &report(1, 1, t, &[], &[(0, 16 + a), (1, m)])));
            assert!(c.on_report(t, &report(2, 1, t, &[], &[(0, 16 - m), (1, m)])));
            for d in [1, 2] {
                for k in 0..3 {
                    c.rate[d][k] = 1000.0;
                    c.rate_eg[d][k] = 1000.0;
                    c.base_delay[d][k] = 0.01;
                }
            }
            // A and C reach receiver 2 over s->2, the slow link
            c.rate_eg[2][0] = 1.0;
            c.rate_eg[2][2] = 1.0;
            c.trees[1].rtt = 0.02;
            let extras = extras_of(&c.tick(t + MS).unwrap());
            assert_eq!(
                !extras.is_empty(),
                want,
                "m {m} a {a} eg_decode {eg_decode} covered {covered}: {extras:?}"
            );
            assert!(extras.iter().all(|&(k, _)| k == 1), "{extras:?}");
            // one extra that covers nothing, and no more while it is on its way: not even on
            // C once s->2 has recovered (fresh symbols there in 1 ms, B's extra in about 9)
            assert_eq!(c.counters.eg_decode_extras, u64::from(covered && want));
            if covered && want {
                assert_eq!(extras.len(), 1, "{extras:?}");
                c.rate_eg[2][2] = 1000.0;
                c.base_delay[2][2] = 0.001;
                c.trees[2].rtt = 0.2;
                let more = extras_of(&c.tick(t + 2 * MS).unwrap());
                assert!(more.is_empty(), "{more:?}");
            }
        }
    }

    #[test]
    fn with_eg_decode_a_receiver_short_of_a_covered_copy_gets_no_extra_that_covers_nothing() {
        // As above, with no repair on A: receiver 2 holds originals 0..15 and lacks the last,
        // which a repair on C already covers. Both are on their way over s->2 at 1 symbol/s,
        // and B would deliver a fresh symbol in 10 ms. Without eg_recover that repair cannot
        // be covered again, so nothing goes, with or without eg_decode: receiver 2 holds
        // fewer than K symbols, and receiver 1, which holds them all, decodes the block.
        for eg_decode in [false, true] {
            let mut c = ctl(
                &e3(),
                Params {
                    v: 64.0,
                    eg_trees: 4,
                    eg_rate_hold: true,
                    eg_batch: true,
                    eg_decode,
                    ..params()
                },
                TreeSet::Family,
                Workload::Object { source_symbols: 16 },
            );
            c.trees[0].w = 100.0;
            c.trees[1].w = 0.0;
            c.trees[2].w = 0.0;
            assert_eq!(assigns(&c.tick(0).unwrap()).len(), 16);
            c.trees[1].w = 100.0;
            c.trees[2].w = 100.0;
            let mut out = vec![];
            c.assign(0, 2, 0, true, &mut out);
            let last = c.by_block[0][15] as usize;
            c.syms[last].covered = true;
            c.syms[16].slot = last as u32;
            let t = 100 * MS;
            assert!(c.on_report(t, &report(1, 1, t, &[], &[(0, 16), (2, 1)])));
            assert!(c.on_report(t, &report(2, 1, t, &[], &[(0, 15)])));
            for d in [1, 2] {
                for k in 0..3 {
                    c.rate[d][k] = 1000.0;
                    c.rate_eg[d][k] = 1000.0;
                    c.base_delay[d][k] = 0.01;
                }
            }
            c.rate_eg[2][0] = 1.0;
            c.rate_eg[2][2] = 1.0;
            c.trees[1].rtt = 0.02;
            let extras = extras_of(&c.tick(t + MS).unwrap());
            assert!(extras.is_empty(), "eg_decode {eg_decode}: {extras:?}");
            assert_eq!(c.counters.eg_decode_extras, 0);
        }
    }

    #[test]
    fn with_eg_decode_an_extra_that_covers_nothing_is_scored_alone_and_must_help_its_receiver() {
        // e3, one block: 16 originals on A, then 12 repairs on A and one on C (ESI 28), each
        // covering an original (so none is its own slot). Receiver 2 holds originals 0..14 and
        // ESI 28, which do not decode. Receiver 1 holds `r1` originals on A. Every copy the
        // two lack is covered and on its way at 1 symbol/s over A and C; B delivers fresh
        // symbols to both within 50 ms. Without eg_recover nothing can be covered again, so
        // only an extra that covers nothing could go.
        // (a) receiver 1 lacks one symbol: one extra on B lets both finish: it goes.
        // (b) receiver 1 lacks two, due together: one extra leaves it as late as before, and
        //     only a batch of two would help. Scored alone, the extra gains nothing: none.
        // (c) as (a), but receiver 2's next original reaches it now: the extra is not what it
        //     waits for, and one would only serve receiver 1, whose copies are covered: none.
        for (case, r1, a_at_2, want) in [
            ('a', 15, 1.0, true),
            ('b', 14, 1.0, false),
            ('c', 15, 1000.0, false),
        ] {
            let mut c = ctl(
                &e3(),
                Params {
                    v: 64.0,
                    eg_trees: 4,
                    eg_rate_hold: true,
                    eg_batch: true,
                    eg_decode: true,
                    ..params()
                },
                TreeSet::Family,
                Workload::Object { source_symbols: 16 },
            );
            c.trees[0].w = 100.0;
            c.trees[1].w = 0.0;
            c.trees[2].w = 0.0;
            assert_eq!(assigns(&c.tick(0).unwrap()).len(), 16);
            c.trees[1].w = 100.0;
            c.trees[2].w = 100.0;
            let mut out = vec![];
            // repairs on A cover originals 0..11 and 14; the one on C covers 15
            for (k, orig) in (0..11).map(|o| (0, o)).chain([(0, 14), (2, 15)]) {
                c.assign(0, k, 0, true, &mut out);
                let n = c.syms.len() - 1;
                let o = c.by_block[0][orig] as usize;
                c.syms[o].covered = true;
                c.syms[n].slot = o as u32;
            }
            assert_eq!(c.by_block[0].len(), 29);
            assert!(!raptorq_decodes(16, &held_set(1, 12)));
            let t = 100 * MS;
            assert!(c.on_report(t, &report(1, 1, t, &[], &[(0, r1)])));
            assert!(c.on_report(t, &report(2, 1, t, &[], &[(0, 15), (2, 1)])));
            for d in [1, 2] {
                for k in 0..3 {
                    c.rate[d][k] = 1000.0;
                    c.rate_eg[d][k] = 1.0;
                    c.base_delay[d][k] = 0.01;
                }
                c.rate_eg[d][1] = 1000.0;
            }
            c.rate_eg[2][0] = a_at_2;
            c.trees[1].rtt = 0.02;
            let extras = extras_of(&c.tick(t + MS).unwrap());
            assert_eq!(!extras.is_empty(), want, "case {case}: {extras:?}");
            assert_eq!(c.counters.eg_decode_extras, u64::from(want), "case {case}");
            assert!(
                extras.len() <= 1 && extras.iter().all(|&(k, _)| k == 1),
                "{extras:?}"
            );
        }
    }

    #[test]
    fn with_eg_decode_a_receiver_outside_every_sampled_set_is_examined_once_the_rest_decode() {
        // 66 receivers (above EG_ALL_RECEIVERS), one block: 16 originals on A, 12 repairs on
        // A covering originals 0..11, one on B (ESI 28) covering 15. Receiver 30 holds
        // originals 0..14 and ESI 28, which do not decode; the rest of A reaches it at 1
        // symbol/s. Receivers 40..47 hold the 16 originals only and lag on A and B, so they
        // are the latest of both trees, the only receivers sampled, and they decode. Receiver
        // 31 holds originals 0..13 and ESI 28, and is not sampled either. C reaches 30 within
        // 10 ms. Without eg_decode 30 counts as complete: no extra. With it, once the sampled
        // receivers decode, the others that hold K symbols and cannot decode them are
        // examined: one extra on C that covers nothing, for 30 (31, short of K, stays out of
        // the entry as without eg_decode: its uncovered original 14 gets no extra).
        let topo = wide_three_trees();
        let lag = 40..48;
        for eg_decode in [false, true] {
            let mut c = ctl(
                &topo,
                Params {
                    v: 64.0,
                    eg_trees: 4,
                    eg_rate_hold: true,
                    eg_batch: true,
                    eg_decode,
                    ..params()
                },
                TreeSet::Family,
                Workload::Object { source_symbols: 16 },
            );
            c.trees[0].w = 100.0;
            c.trees[1].w = 0.0;
            c.trees[2].w = 0.0;
            assert_eq!(assigns(&c.tick(0).unwrap()).len(), 16);
            c.trees[1].w = 100.0;
            c.trees[2].w = 100.0;
            let mut out = vec![];
            for (k, orig) in (0..12).map(|o| (0, o)).chain([(1, 15)]) {
                c.assign(0, k, 0, true, &mut out);
                let n = c.syms.len() - 1;
                let o = c.by_block[0][orig] as usize;
                c.syms[o].covered = true;
                c.syms[n].slot = o as u32;
            }
            assert_eq!(c.by_block[0].len(), 29);
            let t = 100 * MS;
            for d in 1..=66 {
                let held = if d == 30 {
                    [(0, 15), (1, 1), (2, 0)]
                } else if d == 31 {
                    [(0, 14), (1, 1), (2, 0)]
                } else if lag.contains(&d) {
                    [(0, 16), (1, 0), (2, 0)]
                } else {
                    [(0, 28), (1, 1), (2, 0)]
                };
                assert!(c.on_report(t, &report(d, 1, t, &[], &held)));
                for k in 0..3 {
                    c.rate[d][k] = 1000.0;
                    c.rate_eg[d][k] = 1000.0;
                    c.base_delay[d][k] = 0.01;
                }
            }
            for d in lag.clone() {
                c.rate_eg[d][0] = 0.01;
                c.rate_eg[d][1] = 0.01;
            }
            c.rate_eg[30][0] = 1.0;
            c.rate_eg[31][0] = 1.0;
            c.trees[2].rtt = 0.02;
            let extras = extras_of(&c.tick(t + MS).unwrap());
            let want: Vec<(u32, u32)> = if eg_decode { vec![(2, 0)] } else { vec![] };
            assert_eq!(extras, want, "eg_decode {eg_decode}");
            assert_eq!(c.counters.eg_decode_extras, u64::from(eg_decode));
        }
    }

    #[test]
    fn with_eg_decode_a_cached_entry_sends_nothing_to_a_receiver_that_decoded_since() {
        // As above (66 receivers, receiver 30 holding originals 0..14 and ESI 28), without
        // eg_batch or eg_recover, so an entry is reused for a report period (1 ms) as built.
        // At 101 ms B and C are slow at 30 too: the entry is built with 30 needing a 17th
        // symbol, and no extra goes (A's original 15, due at 30 in 1 s, comes before any fresh
        // symbol). At 101.5 ms 30 reports original 15 and decodes, and C is fast again: the
        // cached entry still says 30 needs one more, but its symbols decode now: no extra.
        let topo = wide_three_trees();
        let lag = 40..48;
        let mut c = ctl(
            &topo,
            Params {
                v: 64.0,
                eg_trees: 4,
                eg_rate_hold: true,
                eg_decode: true,
                ..params()
            },
            TreeSet::Family,
            Workload::Object { source_symbols: 16 },
        );
        c.trees[0].w = 100.0;
        c.trees[1].w = 0.0;
        c.trees[2].w = 0.0;
        assert_eq!(assigns(&c.tick(0).unwrap()).len(), 16);
        c.trees[1].w = 100.0;
        let mut out = vec![];
        for (k, orig) in (0..12).map(|o| (0, o)).chain([(1, 15)]) {
            c.assign(0, k, 0, true, &mut out);
            let n = c.syms.len() - 1;
            let o = c.by_block[0][orig] as usize;
            c.syms[o].covered = true;
            c.syms[n].slot = o as u32;
        }
        let t = 100 * MS;
        for d in 1..=66 {
            let held = if d == 30 {
                [(0, 15), (1, 1), (2, 0)]
            } else if lag.contains(&d) {
                [(0, 16), (1, 0), (2, 0)]
            } else {
                [(0, 28), (1, 1), (2, 0)]
            };
            assert!(c.on_report(t, &report(d, 1, t, &[], &held)));
            for k in 0..3 {
                c.rate[d][k] = 1000.0;
                c.rate_eg[d][k] = 1000.0;
                c.base_delay[d][k] = 0.01;
            }
        }
        for d in lag.clone() {
            c.rate_eg[d][0] = 0.01;
            c.rate_eg[d][1] = 0.01;
        }
        c.rate_eg[30][0] = 1.0;
        c.trees[2].rtt = 0.02;
        c.rate_eg[30][1] = 0.25;
        c.rate_eg[30][2] = 0.25;
        assert!(extras_of(&c.tick(t + MS).unwrap()).is_empty());
        let e =
            c.eg.iter()
                .find(|e| e.b == 0)
                .expect("block 0 is in the end game");
        assert!(
            e.rx.iter().any(|&(d, _, need)| d == 30 && need == 17),
            "{:?}",
            e.rx
        );
        let now = t + MS + MS / 2;
        assert!(c.on_report(now, &report(30, 2, now, &[], &[(0, 16), (1, 1), (2, 0)])));
        c.rate_eg[30][2] = 1000.0;
        let reuses = c.counters.eg_reuses;
        assert!(extras_of(&c.tick(now).unwrap()).is_empty());
        assert_eq!(c.counters.eg_reuses, reuses + 1, "the entry was reused");
        assert_eq!(c.counters.eg_decode_extras, 0);
    }
}
