//! Settings of tree backpressure (TBP) and of its data connections.

use std::time::Duration;

use nextmini_messages::Protocol;
use serde::Deserialize;

/// Errors raised by startup validation of the TBP configuration.
#[derive(Clone, Debug, PartialEq)]
pub enum TbpConfigError {
    /// TBP opens its own TCP connections between neighbors.
    RequiresTcp { protocol: Protocol },
}

impl std::fmt::Display for TbpConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RequiresTcp { protocol } => write!(
                f,
                "lossless_runtime_config.tbp.enabled requires the TCP transport, but the \
                 controller assigned {protocol:?}; set protocol = \"tcp\" in the controller \
                 config or disable TBP"
            ),
        }
    }
}

impl std::error::Error for TbpConfigError {}

/// Default `lossless.tbp.default_block_size`: 128 KiB blocks (4 KiB symbols at the default
/// K = `fec_default_symbols_per_block` = 32).
pub const DEFAULT_TBP_BLOCK_SIZE: usize = 131_072;

/// Tree family used by TBP lossless sessions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TbpTreeMode {
    /// Static tree family installed by the controller.
    #[default]
    Family,
    /// Trees generated online by the source.
    Generated,
}

/// Default catastrophic safety cap on queued TBP symbols per edge.
pub const DEFAULT_TBP_FIFO_CAP_SYMBOLS: u64 = 262_144;

/// Default silence after which a TBP source declares a peer stalled.
pub const DEFAULT_TBP_PEER_STALL_TIMEOUT_MS: u64 = 5_000;

/// Tree backpressure (TBP) settings for lossless sessions.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LosslessTbpConfig {
    /// Enables TBP: two more TCP connections per neighbor pair, one for data and one for control,
    /// and no per-tree connections. Requires the TCP transport.
    pub enabled: bool,

    /// Tree family used by TBP sessions.
    pub tree_mode: TbpTreeMode,

    /// Safety cap on queued TBP symbols per edge; producers wait below it.
    pub fifo_cap_symbols: u64,

    /// TBP control-law and reporting tunables.
    pub params: LosslessTbpParams,

    /// Directed overlay edges `[src, dst]` a TBP source advertises in its manifest (node ids).
    /// Empty means the union of the family tree edges.
    pub directed_edges: Vec<[usize; 2]>,

    /// A TBP source aborts the session when an overlay peer sent no `TbpReport` for this long.
    /// The quorum and round timeouts are separate.
    pub peer_stall_timeout_ms: u64,

    /// Block size of TBP sessions whose caller gave none (see
    /// [`LosslessConfig::effective_default_block_size`]).
    pub default_block_size: usize,
}

impl Default for LosslessTbpConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            tree_mode: TbpTreeMode::default(),
            fifo_cap_symbols: DEFAULT_TBP_FIFO_CAP_SYMBOLS,
            params: LosslessTbpParams::default(),
            directed_edges: Vec::new(),
            peer_stall_timeout_ms: DEFAULT_TBP_PEER_STALL_TIMEOUT_MS,
            default_block_size: DEFAULT_TBP_BLOCK_SIZE,
        }
    }
}

/// How a TBP source picks the tree of the next symbol.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TbpDispatch {
    /// TBP: the writable tree of lowest price, with windows steered toward the price target.
    #[default]
    Price,
    /// Static baseline (TBP-Family trees only): fixed windows and an equal split across the
    /// writable trees. No price is used to choose a tree or to move a window.
    StaticEqual,
    /// Static baseline (TBP-Family trees only): fixed windows and a split across the writable
    /// trees in proportion to `static_weights` (the planner's tree rates).
    StaticWeighted,
}

impl TbpDispatch {
    /// Whether the dispatch is one of the static (price-free) baselines.
    pub fn is_static(self) -> bool {
        !matches!(self, Self::Price)
    }
}

/// TBP control-law and report-cadence tunables.
///
/// The edge FIFO safety cap (`fifo_cap_symbols`) lives with the edge transport settings.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LosslessTbpParams {
    /// Standing-queue target `V` in symbols.
    pub v: f64,
    /// Optional byte-denominated target; when set it overrides `v` as
    /// `max(v_bytes / symbol_bytes, 1)`.
    pub v_bytes: Option<u64>,
    /// Additive price-steering gain.
    pub gamma: f64,
    /// Steering gain of a window increase; 0 = `gamma`.
    pub gamma_up: f64,
    /// Multiplicative fast-start gain on delivery growth.
    pub beta: f64,
    /// "Nothing queued" fast-start threshold as a fraction of `V_eff`.
    pub theta_lo: f64,
    /// Fast start only until a tree's price first reaches `theta_lo` x `V_eff`.
    pub beta_once: bool,
    /// Gain sharing: a tree's gain is at most this over the most active trees on one of its
    /// non-source edges; 0 = off.
    pub gain_share: f64,
    /// Gain by depth: a tree's gain is at most this over its depth in hops; 0 = off.
    pub gain_depth: f64,
    /// With gain_depth, count only hops whose queue holds at least this many symbols; 0 = off.
    pub gain_cong: f64,
    /// With gain_depth, cap only window increases; decreases keep `gamma`.
    pub gain_depth_up: bool,
    /// Initial tree window in symbols.
    pub w_init: f64,
    /// Maximum tree window in symbols.
    pub w_max: f64,
    /// Initial tree delivery RTT in seconds.
    pub rtt_init_s: f64,
    /// Periodic `TbpReport` interval in seconds.
    pub report_period_s: f64,
    /// Early-report trigger: a tree count or edge queue moved by this many symbols.
    pub report_m: u64,
    /// Minimum gap between two early reports in seconds.
    pub report_min_s: f64,
    /// Tree generation period in seconds (Generated mode).
    pub gen_period_s: f64,
    /// Oracle calls per generation tick.
    pub m_gen: usize,
    /// Pending-tree price offset as a fraction of `V_eff`.
    pub pend_fraction: f64,
    /// Pending-tree linear fade duration in seconds.
    pub pend_s: f64,
    /// Price epsilon per tree edge.
    pub eps_h: f64,
    /// Price epsilon per receiver hop depth.
    pub eps_d: f64,
    /// Add a tree while its price is below `theta_add * V_eff`.
    pub theta_add: f64,
    /// Retire a tree after this many idle seconds.
    pub idle_s: f64,
    /// Maximum number of active trees.
    pub n_max: usize,
    /// Replace the worst tree when `n_max` trees are active.
    pub replace_at_cap: bool,
    /// Enables the unassigned-source taper of `V_eff`.
    pub taper: bool,
    /// Taper divisor `N`.
    pub taper_n: f64,
    /// Lower bound of the tapered `V_eff` in symbols.
    pub v_min: f64,
    /// Enables the end-game coded substitution.
    pub end_game: bool,
    /// Every node reports the bytes received but not yet read on its data connection from each
    /// in-neighbor (`FIONREAD`), and the source adds them to that edge's queue. The tail's
    /// `SIOCOUTQNSD` cannot see these bytes: the head's kernel has acknowledged them. Off by
    /// default: in tests on overlays with none, one and two relays it changed neither the rate
    /// nor the delay beyond run-to-run noise.
    pub inbound_backlog: bool,
    /// Tree choice of the source: TBP prices or a static baseline.
    pub dispatch: TbpDispatch,
    /// `StaticWeighted`: weight of every family tree, indexed by tree id (planner rates; any
    /// positive scale).
    pub static_weights: Vec<f64>,
    /// Static baselines: total fixed window in symbols, split across the family trees like the
    /// symbols (each tree gets at least one symbol).
    pub static_window_symbols: f64,
    /// Tree price: the costliest source-to-receiver path of the tree (true) or the sum of the
    /// queues of all its edges (false).
    pub price_path: bool,
    /// Late binding under price dispatch: the source assigns no symbol to a tree while one of
    /// its first-hop edges holds this many TBP frames in user space, so symbols wait unbound
    /// at the source instead of in a first-hop queue. At or above the edge FIFO cap it is off.
    pub source_cap_symbols: u64,
    /// Late binding: price each source edge as if the open window room of the trees using it
    /// were queued on it, and count a tree blocked by a full first hop as window-limited.
    pub virtual_queues: bool,
    /// Generator: extra cost of a source edge as a fraction of V (one more copy the source
    /// sends).
    pub eps_s: f64,
    /// Generator: admit a tree by its path price (with `price_path`), not its edge sum.
    pub path_admission: bool,
    /// Generator: search the shortest-path tree instead of the least edge sum.
    pub spt_oracle: bool,
    /// Generator: minimum arborescences in O(|E| log |V|) instead of O(|V| |E|).
    pub fast_edmonds: bool,
    /// Generator, with path admission: spread a new tree's pending charge over its depth.
    pub pend_per_path: bool,
    /// Window increase: pace by at least the age of the oldest symbol in flight.
    pub rtt_age_bound: bool,
    /// Generator: local search of the tree search by sweeps (faster at scale).
    pub sweep_polish: bool,
    /// Price each queue by its drain time (scaled by the median edge rate).
    pub price_delay: bool,
    /// Fraction of receivers a tree may leave behind: its window and price follow the
    /// receiver at that quantile instead of the slowest (0 = the slowest).
    pub straggle_frac: f64,
    /// With straggle_frac: the slowest receiver's in-flight bound, in windows (0 = none).
    pub straggle_lag: f64,
    /// With straggle_frac: never skip a receiver whose backlog on a tree it cannot drain
    /// before the bulk ends (at its delivery rate there, in the originals' remaining time).
    pub straggle_catch: bool,
    /// End game: late receivers whose fastest tree is also a candidate for extras (0 = none).
    /// Static dispatch ignores it.
    pub eg_trees: usize,
    /// End game: an extra may also cover a late extra, not only a late original.
    /// Static dispatch ignores it.
    pub eg_recover: bool,
    /// End game: a tree's delivery rate at a receiver is held over reports that could not
    /// show a new symbol there, and no symbol is expected before a base delay.
    pub eg_rate_hold: bool,
    /// End game: a block's gain on a tree is the cut in its predicted completion from as
    /// many extras there as the block needs (spaced by the tree's rate), not from one.
    pub eg_batch: bool,
    /// End game: reuse the arrival estimates for up to this long at any receiver count (a
    /// candidate's block recomputed before use). Rebuilt earlier when a tree is added or
    /// retired, an extra is forced or too many leads are stale. Needs `eg_batch`, or
    /// `eg_recover` with price dispatch. 0 = off (rebuilt at every instant or report up to
    /// 64 receivers).
    pub eg_refresh_s: f64,
    /// End game: the rate held for arrival estimates (`eg_rate_hold`) is averaged over at
    /// most this, instead of the tree's RTT, which on a tree queued behind a link that has
    /// slowed grows to seconds and keeps the link's earlier rate. Needs `eg_rate_hold`.
    /// 0 = off.
    pub eg_rate_tau_s: f64,
    /// End game: a receiver holding K symbols of a block that RaptorQ cannot decode (some
    /// are repair symbols) still lacks the block, and arrival estimates count symbols up to
    /// the first set that decodes.
    pub eg_decode: bool,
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
            w_max: 65_536.0,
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
            inbound_backlog: false,
            dispatch: TbpDispatch::Price,
            static_weights: Vec::new(),
            static_window_symbols: DEFAULT_TBP_STATIC_WINDOW_SYMBOLS,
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

/// Default total fixed window of the static baselines: 4096 symbols (32 MiB of 8 KiB symbols),
/// about three times the bandwidth-delay product of a 780 Mbit/s session with a 120 ms
/// assignment-to-report round trip.
pub const DEFAULT_TBP_STATIC_WINDOW_SYMBOLS: f64 = 4096.0;

impl LosslessTbpParams {
    /// Periodic report interval.
    pub fn report_period(&self) -> Duration {
        secs_to_duration(self.report_period_s)
    }

    /// Minimum gap between early reports.
    pub fn report_min_gap(&self) -> Duration {
        secs_to_duration(self.report_min_s)
    }

    /// Early-report movement threshold in symbols (at least 1).
    pub fn report_threshold(&self) -> u64 {
        self.report_m.max(1)
    }
}

fn secs_to_duration(secs: f64) -> Duration {
    if secs.is_finite() && secs > 0.0 {
        Duration::from_secs_f64(secs)
    } else {
        Duration::ZERO
    }
}

/// Default congestion control of TBP data connections.
pub const DEFAULT_TCP_EDGE_CONGESTION_CONTROL: &str = "bbr";

/// Default `TCP_NOTSENT_LOWAT`: two 8 KiB symbol frames.
pub const DEFAULT_TCP_EDGE_NOTSENT_LOWAT_BYTES: u32 = 16_576;

/// Socket tuning of TBP data connections (Linux).
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TcpEdgeTuningConfig {
    /// Congestion control set with `TCP_CONGESTION` on Linux. An empty string keeps the kernel
    /// default.
    pub congestion_control: Option<String>,

    /// When true, a `TCP_CONGESTION` read-back that does not match `congestion_control` is a hard
    /// error (for example when `tcp_bbr` is not loaded). When false, the mismatch is only logged.
    pub require_congestion_control: bool,

    /// Linux `TCP_NOTSENT_LOWAT` in bytes. Zero leaves the kernel default.
    pub notsent_lowat_bytes: u32,

    /// Optional `SO_SNDBUF` ceiling. `None` keeps Linux send-buffer autotuning.
    pub sndbuf_bytes: Option<u32>,

    /// Whether the edge load tracker also counts excess TCP in-flight bytes from `TCP_INFO`.
    pub include_tcp_excess_inflight: bool,
}

impl Default for TcpEdgeTuningConfig {
    fn default() -> Self {
        Self {
            congestion_control: Some(DEFAULT_TCP_EDGE_CONGESTION_CONTROL.to_string()),
            require_congestion_control: true,
            notsent_lowat_bytes: DEFAULT_TCP_EDGE_NOTSENT_LOWAT_BYTES,
            sndbuf_bytes: None,
            include_tcp_excess_inflight: false,
        }
    }
}

impl TcpEdgeTuningConfig {
    /// Returns the requested congestion control, or `None` to keep the kernel default.
    pub fn requested_congestion_control(&self) -> Option<&str> {
        self.congestion_control
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use clap_serde_derive::ClapSerde;

    use super::super::{LocalConfig, LosslessConfig};
    use super::*;

    #[test]
    fn tbp_is_disabled_and_tcp_edge_tuning_defaults_to_required_bbr() {
        let cfg = LocalConfig::default();

        assert_eq!(
            cfg.lossless_runtime_config.tbp,
            LosslessTbpConfig::default()
        );
        assert!(!cfg.tbp_enabled());
        assert_eq!(
            cfg.lossless_runtime_config.tbp.tree_mode,
            TbpTreeMode::Family
        );
        assert_eq!(cfg.lossless_runtime_config.tbp.fifo_cap_symbols, 262_144);
        assert_eq!(
            cfg.tcp_edge_tuning,
            TcpEdgeTuningConfig {
                congestion_control: Some("bbr".to_string()),
                require_congestion_control: true,
                notsent_lowat_bytes: 16_576,
                sndbuf_bytes: None,
                include_tcp_excess_inflight: false,
            }
        );
        assert_eq!(
            cfg.tcp_edge_tuning.requested_congestion_control(),
            Some("bbr")
        );
    }

    #[test]
    fn tbp_and_tcp_edge_tuning_parse_from_partial_toml_tables() {
        let opt: <LocalConfig as ClapSerde>::Opt = toml::from_str(
            r#"
            node_id = 3

            [lossless_runtime_config]
            default_block_size = 8192

            [lossless_runtime_config.tbp]
            enabled = true
            tree_mode = "generated"

            [tcp_edge_tuning]
            congestion_control = ""
            sndbuf_bytes = 4194304
            "#,
        )
        .expect("TBP config should parse");
        let cfg = LocalConfig::from(opt);

        assert!(cfg.tbp_enabled());
        assert_eq!(
            cfg.lossless_runtime_config.tbp.tree_mode,
            TbpTreeMode::Generated
        );
        assert_eq!(cfg.tcp_edge_tuning.requested_congestion_control(), None);
        assert!(cfg.tcp_edge_tuning.require_congestion_control);
        assert_eq!(cfg.tcp_edge_tuning.notsent_lowat_bytes, 16_576);
        assert_eq!(cfg.tcp_edge_tuning.sndbuf_bytes, Some(4_194_304));
        assert!(!cfg.tcp_edge_tuning.include_tcp_excess_inflight);
        assert_eq!(
            cfg.lossless_runtime_config.tbp.params,
            LosslessTbpParams::default()
        );
        assert!(cfg.lossless_runtime_config.tbp.directed_edges.is_empty());
        assert_eq!(cfg.lossless_runtime_config.tbp.peer_stall_timeout_ms, 5_000);
    }

    #[test]
    fn tbp_sessions_default_to_128_kib_blocks_unless_the_block_size_was_set() {
        let mut lossless = LosslessConfig::default();
        assert_eq!(lossless.tbp.default_block_size, 131_072);
        assert_eq!(lossless.effective_default_block_size(true), 131_072);
        assert_eq!(lossless.effective_default_block_size(false), 8500);
        lossless.default_block_size = 65_536;
        assert_eq!(lossless.effective_default_block_size(true), 65_536);
        assert_eq!(lossless.effective_default_block_size(false), 65_536);

        let opt: <LocalConfig as ClapSerde>::Opt = toml::from_str(
            r#"
            node_id = 1

            [lossless_runtime_config]
            default_block_size = 8500

            [lossless_runtime_config.tbp]
            enabled = true
            default_block_size = 262144
            "#,
        )
        .expect("TBP block size should parse");
        let cfg = LocalConfig::from(opt);
        assert_eq!(
            cfg.lossless_runtime_config
                .effective_default_block_size(true),
            262_144
        );
    }

    #[test]
    fn tbp_directed_edges_parse_as_node_id_pairs() {
        let opt: <LocalConfig as ClapSerde>::Opt = toml::from_str(
            r#"
            node_id = 1

            [lossless_runtime_config]
            default_block_size = 8192

            [lossless_runtime_config.tbp]
            enabled = true
            directed_edges = [[1, 2], [2, 3], [3, 2]]
            "#,
        )
        .expect("TBP directed edges should parse");
        let cfg = LocalConfig::from(opt);

        assert_eq!(
            cfg.lossless_runtime_config.tbp.directed_edges,
            vec![[1, 2], [2, 3], [3, 2]]
        );
        assert_eq!(
            cfg.lossless_runtime_config.tbp.tree_mode,
            TbpTreeMode::Family
        );
    }

    #[test]
    fn tbp_params_default_to_plan_values_and_parse_partial_tables() {
        let defaults = LosslessTbpParams::default();
        assert_eq!(defaults.report_period(), Duration::from_millis(5));
        assert_eq!(defaults.report_min_gap(), Duration::from_millis(1));
        assert_eq!(defaults.report_threshold(), 8);
        assert_eq!(defaults.v, 1024.0);
        assert_eq!(defaults.w_max, 65_536.0);
        assert_eq!(defaults.n_max, 64);

        let opt: <LocalConfig as ClapSerde>::Opt = toml::from_str(
            r#"
            node_id = 3

            [lossless_runtime_config]
            default_block_size = 8192

            [lossless_runtime_config.tbp]
            enabled = true

            [lossless_runtime_config.tbp.params]
            report_m = 16
            report_period_s = 0.01
            v_bytes = 8388608
            "#,
        )
        .expect("TBP params should parse");
        let cfg = LocalConfig::from(opt);
        let params = &cfg.lossless_runtime_config.tbp.params;
        assert_eq!(params.report_m, 16);
        assert_eq!(params.report_period(), Duration::from_millis(10));
        assert_eq!(params.v_bytes, Some(8 * 1024 * 1024));
        assert_eq!(params.report_min_s, defaults.report_min_s);
        assert_eq!(params.gamma, defaults.gamma);

        let zero_m = LosslessTbpParams {
            report_m: 0,
            report_period_s: -1.0,
            ..LosslessTbpParams::default()
        };
        assert_eq!(zero_m.report_threshold(), 1);
        assert_eq!(zero_m.report_period(), Duration::ZERO);
    }

    #[test]
    fn tbp_inbound_and_static_dispatch_params_parse() {
        let defaults = LosslessTbpParams::default();
        assert!(!defaults.inbound_backlog);
        assert_eq!(defaults.dispatch, TbpDispatch::Price);
        assert!(!defaults.dispatch.is_static());
        assert_eq!(
            defaults.static_window_symbols,
            DEFAULT_TBP_STATIC_WINDOW_SYMBOLS
        );

        let opt: <LocalConfig as ClapSerde>::Opt = toml::from_str(
            r#"
            node_id = 1

            [lossless_runtime_config]
            default_block_size = 8192

            [lossless_runtime_config.tbp]
            enabled = true

            [lossless_runtime_config.tbp.params]
            inbound_backlog = true
            dispatch = "static-weighted"
            static_weights = [11.95, 0.5, 3]
            static_window_symbols = 512
            price_path = true
            source_cap_symbols = 4
            virtual_queues = true
            eps_s = 0.25
            path_admission = true
            spt_oracle = true
            fast_edmonds = true
            pend_per_path = true
            rtt_age_bound = true
            sweep_polish = true
            price_delay = true
            straggle_frac = 0.05
            straggle_lag = 2.0
            straggle_catch = true
            eg_trees = 4
            eg_recover = true
            eg_rate_hold = true
            eg_batch = true
            eg_refresh_s = 0.001
            eg_rate_tau_s = 0.25
            eg_decode = true
            gamma_up = 0.25
            beta_once = true
            gain_share = 1.5
            gain_depth = 2.0
            gain_cong = 16.0
            gain_depth_up = true
            "#,
        )
        .expect("TBP params should parse");
        let params = LocalConfig::from(opt).lossless_runtime_config.tbp.params;
        assert!(params.price_path);
        assert_eq!(params.source_cap_symbols, 4);
        assert!(params.virtual_queues);
        assert_eq!(params.eps_s, 0.25);
        assert!(params.path_admission);
        assert!(!defaults.path_admission);
        assert!(params.spt_oracle);
        assert!(!defaults.spt_oracle);
        assert!(params.fast_edmonds);
        assert!(!defaults.fast_edmonds);
        assert!(params.pend_per_path);
        assert!(!defaults.pend_per_path);
        assert!(params.rtt_age_bound);
        assert!(!defaults.rtt_age_bound);
        assert!(params.sweep_polish);
        assert!(!defaults.sweep_polish);
        assert!(params.price_delay);
        assert!(!defaults.price_delay);
        assert_eq!(params.straggle_frac, 0.05);
        assert_eq!(defaults.straggle_frac, 0.0);
        assert_eq!(params.straggle_lag, 2.0);
        assert_eq!(defaults.straggle_lag, 0.0);
        assert!(params.straggle_catch);
        assert!(!defaults.straggle_catch);
        assert_eq!(params.eg_trees, 4);
        assert_eq!(defaults.eg_trees, 0);
        assert!(params.eg_recover);
        assert!(!defaults.eg_recover);
        assert!(params.eg_rate_hold);
        assert!(!defaults.eg_rate_hold);
        assert!(params.eg_batch);
        assert!(!defaults.eg_batch);
        assert_eq!(params.eg_refresh_s, 0.001);
        assert_eq!(defaults.eg_refresh_s, 0.0);
        assert_eq!(params.eg_rate_tau_s, 0.25);
        assert_eq!(defaults.eg_rate_tau_s, 0.0);
        assert!(params.eg_decode);
        assert!(!defaults.eg_decode);
        assert_eq!(params.gamma_up, 0.25);
        assert_eq!(defaults.gamma_up, 0.0);
        assert!(params.beta_once);
        assert!(!defaults.beta_once);
        assert_eq!(params.gain_share, 1.5);
        assert_eq!(defaults.gain_share, 0.0);
        assert_eq!(params.gain_depth, 2.0);
        assert_eq!(defaults.gain_depth, 0.0);
        assert_eq!(params.gain_cong, 16.0);
        assert_eq!(defaults.gain_cong, 0.0);
        assert!(params.gain_depth_up);
        assert!(!defaults.gain_depth_up);
        assert!(!defaults.price_path);
        assert_eq!(defaults.source_cap_symbols, u64::MAX);
        assert!(!defaults.virtual_queues);
        assert_eq!(defaults.eps_s, 0.0);
        assert!(params.inbound_backlog);
        assert_eq!(params.dispatch, TbpDispatch::StaticWeighted);
        assert!(params.dispatch.is_static());
        assert_eq!(params.static_weights, vec![11.95, 0.5, 3.0]);
        assert_eq!(params.static_window_symbols, 512.0);
        for (name, dispatch) in [
            ("price", TbpDispatch::Price),
            ("static-equal", TbpDispatch::StaticEqual),
        ] {
            let parsed: LosslessTbpParams =
                toml::from_str(&format!("dispatch = \"{name}\"")).expect("dispatch parses");
            assert_eq!(parsed.dispatch, dispatch);
        }
    }

    #[test]
    fn checked_in_example_configs_still_parse_without_tbp_tables() {
        let examples = concat!(env!("CARGO_MANIFEST_DIR"), "/../examples");
        for relative in [
            "multicast-docker/configs/node-source.toml",
            "multicast-docker/configs/node-receiver-a.toml",
            "multicast-docker/configs/node-receiver-b.toml",
        ] {
            let path = format!("{examples}/{relative}");
            let Ok(content) = std::fs::read_to_string(&path) else {
                continue;
            };
            let opt: <LocalConfig as ClapSerde>::Opt = toml::from_str(&content)
                .unwrap_or_else(|e| panic!("{relative} should still parse: {e}"));
            let cfg = LocalConfig::from(opt);
            assert!(!cfg.tbp_enabled(), "{relative} must keep TBP disabled");
            assert_eq!(cfg.tcp_edge_tuning, TcpEdgeTuningConfig::default());
        }
    }

    #[test]
    fn validate_tbp_requires_tcp_transport() {
        let mut cfg = LocalConfig {
            protocol: Protocol::Quic,
            ..Default::default()
        };
        assert_eq!(cfg.validate_tbp(), Ok(()), "disabled TBP must not validate");

        cfg.lossless_runtime_config.tbp.enabled = true;
        let err = cfg
            .validate_tbp()
            .expect_err("TBP over QUIC must be rejected");
        assert_eq!(
            err,
            TbpConfigError::RequiresTcp {
                protocol: Protocol::Quic
            }
        );
        assert!(err.to_string().contains("requires the TCP transport"));

        cfg.protocol = Protocol::Udp;
        assert!(cfg.validate_tbp().is_err());

        cfg.protocol = Protocol::Tcp;
        assert_eq!(cfg.validate_tbp(), Ok(()));
    }
}
