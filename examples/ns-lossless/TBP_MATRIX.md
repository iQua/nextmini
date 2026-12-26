# TBP validation matrix

For a single transfer, start with the [namespace example](../../docs/content/docs/examples/networking/ns-lossless.md#tree-backpressure).
Use `--tbp-profile v5 --ccs cubic` to load [the v5 parameters](tbp-v5.toml) for each TBP sender
in the nominal and switching suites. The matrix supplies its own congestion controls.
Explicit `--tbp-param KEY=VALUE` entries override the profile. Legacy runs keep their own settings.

`tbp_matrix.sh` runs the TBP validation matrix by calling `run.sh` strictly one case at a time
(`--no-build`), collects compact artifacts, and `tools/summarize_runs.py` renders the results.
Run it as root (or pass `--sudo`) on the Linux testbed; `CONTROLLER_BIN` / `NEXTMINI_BIN` are honored as in `run.sh`.

```bash
# Preview the run.sh command lines (nothing is executed or written):
examples/ns-lossless/tbp_matrix.sh --solution-json k0.json --k1-solution-json k1.json \
  --plans-dir capacity_plans --baseline-bin /path/to/legacy/nextmini --out-dir collected --dry-run

# Real run (subset of suites, 2 nominal reps):
sudo -E env CONTROLLER_BIN=... NEXTMINI_BIN=... examples/ns-lossless/tbp_matrix.sh \
  --solution-json k0.json --plans-dir capacity_plans --out-dir collected --suites "nominal mismatch" --reps 2

python3 examples/ns-lossless/tools/summarize_runs.py collected   # -> collected/summary.json, INDEX.md
```

Suites: `nominal` (family/generated x bbr/cubic), `mismatch` (plans m1d m2d m3d via `--edge-capacities-json`),
`switching` (s10d2 s100d2 via `--capacity-schedule-json`), `loss` (`--data-loss-pct`, control loss 0 and coupled),
`k1` (needs `--k1-solution-json`; family/generated x BBR `--k1-reps` and CUBIC `--k1-cubic-reps`), `baseline`
(legacy `--mode fec`, needs `--baseline-bin`; processors/channel/queue 55/1/1), `big` (large payload, 1-BDP/3-BDP
buffers), `k1big` (K1 at `--k1-big-mib`, family/generated BBR). Suites lacking inputs are logged as SKIP. Payload
sizes are overridable (`--nominal-mib`, `--mismatch-mib`, `--switching-mib`, `--loss-mib`, `--k1-mib`, `--big-mib`,
`--k1-big-mib`). `--only "GLOB ..."` runs just the matching run ids (e.g. `--only pa_mis_m1d_family_bbr`).
`--modes "..."` replaces the senders of the nominal, mismatch, switching, k1 and k1big suites (default
`tbp-family tbp-generated`), `--ccs "..."` their congestion controls, and `--tbp-param KEY=VALUE` (repeatable) adds a
TBP parameter to every tbp-* run, e.g. `--tbp-param inbound_backlog=false`. The static baselines
`tbp-static-equal` and `tbp-static-lp` run the same data plane over the planner's trees with fixed windows
(`static_window_symbols`, default 4096 symbols in total) and an equal or planner-weighted split of the symbols
across the writable trees, without prices; `tbp-static-lp` reads the tree `weight`s of the solution JSON.
Node CPU groups (veth RPS + taskset) are `min(4, nproc --all / n_nodes)` CPUs wide and disjoint;
`testbed-parity.json` records `rps_group_width` and `cpu_groups`. Every node netns gets
`net.ipv4.tcp_wmem = tcp_rmem = 4096 131072 33554432` (`tools/set_tcp_buffers.sh`, before the controller starts,
readback in `tc-profile.txt`; host sysctls untouched) so one long-RTT trunk is not capped by the 4 MiB kernel
default; `run.sh --tcp-buf-max 0` keeps the kernel defaults. `testbed-parity.json` records `tcp_buf_max`.

Each case writes `<out-dir>/<run-id>/` (metrics, comparison.json, cpu-validity.json, cpu-utilization.csv,
testbed-parity.json, dataplane-config.toml, capacity-player.json, dataplane-key.log, harness-stdout.tail.log,
run-meta.json; payload `*.bin` removed) and appends START/END lines to `<out-dir>/matrix.log`.
Only the case's own `run.sh` artifact dir and `<out-dir>/<run-id>` are removed.

Rates are decimal Mbit/s = payload*8/1e6/T. `transfer` uses the TBP sender log window from
"reached the startup quorum" to "Lossless TBP sender summary". Mismatch/switching tables also show
percent of the plan's `reference_mbps` (recorded in run-meta.json).
Tests: `python3 -m pytest examples/ns-lossless/tests/test_summarize_runs.py -q`.
