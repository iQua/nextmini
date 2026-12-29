# TBP test matrix

For a single transfer, start with the [namespace example](../../docs/content/docs/examples/networking/ns-lossless.md#tree-backpressure).

`tbp_matrix.sh` calls `run.sh` for one case at a time and collects compact results. `tools/summarize_runs.py` renders them as tables. Run the matrix as root (or pass `--sudo`) on a Linux host with release binaries already built. It passes `--no-build` and honours `CONTROLLER_BIN` and `NEXTMINI_BIN` like `run.sh`.

```bash
# Print the run.sh command lines. Nothing is executed or written.
examples/ns-lossless/tbp_matrix.sh --solution-json solution.json --k1-solution-json relay.json \
  --plans-dir capacity_plans --baseline-bin target/release/nextmini --out-dir collected --dry-run

# Run two suites with the tuned parameters.
sudo -E examples/ns-lossless/tbp_matrix.sh --solution-json solution.json --plans-dir capacity_plans \
  --out-dir collected --suites "nominal mismatch" --tbp-profile tuned --ccs cubic

# Write collected/summary.json and collected/INDEX.md.
python3 examples/ns-lossless/tools/summarize_runs.py collected
```

## Inputs

`--solution-json` is a solver solution with a scenario (edges, capacities, node budgets), trees and tree weights. `tools/tree_packing.py scenario-relays --budget-mbps N` creates one for a random relay overlay. `pack` recomputes the trees of an existing scenario. The matrix needs node budgets in the scenario.

`--k1-solution-json` is a second scenario for the `k1` suites, for example one whose source reaches every receiver through a single relay.

`--plans-dir` holds capacity plans as `<name>/plan.json`. `tools/tree_packing.py plan-mismatch` and `plan-switching` generate them from a solution. The tool needs SciPy.

## Suites

| Suite | What it runs |
| --- | --- |
| `nominal` | The capacities of the scenario |
| `mismatch` | Capacities that differ from the ones the trees were planned for (plans `m1d`, `m2d`, `m3d`) |
| `switching` | Capacities that change during the transfer (plans `s10d2`, `s100d2`) |
| `loss` | Data loss from 0.01% to 0.5%, with and without the same loss on control traffic |
| `k1`, `k1big` | The scenario in `--k1-solution-json`, with a normal and a large payload |
| `big` | A large payload with edge queues of one and three bandwidth-delay products |
| `baseline` | The ordinary FEC sender over the same scenarios. Needs `--baseline-bin` |

A suite without its inputs is logged as `SKIP`. `--suites` selects suites and `--only "GLOB ..."` selects single run IDs. See `tbp_matrix.sh --help` for payload sizes, repetitions and dataplane settings.

`--modes` replaces the TBP senders of the `nominal`, `mismatch`, `switching`, `k1` and `k1big` suites (default `tbp-family tbp-generated`). `--ccs` replaces their congestion controls and those of `loss` (default `bbr cubic`, `k1big` always uses BBR). `--tbp-profile tuned` loads [the tuned parameters](tbp-tuned.toml) in every TBP run and `--tbp-param KEY=VALUE` (repeatable) overrides single ones. The baseline runs ignore both.

`tbp-static-equal` and `tbp-static-lp` are fixed-tree baselines on the TBP transport. They send over the trees of the solution with fixed windows (`static_window_symbols`, 4096 symbols in total by default) and no prices. The first splits the symbols equally among the writable trees and the second in proportion to the tree weights.

## Emulated hosts

Each node gets its own group of `min(4, CPUs / nodes)` CPUs for its process and for packets received on its link. TCP buffers in every node can grow to 32 MiB, so one long path is not limited by the kernel default. Host settings do not change. `testbed-parity.json` records these settings and the shaping of each case. `run.sh --tcp-buf-max 0` keeps the kernel buffer limits.

## Results

Each case writes `<out-dir>/<run-id>/` with metrics, `comparison.json`, `cpu-validity.json`, `testbed-parity.json`, both generated configurations, extracts of the logs and `run-meta.json`. Payload files are removed. `<out-dir>/matrix.log` has a START and an END line for each case.

Rates are decimal Mbit/s, payload size over time. `transfer` measures from the startup quorum to the sender's summary in the TBP log. The mismatch and switching tables also show the percentage of the plan's `reference_mbps`.

To sample the sockets and CPU use of chosen nodes while a case runs, start this as root before the case.

```bash
python3 examples/ns-lossless/tools/node_sampler.py --matrix-dir collected \
  --run-id tbp_nom500_generated_cubic_r1 --nodes 1,2 --out sample
```
