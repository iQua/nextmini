---
title: "Namespace Lossless Example"
description: "Runs one lossless file transfer per invocation through namespace mode and verifies matching hashes."
---

This example is a small Linux-only harness for the lossless session subsystem. It starts the controller locally, runs the dataplane in namespace mode, sends a real file from one source to a generated receiver set, and verifies that every receiver wrote the same bytes as the sender.

Unlike [Namespace Flow Example](/docs/examples/networking/ns-flow), this example is dedicated to one end-to-end lossless transfer per run. It does not modify the existing `ns-flow` workload or its Docker-driven workflow.

## Linux prerequisites

- Linux host with `iproute2`, `iptables`, and `sudo`
- Python 3.11 or newer
- local Postgres bootstrapped with `bash utils/start-database.sh`
- Rust toolchain unless you already have built `controller` and `nextmini` release binaries

If you reuse an existing `nextmini-database` container, it must publish host port `5432`; the controller connects from the host to `127.0.0.1:5432`.

## Run one transfer

From the repository root:

```bash
./examples/ns-lossless/run.sh --case plain-1r
```

If `--case` is omitted, `run.sh` defaults to `plain-1r`. A named case or one-off parameterized run executes one transfer. Sweep options execute many transfers sequentially and write one artifact set per generated case directory.

At the end of each successful run, the verifier prints a receiver throughput summary in Gbit/s with receiver min/avg/max goodput across the receiver set.

Receiver throughput starts when each receiver completes its first logical block and stops when that receiver completes the full object. This excludes manifest/READY setup time and makes the printed `avg_gbps` line the cleanest receiver-side throughput summary for multi-receiver runs.

The script escalates to `sudo` itself for the namespace setup. Running it without `sudo` avoids root `PATH` issues with user-local Rust installs in `~/.cargo/bin`.
The generated dataplane config also enables host bridge `FORWARD` rules automatically so namespace
nodes can reach each other on hosts where `bridge-nf-call-iptables=1`.

`run.sh` expects `127.0.0.1:3000` to be free for the local controller. If another controller or container is already listening on that port, stop it before starting a case.

Named case presets:

- `plain-1r`
- `fec-1r` (RaptorQ)
- `fec-2r-block` (RaptorQ)
- `fec-2r-symbols` (RaptorQ)
- `raptorq-2t-2r-k2400`

Run one custom case without editing the script:

```bash
./examples/ns-lossless/run.sh --mode fec --trees 3 --receivers 20
```

For custom runs, `--mode` defaults to `fec` when omitted. FEC runs use RaptorQ. `plain` mode is only valid with `--trees 1`.
Use `--packet-processors`, `--channel-capacity`, and `--queue-capacity` to exercise different namespace dataplane concurrency settings without editing the generated config.

Run the two sweep families you asked for:

```bash
./examples/ns-lossless/run.sh --tree-sweep-max 10 --receiver-sweep-max 100
```

That command runs in `fec` mode and uses the script defaults of `20` receivers for the tree sweep and `3` trees for the receiver sweep. Override them with `--tree-sweep-receivers`, `--receiver-sweep-trees`, `--block-size`, `--symbols-per-block`, `--payload-size`, `--receive-timeout-ms`, `--packet-processors`, `--channel-capacity`, `--queue-capacity`, or `--status-timeout-seconds` if needed.

Use `--receive-timeout-ms` to override the generated integration session completion timeout (default: `120000`). This is separate from `--status-timeout-seconds`, which controls how long the shell runner waits for case status files.

Run only one sweep family:

```bash
./examples/ns-lossless/run.sh --tree-sweep-max 10
./examples/ns-lossless/run.sh --receiver-sweep-max 100
```

The generated topology uses one source node, two relay nodes per tree, and then a shared receiver fanout. Total namespace nodes per run are `1 + (2 * trees) + receivers`.

Use `--no-build` to reuse existing release binaries:

```bash
./examples/ns-lossless/run.sh --case fec-2r-symbols --no-build
```

## Tree Backpressure

Tree Backpressure (TBP) uses receiver reports to choose a multicast tree for each RaptorQ symbol. Trees that use the same directed edge share a TCP data connection. Control messages travel separately. A source can reduce the window on a congested tree while it looks for a better route.

Run a 4 MiB transfer to two receivers from the repository root. Use a disposable PostgreSQL instance because the controller initializes its tables on startup.

```bash
./examples/ns-lossless/run.sh --mode fec --lossless-mode tbp-generated \
  --tbp-profile v5 --trees 2 --receivers 2 --block-size 131072 \
  --symbols-per-block 16 --payload-size 4194304
```

Here `--trees 2` builds two relay paths in the example topology. The sender discovers its own trees over the directed edges. Check the receiver hashes at the end of the run and inspect `dataplane-config.toml` in the case directory for the effective settings.

| `--lossless-mode` | Scheduling policy |
| --- | --- |
| `fec` (default) | Round-robin over the configured trees, skipping blocked sends |
| `tbp-generated` | Discover trees online and adapt each tree's window to queue feedback |
| `tbp-family` | Adapt windows and symbol placement on a fixed tree family |
| `tbp-static-equal` | Fixed windows and equal shares on the same TBP transport |
| `tbp-static-lp` | Fixed windows and shares from the tree weights in `--solution-json` |

The optional `v5` profile loads `examples/ns-lossless/tbp-v5.toml` and defaults to CUBIC. It prices a tree by the most backlogged source-to-receiver path. The online search considers up to 32 candidates every 50 ms and keeps at most 64 active trees. Use `--tbp-param gen_period_s=0.1` to change the search interval or `--congestion-control bbr` to select BBR on a host that supports it. Without a profile, TBP uses the controller's built-in parameters and defaults to BBR in this harness.

Three optional settings are off in the v5 profile. Pass each setting with `--tbp-param`.

- `fast_edmonds=true` selects the faster minimum-arborescence implementation for large overlays. Ties may produce different trees of the same cost.
- `gain_cong=16.0` counts only links with at least 16 queued symbols when computing the depth cap on window changes.
- `gain_depth_up=true` applies that cap to window increases alone.

To run a transfer test without namespace setup, run `cargo test --locked -p nextmini --lib generated_v5_profile_delivers_exactly`. The test uses local TCP sockets and checks the decoded payload. See `examples/ns-lossless/TBP_MATRIX.md` for capacity schedules, loss scenarios, and comparisons with fixed trees.

## Manual validation and triage

The namespace reproducer is intentionally a manual validation path because it requires `sudo` for namespace setup and cleanup. A representative plain-mode stress run is:

```bash
./examples/ns-lossless/run.sh \
  --mode plain \
  --trees 1 \
  --receivers 5 \
  --payload-size $((64*1024*1024)) \
  --block-size $((8*1024))
```

The generated artifact directory for that invocation is:

```bash
examples/ns-lossless/artifacts/custom-plain-1t-5r-b8192-s32-p1-c2048-q2048
```

For repeat runs, add `--no-build` once `target/release/controller` and `target/release/nextmini` are already current.

On success, `examples/ns-lossless/verify_hashes.py` reports matching receiver hashes and prints the receiver throughput summary. A clean pass looks like this:

- `artifacts/source-1.status` contains `ok`
- all five `artifacts/receiver-*.status` files contain `ok`
- `python3 examples/ns-lossless/verify_hashes.py examples/ns-lossless/artifacts/custom-plain-1t-5r-b8192-s32-p1-c2048-q2048/artifacts` succeeds

When a run fails or times out, inspect the per-run artifact directory without adding the namespace command to CI:

```bash
case_dir=examples/ns-lossless/artifacts/custom-plain-1t-5r-b8192-s32-p1-c2048-q2048
rg -n "^(ok|error:)" "$case_dir"/artifacts/*.status
rg -n "Lossless plain sender processed round feedback|session dropped inbound frame|timed out waiting for completion" \
  "$case_dir"/dataplane.log
rg -n "Integration test (source|receiver) finished successfully|timed out" \
  "$case_dir"/controller.log
perl -ne 'print if /Lossless sender|Lossless receiver|PlainStatus|timed out/' \
  "$case_dir"/dataplane.log
```

The `*.status` files tell you whether the source or any receiver timed out. The `dataplane.log` queries above isolate the plain-mode round-feedback path, late-frame replay warnings, and session timeout lines that are most useful when verifying convergence regressions.

## What varies between cases

- plain or FEC mode
- receiver count
- tree count
- `block_size`
- symbol geometry through `symbols_per_block`

## Artifacts

Per-run outputs are written under `examples/ns-lossless/artifacts/<case-name>/`. Sweep runs create one directory per generated case name:

- `payload.bin`
- `artifacts/source.bin`
- `artifacts/source.bin.sha256`
- `artifacts/receiver-<node>.bin`
- `artifacts/receiver-<node>.bin.sha256`
- `artifacts/source-1.status`
- `artifacts/receiver-<node>.status`
- `artifacts/source-1.metrics`
- `artifacts/receiver-<node>.metrics`
- `controller.log`
- `dataplane.log`
- `controller-config.toml`
- `dataplane-config.toml`

The verifier compares every receiver artifact against `artifacts/source.bin` and fails on any missing file, non-`ok` status, size mismatch, SHA256 mismatch, or malformed/missing throughput metrics file. Each `*.metrics` file stores the transfer payload size, elapsed seconds, and derived throughput in Gbit/s for that node. Receiver-side durations begin at the first completed logical block and end when the receiver finishes the object.

## Cleanup

The runner performs best-effort cleanup automatically, including failure paths. If you need to clean up manually:

```bash
sudo ./examples/ns-lossless/cleanup.sh --config examples/ns-lossless/artifacts/plain-1r/dataplane-config.toml
```
