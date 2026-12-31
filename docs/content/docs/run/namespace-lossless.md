---
title: "One file to many receivers"
description: "One script runs a lossless transfer with any number of trees and receivers, and compares the checksums."
---

[Chapter 1](/docs/how-it-works/trees) sent a file to two receivers over two trees. Does it also work with 20 receivers and 10 trees? With 100 receivers? And how can you be sure that each of them has exactly the same file?

This finished experiment in [namespace mode](/docs/run/namespace-mode) answers it with one command for each case. One source sends a file to one or more receivers. Each node runs in its own Linux network namespace, and the controller runs on the machine itself. After the transfer a script compares the checksum of every copy with the original.

The networks look like the five nodes, only longer and wider. Each tree has two relays, one behind the other, and the second one makes a copy for every receiver:

**nodes = 1 source + 2 × trees + receivers**

One tree and one receiver are 4 nodes. Three trees and 100 receivers are 107.

## What you need

- The [steps before you start](/docs/install#before-you-start), on a Linux machine where you can use `sudo`.
- `ip`, `iptables` and Python 3. On Debian and Ubuntu: `sudo apt-get install -y iproute2 iptables python3`.
- [Rust](https://rustup.rs) 1.100 or newer, a C compiler and the OpenSSL headers, because this example builds on the machine itself. On Debian and Ubuntu: `sudo apt-get install -y build-essential pkg-config libssl-dev`.

Check them:

```bash
rustc --version
ip -V
sudo iptables --version
```

The first build takes about 3 minutes. Then a case takes a few seconds, and both sweeps together take about 10 minutes.

## Run one transfer

In terminal 1, start the case `plain-1r`: one receiver and one tree without coding. Use your normal user, not `sudo`. The script asks for your password when it needs root.

```bash
cd ~/nextmini
./examples/ns-lossless/run.sh --case plain-1r
```

The script builds the controller and Nextmini, starts PostgreSQL in the container `nextmini-database` on port 5432, runs the transfer and checks the files. The command returns when it is done.

## Check the result

The last lines look like this:

```text
VERIFICATION PASSED: artifacts sha256=d30eb241f95e7c37c033251a78eae1610ac9b02dc99625442158180d35818c1b
PERFORMANCE receivers count=1 min_gbps=113.102794 avg_gbps=113.102794 max_gbps=113.102794 slowest_node=4 fastest_node=4
Case plain-1r completed successfully.
```

`VERIFICATION PASSED` and the last line must appear. The checksum is the same in every run, because the file is always the same pattern of bytes. It changes only with the size of the file.

The rate counts from a receiver's first complete block to its last, without the setup. This file has only 256 KB, so that moment is much too short for a useful rate, and 113 Gbit/s means nothing. The larger cases below give rates that you can compare.

You can check the files again at any time:

```bash
python3 examples/ns-lossless/verify_hashes.py examples/ns-lossless/artifacts/plain-1r/artifacts
```

## Run the other cases

All commands run in terminal 1 from `~/nextmini`. A case doesn't need a cleanup before it: each one starts the controller with an empty database.

The named cases use RaptorQ coding with one or two receivers and one or two trees. `--no-build` uses the programs from the first run.

```bash
./examples/ns-lossless/run.sh --case fec-1r --no-build
./examples/ns-lossless/run.sh --case fec-2r-block --no-build
./examples/ns-lossless/run.sh --case fec-2r-symbols --no-build
./examples/ns-lossless/run.sh --case raptorq-2t-2r-k2400 --no-build
```

Choose your own numbers of trees and receivers. The mode is `fec` unless you say `--mode plain`, which allows one tree only.

```bash
./examples/ns-lossless/run.sh --mode fec --trees 3 --receivers 20 --no-build
```

For 20 receivers this took two seconds on our machine, with the start and the end of 27 nodes. Now send 64 MB without coding to five receivers:

```bash
./examples/ns-lossless/run.sh --mode plain --trees 1 --receivers 5 --payload-size $((64*1024*1024)) --block-size $((8*1024)) --no-build
```

Run both sweeps, 110 transfers in all. The first uses 1 to 10 trees with 20 receivers, the second 1 to 100 receivers with 3 trees.

```bash
./examples/ns-lossless/run.sh --tree-sweep-max 10 --receiver-sweep-max 100 --no-build | tee sweep.txt
grep -c "VERIFICATION PASSED" sweep.txt
```

The count is `110`. A sweep stops at the first case that fails, and the last lines of its output name it.

Leave out one of the two options to run only the other sweep.

## Change it

`./examples/ns-lossless/run.sh --help` lists all options and defaults. These change what a case does:

- `--trees`, `--receivers`, `--payload-size`, `--block-size` and `--symbols-per-block` set the transfer. A run has `1 + 2 × trees + receivers` nodes: the source, two relays per tree and the receivers.
- `--tree-sweep-receivers` and `--receiver-sweep-trees` set the fixed number in a sweep.
- `--tc-profile` and the other `--tc-*` options limit the relay links. With the `solution-*` profiles, a link may send up to 5 ms of its rate at once. `--calibration` runs without limits.
- `--solution-json` takes the trees from a solver's result. `--synthetic-payload` creates the data inside Nextmini and writes no large files.
- `--receive-timeout-ms` (120000) limits a transfer. `--status-timeout-seconds` limits how long the script waits for the result files.
- `--cpu-ceiling-pct` (75) marks a run invalid if the machine used more CPU.
- `--packet-processors`, `--channel-capacity` and `--queue-capacity` apply to ordinary packets, not to these transfers. A transfer has a [stream of its own](/docs/reference/lossless) per hop, and `queue_records` in `[lossless_runtime_config]` sets its queue.

## Where the results are

Each case writes into `examples/ns-lossless/artifacts/<case-name>/`. A case with your own numbers gets a name such as `custom-plain-1t-5r-b8192-s32-p1-c2048-q2048`. A second run of a case replaces its files.

- `payload.bin`
- `artifacts/source.bin`
- `artifacts/source.bin.sha256`
- `artifacts/receiver-<node>.bin`
- `artifacts/receiver-<node>.bin.sha256`
- `artifacts/source-1.status`
- `artifacts/receiver-<node>.status`
- `artifacts/source-1.metrics`
- `artifacts/receiver-<node>.metrics`
- `cpu-utilization.csv`
- `cpu-validity.json`
- `controller.log`
- `dataplane.log`
- `controller-config.toml`
- `dataplane-config.toml`

The verifier compares every receiver artifact against `artifacts/source.bin` and fails on any missing file, non-`ok` status, size mismatch, SHA256 mismatch, or malformed/missing throughput metrics file. Each `*.metrics` file stores the transfer payload size, elapsed seconds, and derived throughput in Gbit/s for that node. Receiver-side durations begin at the first completed logical block and end when the receiver finishes the object.

## When a case fails

Look into the folder of the case. The `*.status` files hold `ok` or the cause.

```text
case_dir=examples/ns-lossless/artifacts/plain-1r
grep -nE "^(ok|error:)" "$case_dir"/artifacts/*.status
grep -nE "Lossless transfer ended|Transfer ended|timed out" "$case_dir"/dataplane.log
```

The sender's line `Lossless transfer ended` lists the nodes that finished and those that were lost. Each line `Lossless transfer tree` gives the records, the extra symbols and the seconds spent waiting for room. `tools/compare_results.py` lists them by transfer and tree under `log_counters.trees`. Set `RUST_LOG=debug` before a run for more detail.

If you interrupted the script, stop what it started. The command does nothing if the case has ended.

```bash
sudo ./examples/ns-lossless/cleanup.sh --config examples/ns-lossless/artifacts/plain-1r/dataplane-config.toml
```

## Clean up

The database keeps running for the next case. In terminal 1, remove it with its data, then the results, which belong to root:

```bash
docker rm --force --volumes nextmini-database
sudo rm -r examples/ns-lossless/artifacts
rm -f sweep.txt
```

Check that nothing is left. The first command prints `No Nextmini devices are left.`, the second prints nothing.

```bash
ip -brief link | grep "^nm" || echo "No Nextmini devices are left."
git status --short
```

## What to remember

- One command starts the network, sends the file and compares the checksums of all copies.
- The number of nodes is 1 + 2 × trees + receivers.
- Use a large file when you want a rate. A small one only shows that the transfer is correct.
