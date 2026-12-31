---
title: "Spring: reproduce the figures"
description: "Repeat the evaluation of the paper on one machine: the planner study, buffer sizes, relays and a tree that slows down."
---

A paper shows a curve. Would your machine draw the same one?

The example folder has the measurements behind Figures 3 to 7 of the paper, the programs that made them, and a command for each figure that runs on one machine. You can redraw the published figures in seconds, or repeat the transfers and compare.

You need the same things as for [the first page](/docs/studies/spring#what-you-need). Figures 6 and 7 need [real machines](/docs/studies/spring-machines).

## Reproduce the figures

Run each command in terminal 1 from the same folder. The times are from a machine with 4 arm64 cores.

| Command | What it does | Time |
| --- | --- | ---: |
| `python -m unittest discover` | 44 tests of the planner, the workers and the published numbers | seconds |
| `plot.py` | five SVG files in `figures/`, drawn from the measurements in `data/` | seconds |
| `replay.py planner` | solves the 200 networks of Figure 3 | 2 minutes |
| `replay.py fig4` | Figure 4 with three buffer sizes, 18 transfers | 6 minutes |
| `replay.py fig5a` | Figure 5a, 9 relay counts with 3 transfers each | 8 to 14 minutes |
| `replay.py fig5b` | Figure 5b, 4 rates and 2 methods with 3 transfers each | 37 minutes |

1. Run the tests. The last line is `OK`.

   ```bash
   cd ~/nextmini/examples/spring
   uv run python -m unittest discover
   ```

2. Draw the published figures.

   ```bash
   uv run --extra plots plot.py
   ls figures
   ```

3. Replay the planner study. It ends with a table of the solve times and fails if one of the 200 rates differs.

   ```bash
   uv run replay.py planner --jobs 8
   ```

4. Replay Figure 4 with three of its nine buffer sizes and one transfer each. Without the two options it runs all 162 transfers.

   ```bash
   uv run replay.py fig4 --buffers 1 16 256 --repeats 1
   ```

5. Replay Figure 5a.

   ```bash
   uv run replay.py fig5a
   ```

6. Replay Figure 5b.

   ```bash
   uv run replay.py fig5b
   ```

Each transfer prints its rate, `SHA-256 match` and its drops. The checksums must match. The rates depend on the machine, so use a quiet one when you compare them with the published values.

The replays print to the terminal and change no file. To keep a result, add `| tee result.txt`. `git status --short .` shows what you have left in the folder.

The tests need neither Docker nor a commercial solver. The following paths are relative to `examples/spring/` unless marked otherwise.

| Paper | Files | What to look for |
| --- | --- | --- |
| Sections I and II, Figure 1, Table I | This guide, `node.py`, `wan.py` | The architecture and comparison with prior work have no measurement series. |
| Sections III and IV A–B | `cflow_steiner_decompose.py`, `plan.py`, `network.json`, `test_planner.py` | The bound, tree packing, realization check and export. |
| Sections IV C–D, Figure 2 | `node.py`, `test_node.py`, repository path `dataplane/src/node/transfer/` | The handshake, symbol scheduling, feedback and decoding diagram. |
| Section V A–B, Figure 3 | `study.py`, `data/overlays.json`, `data/fig3-planner.csv` | Median solve time, tree count and rate for each size and forwarding policy. |
| Section V C, Figure 4 | `data/local.json`, `data/fig4-buffers.csv` | Pruning, buffer size, throughput and extra symbols. |
| Sections V D–E, Figure 5 | `data/local.json`, `data/fig5-local.csv`, `links.py` | Relay scaling in panel a and the two-tree slowdown in panel b. |
| Section V F, Figure 6 | `data/fig6-wan-settings.csv`, `inventory.example.toml` | Wide-area pruning and relay counts. |
| Section V F, Figure 7 | `data/fig7-wan-delivery.csv`, `wan.py` | Fixed topologies, Cloudcast and delivery of a policy version. |

`test_results.py` checks the paper's numbers. `plot.py` draws each measured figure from its matching CSV. Empty cells indicate an inapplicable or unrecorded quantity. Throughput is the file size in bits divided by the longest worker payload interval, from the first accepted symbol to reconstruction of all blocks. Setup and SHA-256 verification fall outside that interval. The demo and the replays take each worker's `receiver_mbps` from Nextmini's log instead. It covers the time from the first block written to the file until the file is complete, and doesn't count that first block.

## Planner study

In Figure 3, the 50 stored capacity assignments pair ten draws at each of 4, 6, 8, 10 and 12 workers. Wide-area rates came from a lognormal distribution with median 200 Mbps, clipped to 20–1,000 Mbps. Each trainer-to-relay link equals the sum of that relay's outgoing rates (Eq. 8).

The study enables direct links alone, four egress relays, worker forwarding, or both kinds of forwarding. It retains the same capacity wherever the same edge appears. The plot omits the direct-only star. With 12 workers, the recorded median rates are 52 Mbps for the star, 2.19 Gbps with worker forwarding and 3.07 Gbps with both. The last configuration took a median of 7.32 seconds with Gurobi pricing.

The HiGHS replay checks every one of the 200 networks against both recorded rates with a relative tolerance of 0.000001. It reports the largest differences and median and maximum solve times by size. Optimal trees can differ. Use 1 to 24 processes. Each solver uses one thread.

## Single-machine transfers

Figures 4 and 5 use TCP and HTB in a separate Linux network namespace for each node. Figures 4 and 5a also use an IFB (Intermediate Functional Block), a virtual interface that lets Linux limit incoming traffic. In both experiments, Compose sets the TCP send and receive buffer maxima to 128 KiB per connection on every node. Figure 5b and the demo use the system defaults.

Each run sends 500 MiB. RaptorQ divides the file into 128 KiB source blocks of 16 symbols each. The block size, the TCP buffers and the application queue capacity C are separate settings.

Each setting has three transfers by default. Run them sequentially on a quiet host. The optional `--max-load 8` waits until the one-minute load average is at most 8 and prints `uptime` before each transfer. Choose a limit that suits the host.

**Figure 4.** Seven workers and three relays start with 44 trees. Omit both flags from the command above for the full 162 transfers. Thresholds of 0, 1, 5, 10, 20 and 30 Mbps retain 44, 42, 37, 31, 21 and 14 trees. Each uses buffer capacities C of 1 through 256 symbols in powers of two at every node. At C = 1, pruning below 5 Mbps retained 98.3% of the planned rate and raised mean throughput from 741 to 763 Mbps. At the same threshold and C = 256, throughput fell to 594 Mbps.

**Figure 5a.** The replay uses the original trees for seven workers, C = 1 and a 5 Mbps pruning threshold. The table compares the paper's results with a replay on a 24-thread desktop. Both measured columns give the mean of three transfers per relay count.

| Relays | Planned Mbps | Paper Mbps | Replay Mbps |
| --- | ---: | ---: | ---: |
| 0 | 722.2 | 544.6 | 568.3 |
| 1 | 759.4 | 560.7 | 594.0 |
| 2 | 908.5 | 737.5 | 739.5 |
| 3 | 977.5 | 766.1 | 772.1 |
| 4 | 1160.1 | 839.4 | 853.1 |
| 5 | 1247.9 | 840.1 | 849.6 |
| 6 | 1381.8 | 876.0 | 881.2 |
| 7 | 1577.6 | 873.8 | 884.1 |
| 8 | 1616.4 | 875.4 | 887.5 |

Section V-D of the paper describes the single-machine setup.

> The planner constrains overlay edges independently, while the single-machine execution also enforces a 1 Gbps aggregate ingress and egress budget at every emulated node.

In Figures 4 and 5a, the runs capped worker input, worker output and relay output at 1 Gbps and applied that cap to trainer output only at zero relays. The paper attributes the plateau to the trainer's output limit, yet each worker has only 1 Gbps to receive the whole file, extra symbols and headers, so higher planned rates are out of reach.

**Figure 5b.** Two relay feeds start at 80 Mbps. Five seconds into payload delivery, `tc` changes one HTB class in place. Routes and connections stay fixed. Two workers receive the object. Nextmini's Cloudcast mode binds eight stripes to each tree. Spring can keep using the faster tree for any block.

The table shows the published means of three transfers per method in Figure 5b. Ratios use the unrounded means.

| Slow feed | Fixed stripes | Spring | Spring / fixed |
| ---: | ---: | ---: | ---: |
| 60 Mbps | 118.8 Mbps | 135.1 Mbps | 1.14× |
| 40 Mbps | 83.1 Mbps | 117.8 Mbps | 1.42× |
| 20 Mbps | 43.8 Mbps | 99.6 Mbps | 2.28× |
| 10 Mbps | 22.5 Mbps | 91.4 Mbps | 4.07× |

The extra-symbol ratio divides the extra symbols accepted for sending by 64,000 source symbols. It bounds the wire overhead because a session can finish before all queued symbols leave. The count comes from one detailed transfer per setting. In Figure 4 at the 5 Mbps threshold, the ratio grew from 3.1% at C = 1 to 110.4% at C = 256. It stayed below 0.7% in Figure 5b. Separate counter audits at 10 Mbps found zero drops for both methods. Fresh runs report throughput, checksums and readable drop counters. They do not estimate extra-symbol counts.

## Clean up

The demo and the replays remove everything except the images. In terminal 1, check that, and remove what the commands left in the folder:

```bash
docker ps --all --filter "name=spring-example"
rm -rf plan.json figures
git status --short .
docker image rm spring-example-node:local spring-example-controller:local
```

`ps` prints only the header line, and `git status` prints nothing. The last command is optional. It frees disk space, and the next run builds the images again.

## What to remember

- The planned rates must agree exactly, the measured ones only roughly. They depend on your machine.
- When one of two trees slows down to 10 Mbps, Spring is four times as fast as fixed shares.
