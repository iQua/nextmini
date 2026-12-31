---
title: "Spring"
description: "Plan a multicast, deliver a file over several trees and reproduce the ICNP 2026 evaluation."
---

Spring sends one file from a trainer to many workers. Every tree reaches every worker. When a tree stalls, another tree can deliver a useful symbol for the same block of the file. A relay only copies symbols. A worker can both decode and forward them.

The design of *Spring* is presented in full detail in the paper co-authored by Xindan Zhang and Baochun Li, titled [Spring: Fountain-Coded Multicast as a Service](https://iqua.ece.toronto.edu/papers/xzhang-icnp26.pdf), published in the 34th IEEE International Conference on Network Protocols (ICNP 2026). The [example folder](https://github.com/iQua/nextmini/tree/main/examples/spring) contains its single-session version, a transfer driver and the measurements behind Figures 3 through 7.

## Try two workers

Use `uv` and Python 3.13. Run the first command from the repository root and the rest from `examples/spring`.

```sh
cd examples/spring
uv run plan.py network.json
uv run demo.py network.json plan.json
```

Planning requires NumPy and SciPy. The demo needs Docker Compose on Linux with HTB (Hierarchical Token Bucket), the traffic shaper that limits each link's rate. Each node container needs `NET_ADMIN`, the permission to configure its own network interfaces. The first run builds the controller and node images and uses `postgres:17` directly. Allow a few minutes for the build and about two minutes for four transfers with cached images.

The trainer T can send to A at 5 Mbps and B at 3 Mbps. A can forward to B at 5 Mbps and B can forward to A at 3 Mbps.

| Method | What the trainer sends | Planned rate |
| --- | --- | ---: |
| Star | A complete copy to each worker | 3 Mbps |
| Best single tree | One copy along T → A → B | 5 Mbps |
| Spring | One stream of symbols over T → A → B and T → B → A | 8 Mbps |
| Nextmini's Cloudcast mode with 16 stripes | Ten fixed stripes on the first path and six on the second | 8 Mbps |

The star finishes at the pace of the slower direct link. Using both chains can fill both links. Fixed striping can work well while the rates stay steady. Try Figure 5b below to see what happens when one feed slows down.

The demo prints the plan first. It creates an isolated Compose network, starts a controller and nodes, shapes each directed link and transfers the same 8 MiB file four ways. Pass `--file PATH` to send a nonempty file of your own. The final table shows planned and measured Mbps, SHA-256 agreement and packet drops reported by Linux traffic control. An unavailable counter appears as `n/a`. Any mismatch fails the run.

Only one demo or replay can use the `spring-example` project at a time. It publishes no ports. Normal exit, Ctrl-C and SIGTERM remove the containers, temporary files, network and disposable database volume. Images stay cached. To rebuild after a code change, run `docker image rm spring-example-node:local spring-example-controller:local`.

## Plan your own network

Copy `network.json`. Give each node a unique name and a role. Use one `trainer`, at least one `worker` or `receiver`, and any number of `relay` nodes. A worker receives and may forward. A receiver is a leaf. A relay only forwards. IDs start at 1 in file order.

Each entry in `links_mbps` is a directed triple such as `["T", "A", 5]`. Measure both directions if both can carry data. Omit absent links. Links into the trainer and links out of leaf receivers are ineligible. If a worker has no direct trainer link, the demo skips the star.

```sh
uv run plan.py my-network.json --output my-plan.json
uv run demo.py my-network.json my-plan.json
```

The planner first maximizes the common rate `rho_cf`. Each worker has a conceptual flow from the trainer. On a shared edge, the same transmitted data can serve several workers, so the largest conceptual flow sets the required capacity. This gives an upper bound.

The packing linear program assigns rates to trees. It maximizes their sum, `rho_pack`, while the sum over trees using each edge stays within that edge's capacity. Column generation adds one tree at a time. A link's price estimates how much rate the other trees would give up for 1 Mbps on that link, so a tree whose prices sum to less than 1 may add more rate than it displaces. The planner finds the cheapest directed Steiner tree and adds it if its cost is below 1 by more than `1e-9`. It repeats until no such tree remains.

The default pricing solver is HiGHS through `scipy.optimize.milp`. With a suitable Gurobi license, use `uv run --with gurobipy plan.py my-network.json --solver gurobi` to use the pricing solver from the paper. The larger instances exceed Gurobi's free size limit. The linear programs still use SciPy.

The planner checks rooted paths to every worker, edge loads and the achieved rate against the bound (Eqs. 9 and 10). This final check allows an absolute error of `1e-6` Mbps. A feasible packing below the bound gives a lower bound. Two options affect the result.

- `--max-hops 2` bounds every trainer-to-worker path in the pricing problem. A hop limit can put the original bound out of reach.
- `--prune-mbps 5` removes trees below 5 Mbps after verification. The certificate applies to the full family. The paper sums the surviving trees' original rates. The command prints that sum, then repacks the survivors by solving for new rates that can use the freed capacity. It exports only trees with positive rates.

`plan.json` contains only pairs of a dense tree ID starting at zero and a list of directed edges. For the two-worker network, the two routes are

```json
[[0, [[1, 2], [2, 3]]], [1, [[1, 3], [3, 2]]]]
```

This is the argument after the group ID in `set_group_routes_multi`. When it reads the routes, the demo uses the same packing program to recover their rates. Spring never paces trees by these weights.

## Follow one block

The trainer creates a [multicast group](/docs/design/multicast-groups) and installs the trees. Workers join. The trainer waits for the forwarding entries and receivers, then starts a lossless [Python API](/docs/python-api) session. Nextmini sends a manifest (`MANIFEST`) describing the file layout and up to 255 trees. The workers that reply `READY` form the group for this transfer.

The sender visits writable trees in round-robin order. A full queue blocks further work on that tree until it drains. Each worker pools distinct RaptorQ symbols by source block across all trees. After each round, workers report completion or a deficit for each incomplete block. The sender uses the largest reported deficit per block to decide how many extra symbols to send. In Figure 2b of the paper, two source symbols and one extra symbol suffice to reconstruct a block while its third source symbol is still in flight.

The system builds on conceptual flows, fractional tree packing, Steiner pricing, application-layer multicast and the RaptorQ standard. Spring connects these techniques in one service. It measures links, verifies an explicit packing, installs replication routes and uses feedback and backpressure to share a coded object across those routes.

## Reproduce the figures

```sh
uv run python -m unittest discover
uv run --extra plots plot.py
uv run replay.py planner --jobs 8
uv run replay.py fig4 --buffers 1 16 256 --repeats 1
uv run replay.py fig5a
uv run replay.py fig5b
```

The tests need neither Docker nor a commercial solver. The plot command reads the published measurements from `data/` and writes five SVGs to `figures/`. It needs no running controller. Replays print fresh results and leave the measurement files intact. The following paths are relative to `examples/spring/` unless marked otherwise.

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

`test_results.py` checks the paper's numbers. `plot.py` draws each measured figure from its matching CSV. Empty cells indicate an inapplicable or unrecorded quantity. Throughput is the file size in bits divided by the longest worker payload interval, from the first accepted symbol to reconstruction of all blocks. Setup and SHA-256 verification fall outside that interval. The demo and the replays time each worker's output file instead, from its first complete block to its last, and don't count that first block.

### Planner study

In Figure 3, the 50 stored capacity assignments pair ten draws at each of 4, 6, 8, 10 and 12 workers. Wide-area rates came from a lognormal distribution with median 200 Mbps, clipped to 20–1,000 Mbps. Each trainer-to-relay link equals the sum of that relay's outgoing rates (Eq. 8).

The study enables direct links alone, four egress relays, worker forwarding, or both kinds of forwarding. It retains the same capacity wherever the same edge appears. The plot omits the direct-only star. With 12 workers, the recorded median rates are 52 Mbps for the star, 2.19 Gbps with worker forwarding and 3.07 Gbps with both. The last configuration took a median of 7.32 seconds with Gurobi pricing.

The HiGHS replay checks every one of the 200 networks against both recorded rates with a relative tolerance of 0.000001. It reports the largest differences and median and maximum solve times by size. Optimal trees can differ. Use 1 to 24 processes. Each solver uses one thread.

### Single-machine transfers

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

## Run on real machines

A single host cannot reproduce the paths and competing traffic in Figures 6 and 7. The paper placed the trainer and up to five relays together in Victoria and spread seven workers across five regions. Each worker could forward. Each comparison used the same placements and object within that campaign. Compare methods within a panel because conditions changed between campaigns.

Use one Linux host per dataplane node and a controller reachable by all of them. Use a trusted network. Restrict controller TCP port 3000 to the nodes and node TCP port 8080 to the peers. Leave PostgreSQL on a dedicated Docker network. Allow space for the entire file on each worker. A fresh probe round, plan and transfer form one trial.

### Prepare the inventory and controller

Build the node image on each node from the repository root. Build the controller image on its host.

```sh
docker build -t spring-example-node:local -f examples/spring/Dockerfile .
docker build -t spring-example-controller:local -f controller/Dockerfile .
```

On the controller host, work in `examples/spring`. Keep the filled inventory and generated files outside the repository and Docker build context.

```sh
TRIAL=$(mktemp -d)
cp inventory.example.toml "$TRIAL/inventory.toml"
```

Fill in reachable IPv4 addresses and choose the active relays. Number the trainer first, then the workers, then the relays, in file order within each role. In the example inventory, T is 1, A to G are 2 to 8, R1 is 9 and R2 is 10. Keep the inventory fixed for the trial.

```sh
uv run wan.py probes "$TRIAL"
docker network create spring-example-lab
docker run -d --rm --name spring-example-db --network spring-example-lab --network-alias db \
  -e POSTGRES_HOST_AUTH_METHOD=trust postgres:17
docker exec spring-example-db pg_isready -h db -U postgres
```

Wait for the last command to report that the database is accepting connections. Only the controller and this disposable database should join this network.

```sh
docker run -d --rm --name spring-example-controller --network spring-example-lab \
  -p 3000:3000 \
  -v "$TRIAL/controller.toml:/var/nextmini/config.toml:ro" \
  spring-example-controller:local /var/nextmini/controller
```

### Measure directed links

Copy each `probeN.toml` to the corresponding host. There, set `TRIAL` to its local directory and `N` to the node ID. For probing and delivery, stage all files first and launch all nodes in parallel, including idle relays. Setup waits up to 120 seconds for the topology. Run the following from `examples/spring`.

```sh
docker run -d --rm --name spring-example-probe --network host \
  -v "$PWD:/spring:ro" -v "$TRIAL:/trial:ro" spring-example-node:local \
  python -u /spring/node.py "/trial/probe$N.toml"
docker logs spring-example-probe
```

After the last node starts, check the logs for `SPRING PROBE READY` on every node. On the controller host, submit the request for all candidate links **once**. This uses the fixed-volume TCP probes in Nextmini, whose default size is 1,360,000 bytes. Each destination measures its incoming rate in Mbps.

```sh
docker exec -i spring-example-db psql -U postgres -v ON_ERROR_STOP=1 < "$TRIAL/probe.sql"
```

Wait until every link has a result. Repeat this query until it returns no rows. It lists the directed links still waiting for a measurement.

```sh
docker exec spring-example-db psql -U postgres -c '
  SELECT from_node_id, to_node_id FROM probe_requests
  EXCEPT
  SELECT from_node_id, to_node_id FROM probe_results'
```

Export the results and convert them to a network. You can repeat this block safely.

```sh
docker exec spring-example-db psql -U postgres -At -F, \
  -c 'SELECT from_node_id,to_node_id,bandwidth_mbps FROM probe_results' \
  > "$TRIAL/rates.csv"
uv run wan.py network "$TRIAL"
```

The last command checks for one positive rate per directed link. Stop `spring-example-probe` on each node and restart `spring-example-controller` so the controller waits for all nodes to reconnect before delivery.

### Install and send

From `examples/spring` on the controller host, compute the plan and prepare the node files. The 50 Mbps cutoff is the paper's WAN setting. Retune it for a different network.

```sh
uv run plan.py "$TRIAL/network.json" --prune-mbps 50 --output "$TRIAL/plan.json"
uv run wan.py transfer "$TRIAL"
```

Copy `case.json` and the corresponding `nodeN.toml` to each node's trial directory. Set `INPUT` to an absolute file path on the trainer. Run the following from `examples/spring` in Bash on every node, with `N` and `TRIAL` set as before.

```bash
payload=()
if [[ "$N" == 1 ]]; then payload=(-v "$INPUT:/input.bin:ro"); fi
docker run -d --rm --name spring-example-peer --network host \
  -e RUST_LOG=warn,nextmini::node::transfer=info,nextmini::node::python::transfer=info \
  -v "$PWD:/spring:ro" -v "$TRIAL:/trial:ro" "${payload[@]}" \
  spring-example-node:local python -u /spring/node.py "/trial/node$N.toml" /trial/case.json
docker logs -f spring-example-peer
```

Leave peers running until the trainer and every worker print the same `SPRING SHA256`. Each worker prints `receiver_mbps` in `docker logs spring-example-peer` at completion. Use the lowest value because the transfer ends when the last worker finishes. Ctrl-C exits the log viewer. To retain the file, run `docker cp spring-example-peer:/output.bin "$TRIAL/received.bin"` on each worker before stopping its container.

Run `docker stop spring-example-peer` on every host. To reuse a probe round for another method or threshold, restart the controller to reset readiness, regenerate the transfer files and repeat delivery. When finished, run `docker stop spring-example-controller spring-example-db` and `docker network rm spring-example-lab` on the controller host. Start the next probe round with a fresh disposable database.

### Compare wide-area results

The paper reports means and sample standard deviations over five transfers per setting. Keep the routes fixed within each transfer.

- **Figure 6a.** In each of five rounds, probe once with two relays and reuse the resulting network for all ten thresholds. Send 3 GiB separately at 0, 1, 10, 20, 30, 40, 50, 60, 70 and 80 Mbps. The recorded peak at 50 Mbps was 1,196 ± 151 Mbps with 8 to 15 trees.
- **Figure 6b.** Keep the 50 Mbps threshold and try 0, 2, 3, 4 and 5 relays. Two relays gave the highest mean, 1,420 ± 115 Mbps.
- **Figure 7a.** With two relays, use the same measured network and 3 GiB file for all four methods. In `uv run wan.py transfer "$TRIAL"`, replace `transfer` with `star`, `relay-star` or `single` for each baseline. Redistribute the generated files and restart the peers for each transfer. The direct star and best single tree send plain data. The relay star uses RaptorQ over one tree per relay, each reaching all workers. Spring installed 14 planned trees and reached 1,488 ± 54 Mbps, 4.3 times the best fixed topology.
- **Figure 7b.** In a separate 3 GiB comparison, Spring reached 1,310 ± 156 Mbps and Cloudcast reached 416 ± 83 Mbps. Cloudcast assigned 16 stripes to 10 to 13 trees under a hop constraint using the same probes. The wide-area Cloudcast planner is not included. For the 16.39 GB Qwen3-8B policy artifact, the recorded means were 110.9 seconds and 1,212 Mbps for Spring and 313.3 seconds and 431 Mbps for Cloudcast. Repeating that comparison requires the policy file and the baseline planner.

## Citation

```bibtex
@inproceedings{zhang2026spring,
  author = {Xindan Zhang and Baochun Li},
  title = {{Spring: Fountain-Coded Multicast as a Service}},
  booktitle = {Proceedings of the 34th IEEE International Conference on Network Protocols (ICNP)},
  month = oct,
  address = {Tempe, Arizona, USA},
  year = {2026}
}
```
