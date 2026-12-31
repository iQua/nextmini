---
title: "Spring: run it on real machines"
description: "Measure all links of a wide-area network, plan the trees for them and send a file."
---

On one machine, you decide how fast each link is. Between real cities, nobody tells you. How do you plan trees for links that you don't know? The rates are unknown, they differ in each direction, and other people's traffic changes them while you look.

So a trial has three parts: measure every link, plan the trees for these numbers, send the file. One node runs on each machine.

These commands were not run again for this version of the documentation.

## What the paper used

A single host cannot reproduce the paths and competing traffic in Figures 6 and 7. The paper placed the trainer and up to five relays together in Victoria and spread seven workers across five regions. Each worker could forward. Each comparison used the same placements and object within that campaign. Compare methods within a panel because conditions changed between campaigns.

Use one Linux host per dataplane node and a controller reachable by all of them. Use a trusted network. Restrict controller TCP port 3000 to the nodes and node TCP port 8080 to the peers. Leave PostgreSQL on a dedicated Docker network. Allow space for the entire file on each worker. A fresh probe round, plan and transfer form one trial.

## Prepare the inventory and controller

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

## Measure directed links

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

## Install and send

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

Leave peers running until the trainer and every worker print the same `SPRING SHA256`. Each worker's `docker logs spring-example-peer` shows `receiver_mbps` at completion. Use the lowest value because the transfer ends when the last worker finishes. Ctrl-C exits the log viewer. To retain the file, run `docker cp spring-example-peer:/output.bin "$TRIAL/received.bin"` on each worker before stopping its container.

Run `docker stop spring-example-peer` on every host. To reuse a probe round for another method or threshold, restart the controller to reset readiness, regenerate the transfer files and repeat delivery. When finished, run `docker stop spring-example-controller spring-example-db` and `docker network rm spring-example-lab` on the controller host. Start the next probe round with a fresh disposable database.

## Compare wide-area results

The paper reports means and sample standard deviations over five transfers per setting. Keep the routes fixed within each transfer.

- **Figure 6a.** In each of five rounds, probe once with two relays and reuse the resulting network for all ten thresholds. Send 3 GiB separately at 0, 1, 10, 20, 30, 40, 50, 60, 70 and 80 Mbps. The recorded peak at 50 Mbps was 1,196 ± 151 Mbps with 8 to 15 trees.
- **Figure 6b.** Keep the 50 Mbps threshold and try 0, 2, 3, 4 and 5 relays. Two relays gave the highest mean, 1,420 ± 115 Mbps.
- **Figure 7a.** With two relays, use the same measured network and 3 GiB file for all four methods. In `uv run wan.py transfer "$TRIAL"`, replace `transfer` with `star`, `relay-star` or `single` for each baseline. Redistribute the generated files and restart the peers for each transfer. The direct star and best single tree send plain data. The relay star uses RaptorQ over one tree per relay, each reaching all workers. Spring installed 14 planned trees and reached 1,488 ± 54 Mbps, 4.3 times the best fixed topology.
- **Figure 7b.** In a separate 3 GiB comparison, Spring reached 1,310 ± 156 Mbps and Cloudcast reached 416 ± 83 Mbps. Cloudcast assigned 16 stripes to 10 to 13 trees under a hop constraint using the same probes. The wide-area Cloudcast planner is not included. For the 16.39 GB Qwen3-8B policy artifact, the recorded means were 110.9 seconds and 1,212 Mbps for Spring and 313.3 seconds and 431 Mbps for Cloudcast. Repeating that comparison requires the policy file and the baseline planner.

## What to remember

- Measure, plan and send belong together. An old measurement gives a plan for a network that no longer exists.
- Compare methods only within the same campaign, because the conditions change from day to day.
