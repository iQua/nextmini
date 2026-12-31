---
title: "Run namespace nodes on one Linux host"
description: "Start a ring of namespace nodes and measure registration time and memory usage."
---

The launcher in `examples/namespace` runs one dataplane process per Linux network namespace. Docker Compose runs the controller and PostgreSQL. This example disables the per-node TUN interface to measure startup and memory use.

Namespace nodes support TCP, QUIC, UDP and WireGuard links, max mode, split TCP through the SOCKS5 proxy, and [lossless transfers](/docs/examples/networking/ns-lossless) over one or more trees. Enable `enable_local_interface` for application traffic through TUN. QUIC uses the same [socket threads](/docs/design/dataplane#quic-threads-on-linux) as a standalone Linux node.

With `n_nodes > 1`, append `-- PROGRAM [ARGS...]` to the `nextmini` command to run a program in each namespace in place of the built-in node. Put node settings in the configuration file because the launcher accepts only the controller address, configuration path, node count, node ID offset and forwarding or NAT options before `--`. Each program inherits the environment and gets its node number in `NEXTMINI_NODE_ID` and the path to its single-node configuration in `NEXTMINI_CONFIG`. The supervisor removes the private configuration directory at shutdown. See the [Python worker example](/docs/python-api#run-a-worker-in-each-linux-network-namespace).

Use a dedicated Linux test machine with Rust, Docker Compose, `sudo`, `tmux`, `nc` and `free`. The dataplane needs permission to create namespaces, bridges and veth pairs. The controller publishes TCP port `3000` on the host, so run on a trusted network. PostgreSQL is available to the controller as `postgres` on the Compose network only.

## Start a run

Before changing the node count, save your results and [clean up the previous run](#address-assignment-and-cleanup). Removing the Compose containers gives the new ring a fresh database. Restarting only the controller retains stored routes and node registrations.

From the repository root, try eight nodes first.

```bash
./examples/namespace/run.sh --n-nodes 8
```

The launcher opens panes for Compose, the dataplane and a memory monitor. The monitor waits for the controller and records memory use before the dataplane starts. The dataplane pane may prompt for your sudo password. Pass `--no-monitor` to skip the memory report.

The default is 400 nodes. The launcher reads `n_nodes` from `config.toml` unless you supply `--n-nodes`. It uses the same count for the dataplane and a temporary controller configuration inside the container. Both checked-in files stay unchanged. Use an integer greater than one to select namespace mode.

The launcher sets process and file descriptor limits in the dataplane pane. It leaves host kernel settings unchanged. For large runs, check that the account's hard limits allow 20,000 processes and 200,000 open files. The controller container has a 200,000 file descriptor limit.

### Run manually in two terminals

The checked-in files both specify 400 nodes. Start Compose from the repository root in the first terminal.

```bash
docker compose -f examples/namespace/docker-compose.yml up --build
```

Wait for the controller to listen on port `3000`. In a second terminal at the repository root, run the dataplane.

```bash
cargo build --locked -p nextmini --release
sudo -E env RUST_LOG=info ./target/release/nextmini --config-path examples/namespace/config.toml
```

For a different count, use the launcher so the controller and dataplane agree.

## Verify registration

Check the controller logs for `All dataplane nodes have connected`. This measures registration time from the first node's arrival. With a ring topology the nodes still have to establish their links. Wait for `Broadcasting topology-ready signal` before starting a workload.

To count registered nodes in a fresh database, run the following from the repository root.

```bash
docker compose -f examples/namespace/docker-compose.yml exec postgres \
  psql -U pgusr -d nextmini -c "SELECT COUNT(*) AS nodes_registered FROM nodes;"
```

The monitor appends the before and after memory readings to `examples/namespace/memory-report.txt`. They cover the whole host, including other running processes.

## Address assignment and cleanup

Each node gets ID `idx + node_id_offset + 1`, where `idx` starts at zero. The default bridge address is `172.16.8.1` and the first node gets `172.16.8.2`. Each bridge uses a `/22` subnet and keeps its own MAC address as nodes join or leave. The `subnet` setting only controls the source range for the optional NAT rule.

The manager uses the launcher's PID in hexadecimal as part of each default bridge and veth name. For example, PID 42 uses bridge `nm2a-br0` and the first veth pair `nm2a-0a` and `nm2a-0b`. The host ends carry the alias `nextmini:42`. If you configure a different `bridge_name`, the name must be free. The manager refuses a collision and leaves the existing device alone. Choose separate `bridge_ip` subnets for concurrent runs.

If a node exits after startup, the supervisor collects it and logs its number, PID and exit code or signal. For example, `Namespace node 3 exited on signal SIGKILL` means the other nodes keep running without node 3. The supervisor does not restart it. If all built-in nodes exit, the launcher cleans up and returns an error. With `--`, the supervisor reports only failures. The launcher returns zero when all programs exit with status zero.

Press `Ctrl+C` in the dataplane pane or send `SIGTERM` to the launcher, even during startup. The supervisor stops the nodes and removes the devices it created. It also handles a terminal hangup or the death of the launcher. Let the supervisor finish before starting another run with the same explicit bridge name. Killing the whole process group with `SIGKILL` prevents this cleanup.

Stop the controller and database from the repository root.

```bash
docker compose -f examples/namespace/docker-compose.yml down
```

For the launcher’s default tmux session, `./examples/namespace/cleanup.sh` also stops the example. To register namespace nodes from two Linux hosts with one controller, see the [multi-host namespace example](/docs/examples/networking/ns-public). It does not set up links between the hosts.

## Historical measurements

These results came from earlier ring runs on a dedicated test VM. Some runs used higher ARP cache thresholds. The launcher no longer applies host tuning, so measure your own machine before comparing results.

| Topology | Nodes | Wiring Time | Memory Before | Memory After | Per Node | Notes |
|----------|-------|-------------|---------------|--------------|----------|-------|
| Ring | 100 | 5.87s | 1.5GB | 1.8GB | ~3MB | |
| Ring | 200 | 11.20s | 1.5GB | 2.0GB | ~2.5MB | |
| Ring | 300 | 47.22s | 1.5GB | 2.2GB | ~2.3MB | |
| Ring | 400 | 77.63s | 1.5GB | 2.5GB | ~2.5MB | |
| Ring | 500 | 165.30s | 1.6GB | 2.7GB | ~2.2MB | Before ARP fix |
| Ring | 500 | 32.64s | 1.5GB | 2.8GB | ~2.6MB | After ARP fix |
| Ring | 600 | 42.52s | 1.5GB | 2.9GB | ~2.3MB | After ARP fix |
| Ring | 700 | 48.85s | 1.5GB | 3.1GB | ~2.3MB | After ARP fix |
| Ring | 800 | 55.40s | 1.6GB | 3.3GB | ~2.1MB | After ARP fix |

Example controller log output:

```
controller  | 2026-01-01T00:46:20.187730Z  INFO controller::nodes: All dataplane nodes have connected. It takes 55.40 seconds since the first node arrived.
```

First check the initial memory consumption:

```bash
free -h
```

Example output:
```text
               total        used        free      shared  buff/cache   available
Mem:           176Gi       3.3Gi       162Gi       1.2Mi        12Gi       173Gi
Swap:             0B          0B          0B
```

After starting the controller and database, the same host showed the following memory use.

```text
               total        used        free      shared  buff/cache   available
Mem:           176Gi       4.1Gi       161Gi        15Mi        12Gi       172Gi
Swap:             0B          0B          0B
```

It can be seen that approximately 0.8 GB (4.1 - 3.3) is used by the controller and PostgreSQL services.
