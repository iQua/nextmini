---
title: "Run a ring of namespace nodes"
description: "Start a ring of nodes on one Linux host with one script and record the memory use."
---

This example starts hundreds of nodes on one Linux host in [namespace mode](/docs/namespace-mode) and measures how long they take to register and how much memory they use. The nodes form a ring over TCP links. TUN is off, and there are no routes, so the nodes carry no application traffic.

Use a Linux machine for tests, with Rust, Docker Compose, `sudo`, `iproute2`, `iptables`, `tmux`, `nc` and `free`. The controller listens on port `3000` of the host, so use a trusted network. PostgreSQL is reachable only from the controller.

## Run

From the repository root, try eight nodes first.

```bash
./examples/namespace/run.sh --n-nodes 8
```

The script opens a `tmux` session with three panes. One runs Compose with the controller and PostgreSQL. One builds and starts the nodes, and may ask for your `sudo` password. One records the memory before and after the nodes register. Pass `--no-monitor` to leave it out.

Without `--n-nodes`, the script starts the 400 nodes set in `examples/namespace/config.toml`. It gives the same number to the controller and doesn't change the files. Before you start hundreds of nodes, read [Large runs](/docs/namespace-mode#large-runs).

To start the parts yourself, use two terminals at the repository root.

```bash
NEXTMINI_NAMESPACE_NODES=8 docker compose -f examples/namespace/docker-compose.yml up --build
```

Once the controller listens on port `3000`, start the nodes.

```bash
cargo build --locked -p nextmini --release
sudo RUST_LOG=info ./target/release/nextmini --config-path examples/namespace/config.toml --n-nodes 8
```

## Check

The controller logs `All dataplane nodes have connected` with the time since the first node registered. After that, the nodes still connect to their neighbors. `Broadcasting topology-ready signal` marks the end.

Count the registered nodes in the database.

```bash
docker compose -f examples/namespace/docker-compose.yml exec postgres \
  psql -U pgusr -d nextmini -c "SELECT COUNT(*) AS nodes_registered FROM nodes;"
```

The memory report is in `examples/namespace/memory-report.txt`. It covers the whole host, including other programs.

## Clean up

Press Ctrl+C in the pane of the nodes and wait until the command ends. Then close the session and remove the controller and the database.

```bash
./examples/namespace/cleanup.sh
```

Do this before each run with another number of nodes. A new database starts without the nodes of the previous run. If you only restart the controller, it keeps them.
