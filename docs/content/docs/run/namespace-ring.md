---
title: "Run a ring of namespace nodes"
description: "Start a ring of nodes on one Linux host with one script and record the memory use."
---

This example starts nodes on one Linux host in [namespace mode](/docs/run/namespace-mode), eight at first and then as many as you like, and measures how long they take to register and how much memory they use. The nodes form a ring over TCP links. TUN is off, and there are no routes, so the nodes carry no application traffic.

## What you need

- The [steps before you start](/docs/install#before-you-start), on a Linux machine where you can use `sudo`. The controller listens on port `3000` of the host, so use a trusted network.
- `ip`, `iptables`, `tmux`, `nc` and `free`. On Debian and Ubuntu: `sudo apt-get install -y iproute2 iptables tmux netcat-openbsd procps`.
- [Rust](https://rustup.rs) 1.100 or newer, a C compiler and the OpenSSL headers, because this example builds on the machine itself. On Debian and Ubuntu: `sudo apt-get install -y build-essential pkg-config libssl-dev`.

Check them:

```bash
rustc --version
tmux -V
ip -V
sudo iptables --version
command -v nc free
```

## Run it

1. In terminal 1, start eight nodes as your normal user, not with `sudo`.

   ```bash
   cd ~/nextmini
   ./examples/namespace/run.sh --n-nodes 8
   ```

   The script opens a `tmux` session with three panes. One runs Compose with the controller and PostgreSQL. One builds Nextmini and starts the nodes with `sudo`. Enter your password there if it asks. One records the memory before and after the nodes register.

2. Wait until the pane of the controller shows `All dataplane nodes have connected`, with the time since the first node registered. After that, the nodes still connect to their neighbors. `Broadcasting topology-ready signal` marks the end.

## Check the result

In terminal 2, count the registered nodes in the database.

```bash
cd ~/nextmini
docker compose -f examples/namespace/docker-compose.yml exec postgres \
  psql -U pgusr -d nextmini -c "SELECT COUNT(*) AS nodes_registered FROM nodes;"
```

It prints `8`. Then read the memory report. It covers the whole host, including other programs, so its numbers differ from machine to machine.

```bash
cat examples/namespace/memory-report.txt
```

## Clean up

Go to the pane of the nodes: press Ctrl+B, then an arrow key. Press Ctrl+C there and wait until the command ends. In terminal 2, close the session, remove the controller and the database, and check that nothing is left.

```bash
./examples/namespace/cleanup.sh
docker compose -f examples/namespace/docker-compose.yml ps --all
ip -brief link | grep "^nm" || echo "No Nextmini devices are left."
git status --short
```

`ps` prints only the header line, and `git status` prints nothing. The memory report stays, and the next run adds to it. Remove it with `rm examples/namespace/memory-report.txt`.

## Start hundreds of nodes

Before you start more than about 200 nodes, raise the kernel's limit for network neighbors. It is 1,024 by default, and this ring needs four entries for each node. The script doesn't change it.

```bash
sudo sysctl -w net.ipv4.neigh.default.gc_thresh1=32768 \
  net.ipv4.neigh.default.gc_thresh2=65536 net.ipv4.neigh.default.gc_thresh3=131072
```

The new limit holds until the next restart of the machine. [Namespace mode](/docs/run/namespace-mode#before-you-start-hundreds-of-nodes) explains how to check it, keep it or undo it. Then clean up as above and start more nodes, for example 1,000.

```bash
cd ~/nextmini
./examples/namespace/run.sh --n-nodes 1000
```

All links are up when the pane of the controller shows `Broadcasting topology-ready signal to 1000 dataplane nodes`. The example already has the [settings for large runs](/docs/run/namespace-mode#settings-for-large-runs). For 10,000 nodes, write `--n-nodes 10000` and use a machine with at least 48 GB of free memory. See [how long the start took](/docs/run/namespace-mode#measured-startup-time-and-memory) on our machine.

## Repeat it or change it

Clean up before each run with another number of nodes. A new database starts without the nodes of the previous run. If you only restart the controller, it keeps them.

Without `--n-nodes`, the script starts the 400 nodes set in `examples/namespace/config.toml`, so [raise the limit](#start-hundreds-of-nodes) first. It gives the same number to the controller and doesn't change the files. `--no-monitor` leaves out the memory report. `./examples/namespace/run.sh --help` lists all options.

To start the parts yourself, use two terminals. In terminal 1, start the controller and the database.

```bash
cd ~/nextmini
NEXTMINI_NAMESPACE_NODES=8 docker compose -f examples/namespace/docker-compose.yml up --build
```

Wait until the controller logs that it listens on port `3000`. In terminal 2, start the nodes.

```bash
cd ~/nextmini
cargo build --locked -p nextmini --release
sudo RUST_LOG=info ./target/release/nextmini --config-path examples/namespace/config.toml --n-nodes 8
```

To stop, press Ctrl+C in terminal 2, wait until the command ends, press Ctrl+C in terminal 1, and use the cleanup above.
