---
title: "Namespace Public Multi-Host Example"
description: "Run namespace dataplane nodes on two Linux VMs against one public controller endpoint."
---

This example splits namespace dataplane nodes across two Linux hosts while the controller and Postgres run on a third host. The files under `examples/ns-public/` provide a ten-node registration test. The three-host run has not been tried.

**Use this example to test registration only.** Each namespace node advertises its private `172.16.8.x` address as its public address too, and both VMs use the same bridge range. A node on one VM therefore has no address at which it can reach a node on the other, and the two ring links between the VMs are not expected to come up. To carry traffic between hosts, run one node per host as in the [public network example](/docs/examples/deployment/public-network).

## Linux prerequisites

- Three reachable Linux machines:
  - controller host (runs Docker services)
  - VM1 dataplane host
  - VM2 dataplane host
- Controller host: Docker Engine + `docker compose`.
- VM1/VM2 hosts: `sudo`, `iproute2`, `iptables`, and either `cargo` or a prebuilt `nextmini` binary.
- Network reachability from VM1/VM2 to `controller_addr` on TCP port `3000`.

Use dedicated test VMs on a trusted network. The dataplanes can enable IPv4 forwarding and install forwarding and masquerade rules on their hosts.

- `VM1-config.toml` and `VM2-config.toml` both enable:
  - `auto_enable_ip_forward = true`
  - `auto_add_forward_rules = true`
  - `auto_add_nat = true`
- `VM2-config.toml` sets `node_id_offset = 5` so VM2 node IDs do not overlap VM1.

## 1. Prepare config files on each host

Before changing the topology, save any results and [stop the previous run](#6-cleanup) on all three hosts. Running `docker compose -f examples/ns-public/docker-compose.yml down` on the controller host gives the next launch a fresh database. Otherwise the old routes and node registrations remain. Edit the three TOML files directly.

On the controller host, confirm `examples/ns-public/controller-config.toml` matches your node count (default ring with `n_nodes = 10`).

On VM1 and VM2, update both interface names and controller endpoint in:

- `examples/ns-public/VM1-config.toml`
- `examples/ns-public/VM2-config.toml`

Replace `ens3` with the VM's interface name and `192.0.2.1:3000` with the controller's reachable IPv4 address and port. The placeholder address is reserved for documentation.

## 2. Start controller and Postgres (controller host)

From repository root on the controller host:

```bash
docker compose -f examples/ns-public/docker-compose.yml up --build
```

This launches:

- `postgres` (with `nextmini` DB initialized from `controller/init.sql`)
- `controller` (reads `examples/ns-public/controller-config.toml`)

## 3. Start VM1 dataplane

From repository root on VM1:

```bash
cargo build --locked -p nextmini --release
sudo -E env RUST_LOG=info ./target/release/nextmini --config-path examples/ns-public/VM1-config.toml
```

## 4. Start VM2 dataplane

From repository root on VM2:

```bash
cargo build --locked -p nextmini --release
sudo -E env RUST_LOG=info ./target/release/nextmini --config-path examples/ns-public/VM2-config.toml
```

Because `VM2-config.toml` uses `node_id_offset = 5`, VM2 contributes nodes `6..10` while VM1 contributes `1..5`.

## 5. Verify cluster state

On the controller host, verify all namespace nodes registered:

```bash
docker compose -f examples/ns-public/docker-compose.yml exec postgres psql -U pgusr -d nextmini -c \
  "SELECT COUNT(*) AS nodes_registered, COUNT(DISTINCT id) AS unique_nodes FROM nodes;"
```

For the default configs, expect `10` registered rows and `10` unique IDs in a fresh database. The query counts registrations, so check the controller logs for live connections.

You can also watch controller logs:

```bash
docker compose -f examples/ns-public/docker-compose.yml logs -f controller
```

## 6. Cleanup

Press `Ctrl+C` in each VM's dataplane terminal and wait for the namespace manager to exit. It stops its children and removes its own network devices.

On the controller host, stop controller and Postgres:

```bash
docker compose -f examples/ns-public/docker-compose.yml down
```
