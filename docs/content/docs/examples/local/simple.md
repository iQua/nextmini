---
title: "Three nodes on one machine"
description: "Build a three-node overlay in Docker, check connectivity and run iperf3."
---

Use a Linux Docker engine with Compose v2, `/dev/net/tun` and support for the `NET_ADMIN` capability. On macOS these are provided by the Linux VM. Nothing creates a TUN interface on the Mac.

## Run the smoke test

From the repository root, run the same command as CI.

```bash
./examples/simple/quick-start.sh
```

The first build compiles both Rust binaries. The script starts PostgreSQL, the controller and three dataplane containers. It waits for their interfaces, pings nodes 2 and 3 from node 1, and removes its temporary Compose project on exit. Replies from both addresses confirm that the overlay carries traffic.

## Keep the network running

For an interactive session, run these commands instead.

```bash
cd examples/simple
docker compose up --build --wait --wait-timeout 90
docker compose ps
docker compose exec node1 ifconfig utun
docker compose exec node1 ping -I utun -c 3 -w 15 10.0.0.2
docker compose exec node1 ping -I utun -c 3 -w 15 10.0.0.3
```

The controller creates a full mesh. Each node has an explicit ID. The overlay addresses run from `10.0.0.1` to `10.0.0.3`. Docker selects the subnet for the underlying network. PostgreSQL accepts connections without a password inside this disposable internal network. Keep it isolated. No service publishes a host port.

If an interface fails to appear, inspect the project with `docker compose ps` and `docker compose logs node1`. Verify that your Docker engine provides TUN and permits `NET_ADMIN`. If the engine has no free subnet, allocate an unused private subnet for this project or stop a previous run of this example with `docker compose down`.

## Send application traffic

From `examples/simple`, run a server that exits after one transfer, then connect from the second node.

```bash
docker compose exec -d node1 iperf3 -s -1
docker compose exec node2 iperf3 -c 10.0.0.1 -t 5
```

To remove this project and its disposable database, run the following from the same directory.

```bash
docker compose down --volumes
```
