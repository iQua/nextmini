---
title: "SBA Compose Deployment"
description: "Deploy Nextmini across three Linux hosts with host-network dataplanes and explicit controller public-IP wiring."
---

Use `examples/sba-compose/` when you want a manual, per-VM Compose deployment across separate public-networked machines.

The three-host deployment has not been run here. Use dedicated Linux test VMs and restrict the controller and dataplane listeners to your lab. Only the controller VM publishes PostgreSQL, on loopback. The example addresses in `192.0.2.0/24` are placeholders.

## VM Role Split

| VM role | Runs | Files on that VM |
| --- | --- | --- |
| Controller VM | `controller` + `postgres` | `controller-docker-compose.yml`, `controller-config.toml` |
| Node 1 VM (for example Sim) | `node1` dataplane | `node1-docker-compose.yml`, `node1-config.toml` |
| Node 2 VM (for example Boston) | `node2` dataplane | `node2-docker-compose.yml`, `node2-config.toml` |

## Host Networking Requirement

Both node compose files use:

```yaml
network_mode: host
```

This is required because the dataplane config references host NIC names such as `enp0s31f6` and `eno2`. Bridge networking hides those host interfaces and breaks public-interface binding.

## Set the addresses

On each dataplane VM, set `public_network_addr` and `public_network_interface` in that node's TOML file to the reachable IPv4 address and local interface. Check the interface names with `ip -4 addr`. Both node services require `CONTROLLER_IP` in the shell. Replace `192.0.2.1` below with your controller's address.

## Start the controller

From the repository root on the controller VM, run the following commands.

```bash
cd examples/sba-compose
docker compose -f controller-docker-compose.yml up -d --build
docker compose -f controller-docker-compose.yml logs --tail 100 controller
```

Wait for the controller to listen on TCP port `3000`.

## Start the nodes

From the repository root on node 1, run the following commands. On the second VM use `node2-docker-compose.yml` and the service name `node2`.

```bash
cd examples/sba-compose
export CONTROLLER_IP=192.0.2.1
docker compose -f node1-docker-compose.yml up -d --build
docker compose -f node1-docker-compose.yml logs --tail 100 node1
```

Check that both nodes registered with the controller. From node 1, test the overlay.

```bash
docker compose -f node1-docker-compose.yml exec node1 ping -I utun -c 3 10.0.0.2
```

## Stop the deployment

In the same shells, run only the command for that VM. Stop the two nodes before the controller.

```bash
# Node 1
docker compose -f node1-docker-compose.yml down
# Node 2
docker compose -f node2-docker-compose.yml down
# Controller
docker compose -f controller-docker-compose.yml down
```
