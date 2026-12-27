---
title: "Public Network Compose Deployment"
description: "Run Nextmini across separate VMs with per-role Docker Compose files, host networking, and public-IP controller wiring."
---

This example runs Nextmini across three VMs without Docker Swarm, using the assets in `examples/public-network/`.

The three-host deployment has not been run here. Use dedicated Linux test VMs and restrict the controller and dataplane listeners to your lab. Only the controller VM publishes PostgreSQL, on loopback. The example addresses in `192.0.2.0/24` are placeholders.

## VM Role Split

| VM role | Runs | Files on that VM |
| --- | --- | --- |
| Controller VM | `controller` + `postgres` | `controller-docker-compose.yml`, `controller-config.toml` |
| Node 1 VM | `node1` dataplane | `node1-docker-compose.yml`, `node1-config.toml` |
| Node 2 VM | `node2` dataplane | `node2-docker-compose.yml`, `node2-config.toml` |

## Why Host Networking Is Required

`node1` and `node2` use `network_mode: host` so the dataplane can bind to the VM's real interfaces (`public_network_interface`) and public IP (`public_network_addr`) from `node*-config.toml`.

If you switch nodes to Docker bridge networking, containers only see Docker-internal interfaces/IPs and cross-VM wiring will fail.

## Set the addresses

On each dataplane VM, set `public_network_addr` and `public_network_interface` in that node's TOML file to the reachable IPv4 address and local interface. Check the interface names with `ip -4 addr`. Both node services require `CONTROLLER_IP` in the shell. Replace `192.0.2.1` below with your controller's address.

## Start the controller

From the repository root on the controller VM, run the following commands.

```bash
cd examples/public-network
docker compose -f controller-docker-compose.yml up -d --build
docker compose -f controller-docker-compose.yml logs --tail 100 controller
```

Wait for the controller to listen on TCP port `3000`.

## Start the nodes

From the repository root on node 1, run the following commands. On the second VM use `node2-docker-compose.yml` and the service name `node2`.

```bash
cd examples/public-network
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
