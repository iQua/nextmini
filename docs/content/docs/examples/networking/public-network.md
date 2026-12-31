---
title: "Three hosts with Docker Compose"
description: "Run the controller and two nodes on three Linux machines, each with its own Compose file."
---

This example runs Nextmini on three Linux machines with the files in `examples/public-network/`.

Use dedicated Linux test machines and restrict the controller and dataplane listeners to your lab. Only the controller VM publishes PostgreSQL, on loopback. The example addresses in `192.0.2.0/24` are placeholders.

## VM role split

| VM role | Runs | Files on that VM |
| --- | --- | --- |
| Controller VM | `controller` + `postgres` | `controller-docker-compose.yml`, `controller-config.toml` |
| Node 1 VM | `node1` dataplane | `node1-docker-compose.yml`, `node1-config.toml` |
| Node 2 VM | `node2` dataplane | `node2-docker-compose.yml`, `node2-config.toml` |

## Why host networking is required

`node1` and `node2` use `network_mode: host` so the dataplane can bind to the VM's real interfaces (`public_network_interface`) and public IP (`public_network_addr`) from `node*-config.toml`.

If you switch nodes to Docker bridge networking, containers only see Docker-internal interfaces/IPs and cross-VM wiring will fail.

## Set the addresses

On each dataplane VM, set `public_network_addr` and `public_network_interface` in that node's TOML file to the reachable IPv4 address and local interface. The controller and the nodes listen on IPv4 only. Check the interface names with `ip -4 addr`. Both node services require `CONTROLLER_IP` in the shell. Replace `192.0.2.1` below with your controller's address.

## Start the controller

For [node invites](/docs/config/controller#node-invites), set `require_invite = true` at the top of `controller-config.toml` before starting. From the repository root on the controller VM, run the following commands.

```bash
cd examples/public-network
docker compose -f controller-docker-compose.yml up -d --build
docker compose -f controller-docker-compose.yml logs --tail 100 controller
```

Wait for the controller to listen on TCP port `3000`. If you enabled invites, run this in a private terminal on the controller VM.

```bash
docker compose -f controller-docker-compose.yml exec -T controller /var/nextmini/controller invite
```

Send the line privately to both nodes. Set `invite` to that line in double quotes in `node1-config.toml` and `node2-config.toml` on their respective hosts. Keep those files private and out of Git. The existing `ws://` command uses TLS with the invite. The controller's `state` volume keeps `signer.pem` across rebuilds. Keep the same Compose project and avoid `down -v`. The TCP links between nodes still need a trusted network.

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

This keeps `signer.pem` for the next start, so your invites stay valid. To remove it together with the database, add `--volumes` to the controller's command.
