---
title: "Three hosts with Docker Compose"
description: "Run the controller and two nodes on three Linux machines, each with its own Compose file."
---

The controller and two nodes run on three Linux machines. The nodes connect over the network between these machines.

## What you need

- Three Linux machines that reach each other over IPv4. The controller and the nodes listen on IPv4 only. Do the [steps before you start](/docs/install#before-you-start) on each one, with the same commit.
- Free ports: TCP 3000 on the controller machine for the two nodes, and TCP 8080 on each node for the other node. Open them in your firewall for these machines only. PostgreSQL listens on the controller machine's loopback interface.
- Use test machines and a trusted network, because the TCP links between the nodes aren't encrypted.

The first build took 3 to 4 minutes on each machine. The steps after it take a few minutes in all.

Run `ip -4 addr` on each machine and write down its address and the name of its interface. The commands below use these addresses. Replace them with yours wherever they appear:

| Machine | Address on this page | Runs |
| --- | --- | --- |
| Controller machine | `192.0.2.1` | controller and PostgreSQL |
| Node 1 | `192.0.2.2` | node 1 |
| Node 2 | `192.0.2.3` | node 2 |

## Run it

1. On the controller machine, build and start the controller.

   ```bash
   cd ~/nextmini/examples/public-network
   docker compose -f controller-docker-compose.yml up -d --build
   ```

2. Follow its log.

   ```bash
   docker compose -f controller-docker-compose.yml logs -f controller
   ```

   Wait until it shows `The controller is now listening on port 3000`. Press `Ctrl+C` to leave the log. The controller keeps running.

3. On node 1, write its address into its configuration. If the interface isn't `eth0`, also change `public_network_interface` in this file.

   ```bash
   cd ~/nextmini/examples/public-network
   sed -i 's/^public_network_addr = .*/public_network_addr = "192.0.2.2"/' node1-config.toml
   grep "^public_network" node1-config.toml
   ```

4. Check that node 1 reaches the controller. The command prints `The controller answers.`

   ```bash
   timeout 5 bash -c "</dev/tcp/192.0.2.1/3000" && echo "The controller answers."
   ```

5. Build and start node 1. Every later `docker compose` command in this terminal needs `CONTROLLER_IP` too.

   ```bash
   export CONTROLLER_IP=192.0.2.1
   docker compose -f node1-docker-compose.yml up -d --build
   ```

6. On node 2, do the same with its own files.

   ```bash
   cd ~/nextmini/examples/public-network
   sed -i 's/^public_network_addr = .*/public_network_addr = "192.0.2.3"/' node2-config.toml
   grep "^public_network" node2-config.toml
   export CONTROLLER_IP=192.0.2.1
   docker compose -f node2-docker-compose.yml up -d --build
   ```

7. Follow the log of node 2.

   ```bash
   docker compose -f node2-docker-compose.yml logs -f node2
   ```

   Wait until it shows `Controller signaled that all nodes are connected`. Press `Ctrl+C` to leave the log.

## Check the result

On the controller machine, list the nodes. There are two, each with the address that you gave it.

```bash
docker compose -f controller-docker-compose.yml exec postgres psql -U pgusr -d nextmini -c "SELECT id, private_network_name, public_network_addr FROM nodes ORDER BY id;"
```

```text
 id | private_network_name | public_network_addr
----+----------------------+---------------------
  1 | vm1-private          | 192.0.2.2:8080
  2 | vm2-private          | 192.0.2.3:8080
(2 rows)
```

On node 1, ping node 2 through the overlay. There is 0% packet loss.

```bash
docker compose -f node1-docker-compose.yml exec node1 ping -I utun -c 3 10.0.0.2
```

Measure a transfer. Start the server on this machine:

```bash
docker compose -f node1-docker-compose.yml exec -d node1 iperf3 -s -1
```

On node 2, send data for five seconds. The output ends with `iperf Done.` The rate depends on your network.

```bash
docker compose -f node2-docker-compose.yml exec node2 iperf3 -c 10.0.0.1 -t 5
```

## Clean up

Stop the nodes before the controller, in the terminals where you set `CONTROLLER_IP`. On node 1:

```bash
docker compose -f node1-docker-compose.yml down
git checkout -- node1-config.toml
```

On node 2:

```bash
docker compose -f node2-docker-compose.yml down
git checkout -- node2-config.toml
```

On the controller machine, `--volumes` also removes the database and the key for invites:

```bash
docker compose -f controller-docker-compose.yml down --volumes
docker volume ls
```

No volume named `public-network_state` is left. Clean up like this before you repeat the example.

## Let only invited nodes join

With an [invite](/docs/reference/controller#node-invites), the controller refuses other nodes, and each node talks to it over TLS. Begin after a cleanup.

1. On the controller machine, require invites and start the controller.

   ```bash
   sed -i '1i require_invite = true' controller-config.toml
   docker compose -f controller-docker-compose.yml up -d
   docker compose -f controller-docker-compose.yml logs -f controller
   ```

   Wait until it shows `The controller is now listening on port 3000`. Press `Ctrl+C` to leave the log.

2. Print the invite. Anyone who has this line can join, so do this in a private terminal and send the line privately.

   ```bash
   docker compose -f controller-docker-compose.yml exec -T controller /var/nextmini/controller invite
   ```

3. On node 1, put the line in place of `INVITE`, set the address and start the node. Keep this file private and out of Git.

   ```bash
   sed -i '1i invite = "INVITE"' node1-config.toml
   sed -i 's/^public_network_addr = .*/public_network_addr = "192.0.2.2"/' node1-config.toml
   docker compose -f node1-docker-compose.yml up -d
   ```

4. On node 2, do the same.

   ```bash
   sed -i '1i invite = "INVITE"' node2-config.toml
   sed -i 's/^public_network_addr = .*/public_network_addr = "192.0.2.3"/' node2-config.toml
   docker compose -f node2-docker-compose.yml up -d
   docker compose -f node2-docker-compose.yml logs -f node2
   ```

   Wait until it shows `Controller signaled that all nodes are connected`. Press `Ctrl+C` to leave the log.

5. On node 1, ping node 2 again.

   ```bash
   docker compose -f node1-docker-compose.yml exec node1 ping -I utun -c 3 10.0.0.2
   ```

6. Clean up as above. On the controller machine, also restore its configuration with `git checkout -- controller-config.toml`. Without `--volumes` the controller keeps its key, `signer.pem`, and your invites stay valid for the next start.

## Why the nodes use the host's network

Both nodes run with `network_mode: host`, so that they can use the machine's real interface and address from `node1-config.toml` and `node2-config.toml`. In a Docker bridge network they would only see addresses that the other machine can't reach.
