---
title: "Three nodes on one machine"
description: "Build a three-node overlay in Docker, check connectivity and run iperf3."
---

This example starts PostgreSQL, the controller and three nodes in Docker. The controller links all nodes with each other. No port is opened on your machine.

## What you need

The [steps before you start](/docs/examples#before-you-start) and nothing else. The first build took 6 minutes on our machine, and the images and Docker's build cache need 7 GB. The steps after it take 2 minutes.

## Run the short test

CI runs the same script on every pull request. It builds the images, starts the network, pings nodes 2 and 3 from node 1 and removes everything again.

In terminal 1:

```bash
cd ~/nextmini
./examples/simple/quick-start.sh
echo "Exit code $?"
```

The test passed if both pings report `3 packets transmitted, 3 received, 0% packet loss` and the last line is `Exit code 0`.

## Run it step by step

1. In terminal 1, build and start the network. The command returns when all containers are healthy.

   ```bash
   cd ~/nextmini/examples/simple
   docker compose up --build --wait --wait-timeout 90
   ```

2. List the containers. You see `postgres`, `controller` and `node1` to `node3`, all `Up`.

   ```bash
   docker compose ps
   ```

3. Look at the address of node 1. The interface `utun` has `10.0.0.1`. Nodes 2 and 3 have `10.0.0.2` and `10.0.0.3`.

   ```bash
   docker compose exec node1 ifconfig utun
   ```

4. Ping the other two nodes through the overlay.

   ```bash
   docker compose exec node1 ping -I utun -c 3 -w 15 10.0.0.2
   docker compose exec node1 ping -I utun -c 3 -w 15 10.0.0.3
   ```

5. Start an `iperf3` server on node 1. It runs in the background and ends after one transfer.

   ```bash
   docker compose exec -d node1 iperf3 -s -1
   ```

6. Send data from node 2 for five seconds.

   ```bash
   docker compose exec node2 iperf3 -c 10.0.0.1 -t 5
   ```

## Check the result

Each ping ends like this, with 0% loss:

```text
--- 10.0.0.2 ping statistics ---
3 packets transmitted, 3 received, 0% packet loss, time 2004ms
```

`iperf3` prints one line per second and ends with `iperf Done.` The rate depends on your machine.

## Repeat it or change it

For a fresh start, clean up as below and begin again with step 1. The number of nodes and the topology are in `controller-config.toml`. [Topologies and routes](/docs/examples/local/routes) explains the settings.

## Clean up

In terminal 1, remove the containers, the network and the database:

```bash
docker compose down --volumes
docker compose ps --all
```

The last command prints only the header line.
