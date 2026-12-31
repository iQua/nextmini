---
title: "Many nodes on one machine"
description: "Generates and runs a large Docker Compose topology (default 100 dataplane nodes) for scale testing on a single machine."
---

This example starts 100 nodes on one machine, each in its own container, and links all of them with each other.

## What you need

The [steps before you start](/docs/examples#before-you-start) and Python 3. The images are the same as in the [first example](/docs/examples/local/simple). When they are built, the example takes 3 minutes.

## Run it

1. In terminal 1, check that the generator and the controller use the same number of nodes, 100.

   ```bash
   cd ~/nextmini/examples/multi-nodes
   grep "^NUM_NODES" generate_compose.py
   grep "n_nodes" controller-config.toml
   ```

2. Write `docker-compose.yml` and count its nodes. The count is `100`.

   ```bash
   python3 generate_compose.py
   grep -cE "^    node[0-9]+:" docker-compose.yml
   ```

3. Build the images.

   ```bash
   docker compose build
   ```

4. Start everything in the background. The nodes start one after the other.

   ```bash
   docker compose up -d
   ```

5. Follow the controller.

   ```bash
   docker compose logs -f controller
   ```

   Wait until the log shows `Broadcasting topology-ready signal`. Then every node is linked. Press `Ctrl+C` in terminal 1 to leave the log. The containers keep running.

6. Ping the last node from the first one.

   ```bash
   docker compose exec node1 ping -c 3 10.0.0.100
   ```

7. Count the running nodes and look at the log of the last one.

   ```bash
   docker compose ps --services | grep -c "^node"
   docker compose logs --tail 5 node100
   ```

## Check the result

The ping has 0% packet loss, and 100 nodes are running:

```text
3 packets transmitted, 3 received, 0% packet loss, time 2045ms
```

## Repeat it or change it

Clean up before you change the number, because the old file is needed to remove the old containers. Then set the new number in two places, `NUM_NODES` in `generate_compose.py` and `n_nodes` in `controller-config.toml`, and begin again with step 1. The addresses are in one `/24` network, so stay below 250 nodes. To restore the files, run `git checkout -- .` in this folder.

## Clean up

In terminal 1, remove the containers, the network and the database:

```bash
docker compose down --volumes
docker compose ps --all
```

The last command prints only the header line.
