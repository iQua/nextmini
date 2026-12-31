---
title: "Docker on one machine"
description: "What Docker adds to a node, and how a script turns five containers into 100."
---

In [your own experiment](/docs/own-experiment), you copied the file `docker-compose.yml` without looking inside. What does it do for the five nodes? And do you have to write 100 services by hand if you want 100 nodes?

## One node, one container

The network between the nodes is described in `controller-config.toml`. The Compose file says only which programs run. For node 1 of the [five nodes](/docs/own-experiment), it comes down to this:

```yaml
node1:
  build:
    context: ../..
    dockerfile: dataplane/Dockerfile
  cap_add: [NET_ADMIN]
  devices: [/dev/net/tun]
  depends_on: [controller]
  command: /var/nextmini/nextmini --node-id 1 controller:3000
```

- `build` compiles the node once. All five services share the same image.
- `NET_ADMIN` and `/dev/net/tun` let the node make its interface `utun`, but only inside its container. Your machine keeps its own interfaces.
- The command gives the node its number and the address of the controller. Everything else it [learns from the controller](/docs/how-it-works/controller).

To add node 6, you would copy these lines, write `--node-id 6` and add its links to `controller-config.toml`.

For 100 nodes, let a script do it. The example `examples/multi-nodes` writes a Compose file with as many services as you like and links every node with every other.

How many links is that? Each of the 100 nodes has 99 neighbors, and each link belongs to two nodes: **100 × 99 / 2 = 4,950 links.** With a route in each direction, there are 9,900 routes. You will find this number in the database.

## What you need

The [steps before you start](/docs/install#before-you-start) and Python 3. The images are the same as in the [first example](/docs/first-run). When they are built, the example takes 3 minutes.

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

8. Count the routes that the controller computed.

   ```bash
   docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT count(*) FROM routes;"
   ```

## Check the result

The ping has 0% packet loss, 100 nodes are running, and there are 9,900 routes:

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

For more nodes than this, a container for each one is a lot of weight. The [next page](/docs/run/namespace-mode) leaves the containers away.
