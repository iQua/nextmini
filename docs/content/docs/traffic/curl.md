---
title: "A download through a proxy"
description: "curl downloads 50 GB over five nodes, although neither curl nor the web server is a node."
---

Your client and your server run on machines of their own. You don't want to make nodes of them, but their traffic should cross your network. How does it get in?

Through a **proxy**. The client connects to the first node and says: "please connect me to this server". The last node makes the connection to the server. In between, the data takes your route. `curl`, web browsers and many other programs can use such a proxy. The protocol is called SOCKS5.

Here `curl` downloads a file of 50 GB over a path of five nodes. The route is `[1, 2, 3, 4, 5, 6, 7]`: 1 is the client, 2 to 6 are the nodes and 7 is the server. Because the ends of this route aren't nodes, the first node opens the proxy at port 8081.

The nodes join the connections with [splice](/docs/links/splice), as in max mode. So they are fast, but rates and queues don't apply. This works only with TCP links.

## What you need

The [steps before you start](/docs/install#before-you-start). TCP port 8080 must be free too. The file is sparse and is not saved, so it takes no disk space. The images of the nodes are the same as in the [first example](/docs/first-run). When they are built, both runs on this page take 5 minutes.

## Run it

1. In terminal 1, check the route and build the images.

   ```bash
   cd ~/nextmini/examples/curl
   grep "^route = " controller-config.toml
   docker compose build
   ```

2. Start everything and leave it running.

   ```bash
   docker compose up
   ```

   Wait until the log shows `--- End Metrics ---`. The client waits 30 seconds before the download, so that all nodes are linked.

3. In terminal 2, print the client's result.

   ```bash
   cd ~/nextmini/examples/curl
   docker compose logs external_client
   ```

4. Look at the server and at the first node.

   ```bash
   docker compose logs external_server
   docker compose logs --tail 20 node2
   ```

## Check the result

```text
--- Performance Metrics (Full Download) ---
HTTP Code: 200
Total Time: 17.409427s
Download Speed: 3083799582 bytes/sec
Content Length Downloaded: 53687091200 bytes
--- End Metrics ---
```

The status code is 200 and the length is exactly 53687091200 bytes. The server's log has `"GET /large_test.dat HTTP/1.1" 200`. Time and speed depend on your machine. The client also prints the speed in Gbps.

## Repeat it or change it

The generator writes the files for another number of nodes. First remove the old containers and database. Otherwise the controller keeps the old route.

1. Press `Ctrl+C` in terminal 1.
2. In terminal 1, remove the old run and write the files for six nodes.

   ```bash
   docker compose down --volumes
   python3 nodes.py --nodes 6
   ```

   This changes `docker-compose.yml`, `controller-config.toml` and `src/client.sh`. Without `--nodes` the generator uses three nodes. The addresses are in `172.16.8.0/24`, which limits the number.

3. Check the new route, `[1, 2, 3, 4, 5, 6, 7, 8]`, and the new server address, `172.16.8.11`.

   ```bash
   grep "^route = " controller-config.toml
   grep "^TARGET=" src/client.sh
   ```

4. Build again.

   ```bash
   docker compose build
   ```

5. Start it.

   ```bash
   docker compose up
   ```

   Wait until the log shows `--- End Metrics ---`. The status code and the length are the same as before.

To repeat a run without a change, only do the cleanup below and begin again with step 2.

## Clean up

1. Press `Ctrl+C` in terminal 1.
2. In terminal 2, remove the containers, the network and the database, and restore the files that `nodes.py` changed:

   ```bash
   docker compose down --volumes
   docker compose ps --all
   git checkout -- .
   git status --short .
   ```

   `ps` prints only the header line, and `git status` prints nothing.

## What the files do

- `docker-compose.yml` starts the client, the server, the controller, PostgreSQL and the nodes, one node after the other.
- `controller-config.toml` holds the route.
- `src/client.sh` waits, runs `curl` through the proxy at `172.16.8.5:8081` and prints the numbers.

If another project uses the network `172.16.8.0/24`, leave it running and choose another private range in `docker-compose.yml`, `nodes.py` and `src/client.sh`.
