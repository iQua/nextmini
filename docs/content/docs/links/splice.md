---
title: "Splice throughput"
description: "How fast do three nodes pass a stream on, if they never touch it? And how programs outside the network use it."
---

A relay in [max mode](/docs/links/max-mode) lets the kernel move the data. How much gets through three of them in a row?

This page measures it with a client and a server that aren't nodes at all. The client speaks to the first node as to a **SOCKS5 proxy**: "please connect me to this address". Many programs can do that, for example `curl` and web browsers. The nodes pass the connection on and join it with `splice`, a call of Linux that moves data between two connections without copying it into the program.

The route is `[1, 2, 3, 4, 5]`. 1 is the client, 2 to 4 are the nodes and 5 is the server. Because the two ends of this route aren't nodes, the first node opens the proxy.

## What you need

The [steps before you start](/docs/install#before-you-start). TCP port 8080 must be free too. The images of the nodes are the same as in the [first example](/docs/first-run). When they are built, both runs on this page take 4 minutes.

## Run it

1. In terminal 1, build the images.

   ```bash
   cd ~/nextmini/examples/splice-test
   docker compose build
   ```

2. Start everything and leave it running.

   ```bash
   docker compose up
   ```

   Wait until the log shows `Throughput:`. The client waits about half a minute before it connects.

3. In terminal 2, follow the client and the server.

   ```bash
   cd ~/nextmini/examples/splice-test
   docker compose logs -f external_client external_server
   ```

   Wait until you see `Total sent:`. Press `Ctrl+C` in terminal 2 to leave the logs. The containers keep running.

## Check the result

The client reports that the proxy accepted it. Then both sides print a line per second with almost the same total:

```text
external_client  | SOCKS5 tunnel established successfully
external_server  | Throughput: 34.01 Gbps, Total received: 69.87 GB.
external_client  | Send Throughput: 34.21 Gbps, Total sent: 69.92 GB.
```

The rate depends on your machine. Per second, more than 4 GB passed the three nodes here. The test has no end. Stop it when you have seen enough.

## Repeat it or change it

To use five nodes, first remove the old containers and database. Otherwise the controller keeps the old route.

1. Press `Ctrl+C` in terminal 1.
2. In terminal 1, remove the old run and write the files for five nodes.

   ```bash
   docker compose down --volumes
   python3 nodes.py -n 5
   ```

   This changes `docker-compose.yml`, `controller-config.toml` and `src/client.rs`.

3. Check the new route `[1, 2, 3, 4, 5, 6, 7]` and the new server address `172, 16, 8, 10`.

   ```bash
   grep "^route = " controller-config.toml
   grep "let target_ip" src/client.rs
   ```

4. Build again, because the address is compiled into the client.

   ```bash
   docker compose build
   ```

5. Start it.

   ```bash
   docker compose up
   ```

   Wait until the log shows `Throughput:`.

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
