---
title: "User-space TCP scheduling"
description: "Exercise weighted flows and link-rate limits in a three-node local Docker topology."
---

Two flows of 10 GB each share one link from node 1 to node 2. The link is limited to 100 MB/s (800 Mbps), and the flows have the weights 1 and 2. The example shows that the scheduler divides the link by these weights. Its folder keeps the name `smoltcp-test`.

## What you need

The [steps before you start](/docs/examples#before-you-start) and nothing else. The images are the same as in the [first example](/docs/examples/local/simple). When they are built, the example takes 2 minutes.

## Run it

1. In terminal 1, build the images.

   ```bash
   cd ~/nextmini/examples/smoltcp-test
   docker compose build
   ```

2. Start the network and leave it running.

   ```bash
   docker compose up
   ```

   Wait until the log shows `Broadcasting topology-ready signal`. The controller then starts both flows.

3. In terminal 2, look at the settings: the scheduler is `wrr` (weighted round robin), the link has `rate = 100_000_000` and the flows have `flow_weight = 1` and `flow_weight = 2`. Lines with `#` are not active.

   ```bash
   cd ~/nextmini/examples/smoltcp-test
   grep -nE "scheduler_type|flow_weight|rate =|bucket_size" controller-config.toml
   ```

4. Check that all three nodes registered. The count is `3`.

   ```bash
   docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT COUNT(*) AS nodes_registered FROM nodes;"
   ```

5. Ping node 2 from node 1 while the flows are running.

   ```bash
   docker compose exec node1 ping -c 3 10.0.0.2
   ```

6. The nodes write the bytes of each flow into the database every five seconds. Give them half a minute, then compare the average rates.

   ```bash
   sleep 30
   docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT encode(flow_id, 'hex') AS flow, round(avg(bytes) * 8 / 5 / 1000000) AS mbps FROM metrics WHERE local_node_id = 1 GROUP BY flow_id ORDER BY mbps;"
   ```

## Check the result

```text
               flow               | mbps
----------------------------------+------
 0a0000010a0000020000000000000000 |    0
 c0a80001c0a80002b1e022b800000000 |  232
 c0a80001c0a80002b1e122b800000000 |  508
(3 rows)
```

The first row is the ping. The last row is about twice the row before it, and together they stay just below 800 Mbps. The flows end after a few minutes, so measure before that.

## Repeat it or change it

Clean up first, because the controller doesn't repeat finished flows. The weights, the length and the link rate are in `controller-config.toml`. If you raise `rate`, raise `bucket_size` too: a bucket smaller than a few milliseconds of the rate keeps the link below it. `git checkout -- controller-config.toml` restores the file.

## Clean up

1. Press `Ctrl+C` in terminal 1.
2. In terminal 2, remove the containers, the network and the database:

   ```bash
   docker compose down --volumes
   docker compose ps --all
   ```

   The last command prints only the header line.
