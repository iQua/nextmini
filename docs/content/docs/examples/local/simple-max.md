---
title: "Max mode"
description: "Run a three-node local path with a Max-mode ingress node and a controller-defined long flow."
---

In [max mode](/docs/design/dataplane#max-mode), a node opens a TCP connection for each flow, and the next nodes splice it. Here node 1 runs in max mode and sends 1 GB over node 2 to node 3. Nodes 2 and 3 run in normal mode.

## What you need

The [steps before you start](/docs/examples#before-you-start) and nothing else. The images are the same as in the [first example](/docs/examples/local/simple). When they are built, the example takes 2 minutes.

## Run it

1. In terminal 1, build the images.

   ```bash
   cd ~/nextmini/examples/simple-max
   docker compose build
   ```

2. Start the network and leave it running.

   ```bash
   docker compose up
   ```

   Wait until the log shows `Broadcasting topology-ready signal`. The controller then starts the flow.

3. In terminal 2, look at the settings: node 1 has `operating_mode = "max"`, the route is `[1,2,3]` and the flow has 1,000,000,000 bytes.

   ```bash
   cd ~/nextmini/examples/simple-max
   grep -nE "operating_mode|route =|flow_len" controller-config.toml
   ```

4. Check that all three nodes registered. The count is `3`.

   ```bash
   docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT COUNT(*) AS nodes_registered FROM nodes;"
   ```

5. Ping node 3 from node 1.

   ```bash
   docker compose exec node1 ping -c 3 10.0.0.3
   ```

6. Look at the flow.

   ```bash
   docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT id, flow_len_bytes, is_finished, finish_time - start_time AS milliseconds FROM flows;"
   ```

## Check the result

The ping has 0% packet loss, and the flow is finished (`t`):

```text
 id | flow_len_bytes | is_finished | milliseconds
----+----------------+-------------+--------------
  1 |     1000000000 | t           |         1860
(1 row)
```

If it still says `f`, repeat step 6 after a few seconds. The time depends on your machine.

## Repeat it or change it

Clean up first, because the controller doesn't repeat a finished flow. To compare with normal mode, put `#` before the active `operating_mode` line in `controller-config.toml`, then begin again with step 2. `git checkout -- controller-config.toml` restores the file.

## Clean up

1. Press `Ctrl+C` in terminal 1.
2. In terminal 2, remove the containers, the network and the database:

   ```bash
   docker compose down --volumes
   docker compose ps --all
   ```

   The last command prints only the header line.
