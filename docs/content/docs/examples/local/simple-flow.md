---
title: "Flows defined by the controller"
description: "Run controller-defined flows across four local dataplane containers on one host."
---

The controller can start flows by itself. Here it sends three lossless flows from node 1 to node 2 in a network of four nodes. The flows are defined in `controller-config.toml`.

## What you need

The [steps before you start](/docs/examples#before-you-start) and nothing else. The images are the same as in the [first example](/docs/examples/local/simple). When they are built, the example takes 2 minutes.

## Run it

1. In terminal 1, build the images.

   ```bash
   cd ~/nextmini/examples/simple-flow
   docker compose build
   ```

2. Start the network and leave it running.

   ```bash
   docker compose up
   ```

   Wait until the log shows `Broadcasting topology-ready signal`. The controller then starts the flows.

3. In terminal 2, check that all four nodes registered.

   ```bash
   cd ~/nextmini/examples/simple-flow
   docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT COUNT(*) AS nodes_registered FROM nodes;"
   ```

   The count is `4`.

4. Look at the flows.

   ```bash
   docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT id, flow_len_bytes, is_finished, finish_time - start_time AS milliseconds FROM flows ORDER BY id;"
   ```

## Check the result

All three flows are finished (`t`):

```text
 id | flow_len_bytes | is_finished | milliseconds
----+----------------+-------------+--------------
  1 |       10000000 | t           |           23
  2 |       20000000 | t           |           18
  3 |       10000000 | t           |           18
(3 rows)
```

The milliseconds differ from run to run. They are small because a lossless flow may send two seconds of its `flow_rate` at once.

## Repeat it or change it

Clean up first, because the controller doesn't repeat finished flows. Each `[[flows]]` entry in `controller-config.toml` has a source, a destination and a `flow_spec`. Set `flow_len` to more bytes, for example `{ Bytes = 100_000_000 }`, to see the limit of 10 MB/s. `git checkout -- controller-config.toml` restores the file.

## Clean up

1. Press `Ctrl+C` in terminal 1.
2. In terminal 2, remove the containers, the network and the database:

   ```bash
   docker compose down --volumes
   docker compose ps --all
   ```

   The last command prints only the header line.
