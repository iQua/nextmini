---
title: "Max mode"
description: "Run a three-node local path with a Max-mode ingress node and a controller-defined long flow."
---

This example sets up a three-node dataplane on one host. In `examples/simple-max/controller-config.toml`, node 1 is configured with `operating_mode = "max"`, the route is pinned to `[1, 2, 3]`, and a 1 GB flow is defined from node 1 to node 3. Node 1 opens a TCP connection for each flow, and node 2 splices it to node 3. Nodes 2 and 3 are in normal mode, so replies return over the shared links. See [Max mode](/docs/design/dataplane#max-mode).

To repeat the experiment, save any results and run `docker compose down --volumes` from the example directory first. The next launch gets a fresh database. A controller restart keeps registered nodes and completed flows.

From the repository root:

```bash
cd examples/simple-max
docker compose build
docker compose up
```

In another terminal, from the same directory, confirm that the topology is up:

```bash
docker compose ps
docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT COUNT(*) AS nodes_registered FROM nodes;"
```

The expected node count is `3`.

Verify the path can carry traffic end to end:

```bash
docker compose exec node1 ping -c 3 10.0.0.3
```

The controller starts the flow as soon as all links are up. Check that it is finished:

```bash
docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT id, flow_len_bytes, is_finished, finish_time - start_time AS milliseconds FROM flows;"
```

If you want to confirm the active Max-mode setting directly from the example config:

```bash
grep -nE "operating_mode|route =|flow_len" controller-config.toml
```

Stop containers when finished:

```bash
docker compose down --volumes
```
