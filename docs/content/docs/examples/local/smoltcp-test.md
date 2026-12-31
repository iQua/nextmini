---
title: "User-space TCP scheduling"
description: "Exercise weighted flows and link-rate limits in a three-node local Docker topology."
---

This scenario runs three dataplane nodes and uses controller-defined TCP flows to test scheduling behavior. The example keeps its original directory name. `examples/smoltcp-test/controller-config.toml` sets `scheduler_type = "wrr"`, applies a link rate from node 1 to node 2, and defines two long flows from node 1 to node 2 with weights `1` and `2`.

To repeat the experiment, save any results and run `docker compose down --volumes` from the example directory first. The next launch gets a fresh database. A controller restart keeps registered nodes and completed flows.

From the repository root:

```bash
cd examples/smoltcp-test
docker compose build
docker compose up
```

In another terminal, from the same directory, check that all services are healthy and all dataplane nodes are registered:

```bash
docker compose ps
docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT COUNT(*) AS nodes_registered FROM nodes;"
```

The expected node count is `3`.

Each flow sends 10 GB, so the run takes a few minutes. The nodes report the bytes of each flow every five seconds. After half a minute, compare the two flows. The one with weight `2` should get about twice the rate of the other, and together they should stay just below the link rate of 800 Mbps.

```bash
docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT encode(flow_id, 'hex') AS flow, round(avg(bytes) * 8 / 5 / 1000000) AS mbps FROM metrics WHERE local_node_id = 1 GROUP BY flow_id;"
```

To confirm the test inputs before or after a run:

```bash
grep -nE "scheduler_type|flow_weight|rate =|bucket_size" controller-config.toml
```

You can also confirm basic reachability between the two flow endpoints:

```bash
docker compose exec node1 ping -c 3 10.0.0.2
```

Stop the containers when done:

```bash
docker compose down --volumes
```
