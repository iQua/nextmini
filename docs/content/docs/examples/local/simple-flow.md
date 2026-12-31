---
title: "Flows defined by the controller"
description: "Run controller-defined flows across four local dataplane containers on one host."
---

This example runs a local Docker topology with four Nextmini dataplane nodes (`node1` to `node4`), one controller, and Postgres. The behavior is defined in `examples/simple-flow/controller-config.toml`: TCP transport, FIFO scheduler, `flow_transport = "lossless_unicast"`, and three controller-driven flows from node 1 to node 2.

To repeat the experiment, save any results and run `docker compose down --volumes` from the example directory first. The next launch gets a fresh database. A controller restart keeps registered nodes and completed flows.

From the repository root:

```bash
cd examples/simple-flow
docker compose build
docker compose up
```

Leave it running. In another terminal, from the same directory, check that all services are running:

```bash
docker compose ps
```

Check that the controller has registered all four dataplane nodes:

```bash
docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT COUNT(*) AS nodes_registered FROM nodes;"
```

The expected count is `4`.

The controller starts the flows as soon as all links are up. They end within milliseconds, because a lossless flow may send two seconds of its `flow_rate` at once. Set `flow_len` to a larger number of bytes to see the rate limit. Check that all three are finished:

```bash
docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT id, flow_len_bytes, is_finished, finish_time - start_time AS milliseconds FROM flows ORDER BY id;"
```

You can also verify dataplane addressing from the default `10.0.0.0/16` assignment:

```bash
docker compose exec node1 ip addr show | grep 10.0.0.1
docker compose exec node2 ip addr show | grep 10.0.0.2
```

Stop the example when finished:

```bash
docker compose down --volumes
```
