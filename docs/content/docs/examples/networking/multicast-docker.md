---
title: "Multicast Docker Harness"
description: "Runs a source and two receivers with lossless multicast, artifact capture, and checksum-based verification."
---

The `examples/multicast-docker` harness runs PostgreSQL, the controller and five `nextmini_py` nodes in a dedicated Docker network. Source `1` sends a tensor through routers `2` and `3` to receivers `4` and `5`.

This page focuses on running the harness. For lifecycle semantics and packet-level behavior, see [Example: Multicast Flow Lifecycle](/docs/examples/networking/multicast-flow) and [Multicast integration guide](/docs/devel/multicast).

The source creates a group and installs two shortest-path trees from `controller-config.toml`. Tree `0` branches at node `2` and tree `1` branches at node `3`. Each receiver joins the group and writes a readiness file before the source starts sending. The receivers save their payloads alongside the source metadata under `examples/multicast-docker/artifacts`.

## Run

From the repository root:

```bash
cd examples/multicast-docker
docker compose up --build
```

The default run uses:

- source node ID `1`
- router node IDs `2` and `3`
- receiver node IDs `4` and `5`
- group label `demo-multicast`
- automatic tensor generation when no `--tensor-path` is provided

## Verification

Watch runtime logs:

```bash
cd examples/multicast-docker
docker compose logs -f controller source router_2 router_3 receiver_a receiver_b
```

From the repository root, check that both files arrived before comparing their checksums. The script compares only the files it finds.

```bash
test -s examples/multicast-docker/artifacts/receiver-4.bin &&
test -s examples/multicast-docker/artifacts/receiver-5.bin &&
uv run examples/multicast-docker/scripts/verify_received_files.py
```

A passing run prints `VERIFICATION PASSED: All receivers got identical data`.

You can also inspect generated artifacts:

```bash
cd examples/multicast-docker
ls -lah artifacts
cat artifacts/group-info.json
cat artifacts/tensor-metadata.json
```

## Cleanup

```bash
cd examples/multicast-docker
docker compose down --volumes
```

Remove generated receiver payloads and metadata if you want a fully clean workspace:

```bash
cd examples/multicast-docker
rm -f artifacts/receiver-*.bin artifacts/group-info.json artifacts/tensor-metadata.json artifacts/receiver-ready-*.json
```
