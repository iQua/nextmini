---
title: "Testing multicast"
description: "Run the Docker harness for multicast delivery and learn what it does not cover."
---

This guide validates end-to-end multicast behavior through `nextmini_py` using the dockerized harness in `examples/multicast-docker`.

## Scope

This run verifies:

- Group creation and membership (`create_group`, `group_is_ready`, `join_group`). The harness does not call `leave_group`.
- Route installation and readiness checks (`wait_for_topology_ready`, `wait_for_group_routes`).
- Payload delivery from source to multiple receivers.

## Prerequisites

- Docker and Docker Compose.
- `maturin` available inside the containers (handled by the harness scripts).
- From repo root: `examples/multicast-docker/` exists and contains `docker-compose.yml`.

## Harness inputs (what is currently wired)

The current harness uses these arguments and environment values:

From your shell, Compose passes on only `GROUP_LABEL`, `RECEIVER_IDS`, `SOURCE_NODE_ID`, `SKIP_BUILD` and `RUST_LOG`. To change any other environment value below, edit `docker-compose.yml`.

- `GROUP_LABEL` (environment) → forwarded as `--group-label`.
- `RECEIVER_IDS` (environment) → forwarded as `--receiver-ids`.
- `SOURCE_NODE_ID` (environment) → forwarded as `--source-node-id`.
- `GROUP_TIMEOUT` (environment) → default wait timeout used for group creation, topology readiness, and receiver coordination. The Compose file sets 300 seconds for the source.
- `RECEIVE_TIMEOUT_MS` (environment) → forwarded as `--receive-timeout-ms`. The Compose file sets 300,000 for the receivers.
- `ARTIFACT_DIR` (environment) → forwarded as `--artifact-dir` (defaults to `/artifacts`).
- `CLEAN_SHARED_DIRS` (environment, default `1`) → controls whether source clears `artifacts/` and shared tensors before each run.
- `SKIP_BUILD` / `NEXTMINI_PY_WHEEL` (environment) → choose between compiling in-container and using a provided wheel. The wheel path in the Compose file is for x86_64.
- `--chunk-size` (CLI) controls transfer chunk size.
- `--tensor-path` (CLI), or implicit `--generate-tensor` on source (the default path is `/workspace/tensors/tensor-auto-1g.pt`).
- `--sink-path` (CLI) overrides per-receiver payload output file.
- `--fec` (CLI, also accepts `FEC` env: `off` / `on`) is a runtime hint only; dataplane behavior is controlled by controller/runtime config.
- `--payload-count`, `--expected-bytes` (CLI) are optional reporting hints for logs and throughput calculations; receiver registration no longer depends on them.

## Run the harness

From the repository root:

```bash
cd examples/multicast-docker
docker compose up --build
```

To keep the artifacts of an earlier run, add `CLEAN_SHARED_DIRS: "0"` to the environment of the `source` service in `docker-compose.yml` first.

## Validate behavior

1. Tail logs while services run:

```bash
docker compose logs -f controller source router_2 router_3 receiver_a receiver_b
```

2. Confirm the source logs show:

- group creation acknowledged (`group_is_ready` returned group ID/IP),
- multicast routes installed,
- payload/session send started.

3. Confirm each receiver logs:

- wrote `receiver-ready-<node_id>.json` under `artifacts/`, which the source waits for,
- joined membership,
- routes installed locally,
- payload/session receive completion.

4. Inspect produced artifacts:

```bash
ls -lah artifacts/
cat artifacts/group-info.json
```

Expected outputs include receiver payload files (`receiver-*.bin`) and group metadata.

## Repeat a run

The group label is already taken in the database of the previous run. Remove the containers first so the next run starts with an empty database, or set a new `GROUP_LABEL`.

```bash
docker compose down --volumes
docker compose up --build
```

## What the harness does not cover

The harness does not test a member that leaves. The source waits for all five nodes in the topology and for every receiver in `RECEIVER_IDS`, so it times out if you stop `receiver_b` before the transfer starts. A stopped container also stays a member in the database, because only `leave_group` removes one. Call `leave_group(group_id)` from your own [Python program](/docs/python-api#multicast-control) to test that case.

## Optional DB sanity checks

```bash
docker compose exec postgres psql -U pgusr -d nextmini -c "select * from groups;"
docker compose exec postgres psql -U pgusr -d nextmini -c "select * from group_members order by group_id, node_id;"
```

These queries show the stored groups and members.
