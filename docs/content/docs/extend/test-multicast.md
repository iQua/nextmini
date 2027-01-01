---
title: "Test multicast"
description: "Check groups and trees after a change: first the unit tests, then real nodes, then 1 GB in Docker, with every switch of the example."
---

You have changed how a node copies packets to its next hops. Do both receivers still get every byte? And does a relay that is also a receiver still pass everything on?

Go from fast to slow. Each step finds other mistakes, and most are found in the first one.

## Step 1: unit tests

They know small trees and check the exact next hops. No network is needed.

```bash
cargo nextest run --locked -p nextmini -p controller -E 'test(group) or test(multicast) or test(tree)'
```

```text
     Summary [   6.107s] 130 tests run: 130 passed, 1119 skipped
```

The tables of a node are tested in `dataplane/src/node/route.rs`, and the trees of the controller in `controller/src/utils.rs` and `controller/tests/`.

## Step 2: real nodes

The [testbed](/docs/extend/testbed) sends files along trees between real nodes, with one tree and with two, and kills a relay in between:

```bash
./testbed/run e2e -k 'plain_transfer or coded_transfer or python_transfer' -v
```

```text
testbed/e2e/test_plain_transfer.py::test_relay_and_two_leaves_receive_a_plain_file[tcp] PASSED [ 70%]
…
================ 20 passed, 366 deselected in 68.46s (0:01:08) =================
```

## Step 3: 1 GB in Docker

[Error correction over several trees](/docs/traffic/error-correction) sends 1 GB from node 1 to nodes 4 and 5. Follow that page. Its containers compile the Python module from your folder, so they test your change. It shows that:

- a group can be created, and nodes can join it,
- the routes of two trees arrive,
- both receivers get the same bytes.

**A second run needs a new name.** The name of a group must be new in the database. So remove the containers first, or set `GROUP_LABEL`:

```bash
cd examples/multicast-docker
docker compose down --volumes
docker compose up --build
```

### What the log should show

```bash
docker compose logs -f controller source router_2 router_3 receiver_a receiver_b
```

1. The source gets the number and the address of its group, then the routes, and waits for the receivers.
2. Each receiver joins, gets its routes and writes `receiver-ready-<number>.json` into `artifacts/`. The source waits for these files.
3. The source sends, and each receiver writes `receiver-<number>.bin`.

If it stops at one of these points, ask the database what the controller knows:

```bash
docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT * FROM groups;"
docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT * FROM group_members ORDER BY group_id, node_id;"
```

### Change the run

Your shell can set four variables, for example `GROUP_LABEL=second docker compose up`:

| Variable | Default | Meaning |
| --- | --- | --- |
| `GROUP_LABEL` | `demo-multicast` | Name of the group |
| `RECEIVER_IDS` | `4,5` | The receivers that the source waits for |
| `SOURCE_NODE_ID` | `1` | The node that the receivers expect as the source |
| `SKIP_BUILD` | `0` | `1` takes a finished wheel in place of compiling |

`RUST_LOG` works too. All others stand in `docker-compose.yml`, where you can change them:

| Variable | In the file | Meaning |
| --- | --- | --- |
| `GROUP_TIMEOUT` | 300 | How long the source waits for the group, the nodes and the receivers, in seconds |
| `RECEIVE_TIMEOUT_MS` | 300000 | How long a receiver waits |
| `ARTIFACT_DIR` | `/artifacts` | Folder for the results |
| `CLEAN_SHARED_DIRS` | not set, which means `1` | `0` keeps the results of the last run. Add it to the `source` service. |
| `NEXTMINI_PY_WHEEL` | a wheel for x86_64 | The wheel for `SKIP_BUILD=1` |

The program `scripts/multicast_node.py` also has options that you can add to the `command` lines:

| Option | Meaning |
| --- | --- |
| `--group-label`, `--receiver-ids`, `--source-node-id`, `--receive-timeout-ms`, `--artifact-dir` | The same as the variables above |
| `--tensor-path` | Sends this file in place of a new tensor in `tensor-auto-1g.pt` |
| `--generate-tensor` | Makes the tensor. Without `--tensor-path`, it does so anyway. |
| `--chunk-size` | Block size in bytes, 8,500 at first |
| `--sink-path` | File for what a receiver gets |
| `--fec` | Only for the log. The [node file](/docs/reference/lossless) of the source decides whether the transfer is coded. |
| `--payload-count`, `--expected-bytes` | Only for the log and the speed in it |

## What no step covers

**A member that leaves.** The example never calls `leave_group`. Stopping a container isn't the same: the node stays a member in the database, and if you stop `receiver_b` before the transfer starts, the source waits for it until the time is over. Write a [Python program](/docs/reference/python-api#multicast-control) that calls `leave_group(group_id)` if your change concerns this.

## Clean up

```bash
docker compose down --volumes
rm -f artifacts/*.pt artifacts/*.bin artifacts/*.json
```

## What to remember

- Unit tests check the tree, the testbed the nodes, and the example the whole way.
- Each run needs a new database or a new name for the group.
- A stopped node is still a member.
