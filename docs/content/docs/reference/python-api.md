---
title: "Python API"
description: "User-facing nextmini_py documentation for Python applications."
---

`nextmini_py` is the Python surface for running the Rust dataplane inside the same process. It is meant for applications that want direct packet send/receive, multicast control, and optional lossless sessions without managing a separate TUN workflow. If you write your first program, begin with [A Python program as a node](/docs/traffic/python-node).

## Build and install

Install with CPython 3.13 and build either a develop wheel or a release wheel.

```bash
uv venv --python 3.13
source .venv/bin/activate
uv pip install maturin
maturin develop --locked --release -m python-api/Cargo.toml
# or:
maturin build --locked --release -m python-api/Cargo.toml
uv pip install --reinstall target/wheels/nextmini_py-*.whl
```

## Start a dataplane object

The constructor takes a node TOML path and returns a live runtime handle. It raises `RuntimeError` if the controller's first message is not the reply to the node's start-up request, or if the controller closes the connection without a reply.

```python
import nextmini_py as nm

dp = nm.Dataplane("/abs/path/to/node-config.toml")
print(dp.node_id)
```

Each object is one node. The constructor always turns the TUN interface off, so other programs on the machine cannot use this node's virtual address.

### Stop a node

A node runs as long as its `Dataplane` object. When the last reference goes, for example with `del dp`, the node stops in the background and closes its ports, its links and its controller connection. A call that is running in another thread also holds a reference. Receivers and awaited calls do not.

- Receivers that Python still holds and awaited calls that are still running raise `RuntimeError`. Transfers through the node end on the other nodes too, without success. TCP neighbors see the closed connections at once. Over QUIC, a stopped node looks like one whose process has died. The sending side of a transfer notices within about 10 seconds and the receiving side within about 30.
- A new `Dataplane` in the same process first waits until earlier nodes have stopped, so it can use the same ports. This wait takes at most 5 seconds for each node. In an asyncio program, use `await asyncio.to_thread(nm.Dataplane, path)`, because the constructor blocks the event loop.
- A stop discards everything that the node has not sent yet. Calls such as `send_to_node` and `set_group_routes` only queue a message, so wait for its confirmation before the last reference goes, for example with `wait_for_group_routes`. Keep a receiver or a relay until the sender's wait has ended. Its own wait can end before the sender has its confirmation, and other receivers may still need the data that it forwards.

### Processes and forks

Start other Python processes with the `spawn` method, or fork before the first `Dataplane`, because Nextmini's threads do not survive a fork. In a process forked later, the constructor and every call on a `Dataplane` or `PacketReceiver` raise `RuntimeError`. The parent's node goes on, also when the child drops its copies of the objects. The child does inherit the parent's open sockets, so the ports of a node stay in use until such a child has ended too.

### Run a node in each network namespace

In [namespace mode](/docs/run/namespace-mode#python), `nextmini --config-path nodes.toml -- .venv/bin/python worker.py` starts one copy of `worker.py` per namespace. Each copy starts its own node with `nextmini_py.Dataplane(os.environ["NEXTMINI_CONFIG"])`.

## Core classes

`Dataplane` is the entry point.  
`PacketBuilder` builds mutable payload buffers and converts them into `PacketView`.  
`PacketView` is the immutable payload object used by the send/receive APIs.  
`PacketReceiver` is returned by flow registration calls and yields `PayloadDelivery` objects through `recv` and `recv_async`.

## Unicast send and receive

The sender and the receiver are two nodes. On node 2, register for the flow before node 1 sends.

```python
import nextmini_py as nm

dp = nm.Dataplane("/abs/path/to/node2-config.toml")
receiver = dp.register_receiver_from_node(src_node_id=1, src_port=40000, dst_port=50000)
dp.wait_for_topology_ready(timeout_ms=30_000)

delivery = receiver.recv(timeout_ms=5_000)
if delivery is None:
    print("timed out")
else:
    print(delivery.src_ip, delivery.src_port, len(delivery.payload))
```

On node 1, send to node 2 with the same pair of ports.

```python
import nextmini_py as nm

dp = nm.Dataplane("/abs/path/to/node1-config.toml")
dp.wait_for_topology_ready(timeout_ms=30_000)

payload = nm.PacketView(b"hello")
dp.send_to_node(dst_node_id=2, frozen=payload, src_port=40000, dst_port=50000)
input("Press Enter when node 2 has printed the packet. ")
```

On [WireGuard links](/docs/reference/transport#wireguard-links), `send_to_node` raises an error if the payload is longer than the MTU minus 40 bytes, 1,240 by default.

`register_receiver_from_node` subscribes to a `(src_node_id, src_port, dst_port)` flow. If you omit the ports, both calls use `user_space_client_port` (45535) and `user_space_server_port` (8888) from the node file. `send_to_node` sends one `PacketView` as an IPv4/TCP payload. It raises `RuntimeError` before sending if the payload exceeds 65,495 bytes. The packet is not acknowledged or sent again if it is lost. Use a [lossless session](#lossless-sessions) when every byte must arrive.

A `PayloadDelivery` has `payload` (bytes), `frozen_payload` (a `PacketView`), `flow_id`, `src_ip`, `dst_ip`, `src_port` and `dst_port`. The fields `message_id`, `total_len` and `fragment_count` are always `None` today.

`recv(timeout_ms=None)` waits for a packet and returns `None` on timeout. Use `recv_async()` to await a packet. Both raise `RuntimeError` once the node has stopped, or after a later call has registered the same flow again. Blocking calls release the Python GIL so other threads can run.

## Multicast control

Group operations go through the same controller-facing dataplane path used by native binaries.

```python
import nextmini_py as nm

dp = nm.Dataplane("/abs/path/to/source-node.toml")
dp.wait_for_topology_ready(timeout_ms=30_000)

dp.create_group("training-run")
group_id, group_ip, src_node = dp.group_is_ready(timeout_ms=30_000)

dp.set_group_routes(group_id, [(src_node, 2), (2, 3)])
if not dp.wait_for_group_routes(group_id, src_node, min_routes=1, timeout_ms=30_000):
    raise TimeoutError("routes were not installed in time")

control_rx = dp.register_receiver_for_group(src_node_id=src_node, group_ip=group_ip)
```

Use this pattern for source-side orchestration:
1. create a group
2. wait for group assignment
3. optionally set group routes
4. wait until routes are visible locally

Receivers use `join_group(group_id)` to become members after the source has created the group, register a payload receiver with `register_receiver_for_group`, and can confirm membership with `wait_for_local_membership(group_id, timeout_ms=None)`. A member stops receiving after `leave_group(group_id)`. The controller refuses to join a node to a group that does not exist yet. The programs must therefore exchange the group ID first, for example with `send_to_node` as `examples/lp/toy/toy_demo.py` does.

The node that creates a group is its only source. The controller refuses route changes from any other node, and trees that repeat a tree ID or use one above 255. To install several trees, call `set_group_routes_multi(group_id, [(tree_id, edges), ...])` and pass the number of trees as `min_routes` when waiting.

**Each label works once per database.** The controller refuses a label that already exists. There is no call to delete a group. Use a new label for each run, or [reset the database](/docs/reference/controller#restarts-and-new-experiments).

**A refused call raises in the wait that follows it.** `create_group`, `join_group`, `leave_group` and the two route calls return before the controller answers. If it refuses, the matching wait raises `RuntimeError` with the call and the reason, also when the refusal arrived before the wait began.

| Refused call | Raises in |
| --- | --- |
| `create_group` | `group_is_ready` |
| `join_group` | `wait_for_local_membership` for the same group |
| `set_group_routes`, `set_group_routes_multi` | `wait_for_group_routes` for the same group |
| `leave_group` | No wait. The node logs a warning, as it does for every refusal. |

`wait_for_group_routes` also returns for routes that arrived before the call, for example when another member joined. To wait for the answer to your own call, take the earlier ones first:

```python
while dp.wait_for_group_routes(group_id, source_node_id, timeout_ms=0):
    pass
dp.set_group_routes(group_id, edges)
installed = dp.wait_for_group_routes(group_id, source_node_id, timeout_ms=30_000)
```

`group_is_ready` returns or raises once for each `create_group`, in the order of the calls. A wait that reaches its limit does not take back the call, so the late answer goes to the next `group_is_ready`. Repeating a join or a route call for a group discards the refusals of earlier ones that have already arrived. The controller sends refusals only to nodes that can read them. For an older node they stay in the controller log.

`wait_for_topology_ready(timeout_ms=None)` gates control-plane readiness before traffic start.

## Lossless sessions

A transfer uses a [dedicated stream](/docs/extend/node#lossless-transfer-streams) per tree and hop. A relay can also receive the data. Plain transfers use one tree. FEC sends coded symbols across trees and Cloudcast stripes whole blocks. All three modes require TCP or QUIC links, or WireGuard links with [`transfer_port`](/docs/reference/transport#transfers-and-split-tcp-beside-wireguard) on the controller. Otherwise the calls raise `RuntimeError`. Relays can read the data, also beside WireGuard links.

**Breaking change.** Remove `src_port` and `dst_port` from calls to `send_data`, `send_data_from_file`, `receive_data`, `receive_data_async` and `receive_data_to_file`. Passing either keyword raises `TypeError`. The packet methods `send_to_node`, `register_receiver_from_node` and `register_receiver_for_group` still accept both ports.

`send_data` and `send_data_from_file` return a new local ID on every call. Receivers get their own IDs. The group and source identify which transfers to match. Sends with the same key run in order. Both calls take a positive `block_size` in bytes, defaulting to 8,500. Plain transfers on one tree use at least 256 KiB per block on the wire unless paced. The maximum is 4 MiB for plain transfers and Cloudcast. See [block size limits](/docs/reference/lossless#block-size-limits) for pacing and FEC.

Both calls raise `RuntimeError` at startup if the requested block size exceeds the limit, even for a smaller buffer or file. A block over 4 MiB raises an error that includes the maximum in bytes.

```python
import nextmini_py as nm

dp_src = nm.Dataplane("/abs/path/to/source-node.toml")
dp_src.wait_for_topology_ready(timeout_ms=30_000)
dp_src.create_group("weights-sync")
group_id, group_ip, src_node = dp_src.group_is_ready(timeout_ms=30_000)
dp_src.set_group_routes(group_id, [(src_node, 2), (2, 3)])
if not dp_src.wait_for_group_routes(group_id, src_node, timeout_ms=30_000):
    raise TimeoutError("Group routes did not arrive")
input(f"Group ID {group_id}. Press Enter when nodes 2 and 3 report ready. ")

view = nm.PacketBuilder(size=4096)
view.write(b"...serialized payload...")
frozen = view.freeze()

send_sid = dp_src.send_data(
    group_id=group_id,
    dest_ip=group_ip,
    receiver_ids=[2, 3],
    buffer=frozen,
    block_size=8192,
)
print(dp_src.lossless_wait(send_sid, timeout_ms=60_000))
print(dp_src.lossless_receivers(send_sid))
```

To send a file next, have both receivers repeat the code starting at `recv_sid = dp_dst.receive_data(...)` below. Once both report ready, call `send_data_from_file` on the source. It takes a file `path` in place of `buffer` and maps the file read-only without copying it into Python. Use a nonempty file and leave it unchanged until the transfer ends.

```python
send_sid = dp_src.send_data_from_file(
    group_id=group_id,
    dest_ip=group_ip,
    receiver_ids=[2, 3],
    path="/abs/path/to/weights.bin",
    block_size=8192,
)
print(dp_src.lossless_wait(send_sid, timeout_ms=60_000))
```

Start the source on node 1 and run this receiver on both nodes 2 and 3 with their own node files. Enter the group ID printed by node 1. A receiver or relay waits up to 10 seconds for a missing route. A relay with a route already forwards immediately. If it also receives, wait for local membership before signaling readiness or the sender can report it missing.

```python
import asyncio
import nextmini_py as nm

dp_dst = nm.Dataplane("/abs/path/to/receiver-node.toml")
dp_dst.wait_for_topology_ready(timeout_ms=30_000)
group_id = int(input("Group ID from node 1? "))
dp_dst.join_group(group_id)
if not dp_dst.wait_for_local_membership(group_id, timeout_ms=30_000):
    raise TimeoutError("Local membership did not arrive")

recv_sid = dp_dst.receive_data(group_id, source_node_id=1)
print("Ready", dp_dst.node_id)

async def wait_for_session() -> None:
    ok = await dp_dst.lossless_wait_async(recv_sid, timeout_ms=60_000)
    if not ok:
        raise TimeoutError(f"lossless receive did not complete: {recv_sid}")

asyncio.run(wait_for_session())

payload = dp_dst.get_data_buffer(recv_sid, consume=True)
payload_bytes = bytes(payload.read())
print(len(payload_bytes), payload_bytes)
input("Press Enter when node 1 has printed its result. ")
```

Register with `receive_data(group_id, source_node_id)` or `await receive_data_async(group_id, source_node_id)`. The receiver learns the length and block size from the sender. Neither receive method accepts `expected_bytes` or `block_size`. To write directly to a file, use `receive_data_to_file(group_id, source_node_id, output_path)`. It creates missing parent folders and empties an existing file.

### Waiting for a transfer

On the sender, `lossless_wait` and `lossless_wait_async` return `True` only when every named receiver confirms delivery. After the wait, `lossless_receivers(session_id)` lists the confirmed node IDs in ascending order, even if the wait returned `False`. After `ready_grace_ms` (15 seconds by default), the sender continues with the receivers that are ready. If none are ready, it fails. A late registration waits for the next matching transfer.

An in-memory receiver reserves address space for the full object when the opening matches its registration. It fills the buffer as blocks arrive. On a receiver, the wait returns `True` when the local transfer completes. A failed reservation or write raises `RuntimeError`. Either endpoint returns `False` for an abort, an unknown ID or an expired `timeout_ms`. There is no timeout by default. A timeout cancels the transfer. A file may contain partial data.

Once a receive ends, `get_data_buffer` returns the available bytes even after failure. It raises `RuntimeError` while running and consumes the buffer unless you pass `consume=False`. Consuming a buffer removes its ID. The registry keeps every result until you wait for it. After a wait it keeps unconsumed buffers and the 1,024 most recent results without a buffer.

Ctrl-C during a synchronous `lossless_wait` raises `KeyboardInterrupt` and leaves the transfer running. Call `lossless_wait` again with the same session ID to resume waiting.

## Packet buffers

Use `PacketBuilder` when assembling payload data in pieces.

`PacketBuilder(size=4096)` creates a mutable staging buffer.  
`write()` appends bytes, and `freeze()` creates a sendable `PacketView`.  
`PacketView(data)` or `PacketView.from_buffer(data)` creates an immutable payload.  
`slice(start, length=None)` returns a subview, while `read()` exposes bytes and `__len__()` reports length.  
`memoryview(view)` reads a `PacketView` without a copy.

## Troubleshooting

`get_network_info()` returns the node ID, the private and public addresses and ports, the private interface, the controller address and the user-space address.

If no packets arrive, confirm the following:
- `Dataplane(...)` loaded a valid config
- the controller process is reachable
- `channel_capacity` and `operating_mode` fit your workload
- runtime logs are on with `RUST_LOG=info` or `RUST_LOG=debug`
