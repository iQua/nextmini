---
title: "Python API"
description: "User-facing nextmini_py documentation for Python applications."
---

`nextmini_py` is the Python surface for running the Rust dataplane inside the same process. It is meant for applications that want direct packet send/receive, multicast control, and optional lossless sessions without managing a separate TUN workflow.

## Build and install

Install with CPython 3.13 and build either a develop wheel or a release wheel.

```bash
pip install maturin
maturin develop --release -m python-api/Cargo.toml
# or:
maturin build --release -m python-api/Cargo.toml
pip install target/wheels/nextmini_py-*.whl
```

## Start a dataplane object

The constructor takes a node TOML path and returns a live runtime handle. It raises `RuntimeError` if the controller's first message is not the reply to the node's start-up request, or if the controller closes the connection without a reply.

```python
import nextmini_py as nm

dp = nm.Dataplane("/abs/path/to/node-config.toml")
print(dp.node_id)
```

Keep the object alive while sending, receiving, or coordinating sessions.

## Core classes

`Dataplane` is the entry point.  
`PacketBuilder` builds mutable payload buffers and converts them into `PacketView`.  
`PacketView` is the immutable payload object used by the send/receive APIs.  
`PacketReceiver` is returned by flow registration calls and yields `PayloadDelivery` objects through `recv` and `recv_async`.

## Unicast send and receive

Register a receiving flow, send a payload to a destination node, then wait for delivery.

```python
import nextmini_py as nm

dp = nm.Dataplane("/abs/path/to/node-config.toml")
receiver = dp.register_receiver_from_node(src_node_id=1, src_port=40000, dst_port=50000)

payload = nm.PacketView(b"hello")
dp.send_to_node(dst_node_id=2, frozen=payload, src_port=40000, dst_port=50000)

delivery = receiver.recv(timeout_ms=5_000)
if delivery is None:
    print("timed out")
else:
    print(delivery.src_ip, delivery.src_port, len(delivery.payload))
```

`register_receiver_from_node` subscribes to a `(src_node_id, src_port, dst_port)` flow. `send_to_node` sends one `PacketView` as an IPv4/TCP payload. It raises `RuntimeError` before sending if the payload exceeds 65,495 bytes.

`recv(timeout_ms=None)` waits for a packet and returns `None` on timeout. Use `recv_async()` to await a packet. Blocking calls release the Python GIL so other threads can run.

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

Receivers use `join_group(group_id)` to become members, register a payload receiver with `register_receiver_for_group`, and optionally wait with `wait_for_local_membership`.

`wait_for_topology_ready(timeout_ms=None)` gates control-plane readiness before traffic start.

## Lossless sessions

Lossless sessions use a session ID derived from the group ID and the source node ID. All lossless sends and receives use the shared packet links, whether a node runs in normal or max mode.

**Breaking change.** Remove `src_port` and `dst_port` from calls to `send_data`, `send_data_from_file`, `receive_data`, `receive_data_async` and `receive_data_to_file`. Passing either keyword raises `TypeError`. The packet methods `send_to_node`, `register_receiver_from_node` and `register_receiver_for_group` still accept both ports.

`send_data` and `send_data_from_file` return a session ID. Both take a positive `block_size` in bytes, defaulting to 8,500. In plain and Cloudcast modes the maximum is 65,451 bytes. In FEC mode each symbol can carry up to 65,443 bytes. See [block size limits](/docs/config/lossless#block-size-limits) for the FEC calculation.

Both calls raise `RuntimeError` at startup if the requested block size exceeds the limit, even for a smaller buffer or file. The error includes the maximum block size in bytes.

```python
import nextmini_py as nm

dp_src = nm.Dataplane("/abs/path/to/source-node.toml")
dp_src.wait_for_topology_ready(timeout_ms=30_000)
dp_src.create_group("weights-sync")
group_id, group_ip, src_node = dp_src.group_is_ready(timeout_ms=30_000)
dp_src.set_group_routes(group_id, [(src_node, 2), (2, 3)])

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
```

To send a file without first copying it into Python memory, use `send_data_from_file`. It takes the same arguments as `send_data` with a file `path` in place of `buffer`, memory-maps the file read-only, and hands the mapping to the sender without copying. The file must not be modified or truncated while the session is running, and it must not be empty.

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

```python
import asyncio
import nextmini_py as nm

dp_dst = nm.Dataplane("/abs/path/to/receiver-node.toml")
dp_dst.wait_for_topology_ready(timeout_ms=30_000)
dp_dst.join_group(group_id=1)
dp_dst.set_group_routes(group_id=1, edges=[(1, 2), (2, 3)])

recv_sid = dp_dst.receive_data(
    group_id=1,
    source_node_id=1,
)

async def wait_for_session() -> None:
    ok = await dp_dst.lossless_wait_async(recv_sid, timeout_ms=60_000)
    if not ok:
        raise TimeoutError(f"lossless receive did not complete: {recv_sid}")

asyncio.run(wait_for_session())

payload = dp_dst.get_data_buffer(recv_sid, consume=True)
payload_bytes = bytes(payload.read())
print(len(payload_bytes), payload_bytes)
```

Register with `receive_data(group_id, source_node_id)` or `await receive_data_async(group_id, source_node_id)`. The sender supplies `total_bytes` and `block_size` in the first manifest. Neither receive method accepts `expected_bytes` or `block_size`. To write directly to a file, use `receive_data_to_file(group_id, source_node_id, output_path)`.

Session IDs are single-use. Pass a new `epoch` on the sender and on every receiver for each further transfer between the same group and source. It defaults to zero.

### Waiting for a transfer

`lossless_wait` and `lossless_wait_async` return `True` on completion and `False` if the session aborts or the ID is unavailable. On the sender, both return `False` if no receiver is ready within `ready_grace_ms` (15 seconds by default). Neither wait has a timeout by default. If you set `timeout_ms`, the wait aborts the transfer and returns `False` when that timeout expires, even while the sender is waiting for receivers.

On the receiver, both waits raise `RuntimeError` with the cause if the dataplane cannot allocate the receive buffer, size the output file or write a block. The sender does not receive this error. A file created by `receive_data_to_file` may contain partial data.

Ctrl-C during a synchronous `lossless_wait` raises `KeyboardInterrupt` and leaves the transfer running. Cancelling `lossless_wait_async` leaves it running too. Wait again with the same session ID to resume waiting, or call `abort_session` to stop the transfer.

## Tree backpressure sessions

Tree backpressure (TBP) sends each coded symbol on the multicast tree whose links have the shortest queues. It suits overlays whose link rates change during a transfer. Enable it on every participating node and use TCP links. For a source at node 1 and receivers at nodes 2 and 3, the following configuration lets the source generate trees over the four available directed edges. The overlay must provide those links.

```toml
[lossless_runtime_config.tbp]
enabled = true
tree_mode = "generated"
directed_edges = [[1, 2], [1, 3], [2, 3], [3, 2]]
```

`dp.tbp_enabled()` reports the node's default. The send and receive methods accept `use_tbp=None` to follow that default. Pass `use_tbp=True` to require TBP or `use_tbp=False` for an ordinary lossless session. Use the same choice on all participants.

`send_data` and `send_data_from_file` accept `directed_edges` to override the overlay for one transfer. For `tree_mode = "family"`, pass `trees` as a list of edge lists or install the group routes before sending. The default TBP block size is 128 KiB. Set `ready_grace_ms` on the sender to bound the wait for receivers at startup. Call `abort_session(session_id)` to cancel a local session.

The [namespace example](/docs/examples/networking/ns-lossless#tree-backpressure) shows a tuned profile and how to compare scheduling policies.

## Packet buffers

Use `PacketBuilder` when assembling payload data in pieces.

`PacketBuilder(size=4096)` creates a mutable staging buffer.  
`write()` appends bytes, and `freeze()` creates a sendable `PacketView`.  
`PacketView(data)` or `PacketView.from_buffer(data)` creates an immutable payload.  
`slice()` returns a subview, while `read()` exposes bytes and `__len__()` reports length.

## Troubleshooting

`get_network_info()` returns resolved runtime networking details such as local node ID, controller address, and the active user-space address.

If no packets arrive, confirm the following:
- `Dataplane(...)` loaded a valid config
- the controller process is reachable
- `channel_capacity` and `operating_mode` fit your workload
- runtime logs are on with `RUST_LOG=info` or `RUST_LOG=debug`
