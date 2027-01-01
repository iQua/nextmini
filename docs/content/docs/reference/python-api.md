---
title: "Python API"
description: "All calls of the module nextmini_py: their arguments and defaults, what they return, and when they raise an error."
---

With the module `nextmini_py`, a Python program is a node. It sends and receives packets, makes multicast groups and sends files that arrive completely. The node runs inside the program and needs no TUN interface. If you write your first program, begin with [A Python program as a node](/docs/traffic/python-node). How the module works inside is in [Inside the Python module](/docs/extend/python-module).

## Build and install

You need CPython 3.13 and [Rust](/docs/install). Run this in the folder of the repository:

```bash
uv venv --python 3.13
source .venv/bin/activate
uv pip install maturin
maturin develop --locked --release -m python-api/Cargo.toml
```

Or build a wheel that you can install elsewhere:

```bash
maturin build --locked --release -m python-api/Cargo.toml
uv pip install --reinstall target/wheels/nextmini_py-*.whl
```

## Start a dataplane object

`Dataplane` takes the path of a [node file](/docs/reference/node) and starts the node. It raises `RuntimeError` if the file is wrong, or if the controller closes the connection or answers with something other than its settings.

```python
import nextmini_py as nm

dp = nm.Dataplane("/abs/path/to/node-config.toml")
print(dp.node_id)
```

Each object is one node. It never has a TUN interface, whatever the file says, so other programs on the machine can't use its address.

### Stop a node

A node runs as long as its `Dataplane` object. When the last reference to it is gone, for example with `del dp`, the node stops in the background and closes its ports, its links and its controller connection. A call that is running in another thread also holds a reference. Receivers and awaited calls do not.

- Receivers that Python still holds and awaited calls that are still running raise `RuntimeError`. Transfers through the node end on the other nodes too, without success. TCP neighbors see the closed connections at once. Over QUIC, a stopped node looks like one whose process has died. The sending side of a transfer notices within about 10 seconds and the receiving side within about 30.
- A new `Dataplane` in the same process first waits until earlier nodes have stopped, so it can use the same ports. This wait takes at most 5 seconds for each node. In an asyncio program, use `await asyncio.to_thread(nm.Dataplane, path)`, because the constructor blocks the event loop.
- A stop discards everything that the node has not sent yet. Calls such as `send_to_node` and `set_group_routes` only queue a message, so wait for its confirmation before the last reference goes, for example with `wait_for_group_routes`. Keep a receiver or a relay until the sender's wait has ended. Its own wait can end before the sender has its confirmation, and other receivers may still need the data that it forwards.

### Processes and forks

Start other Python processes with the `spawn` method, or fork before the first `Dataplane`, because Nextmini's threads do not survive a fork. In a process forked later, the constructor and every call on a `Dataplane` or `PacketReceiver` raise `RuntimeError`. The parent's node goes on, also when the child drops its copies of the objects. The child does inherit the parent's open sockets, so the ports of a node stay in use until such a child has ended too.

### Run a node in each network namespace

In [namespace mode](/docs/run/own-program#python), `nextmini --config-path nodes.toml -- .venv/bin/python worker.py` starts one copy of `worker.py` in each namespace. Each copy starts its node with `nextmini_py.Dataplane(os.environ["NEXTMINI_CONFIG"])`.

## All calls

These are the methods of `Dataplane`. In all of them, `timeout_ms=None` means to wait without an end. With `0`, a call only looks. **`lossless_wait` and `lossless_wait_async` are different: when their time is over, they cancel the transfer.** So never ask them with `0` whether a transfer is done. Every call raises `RuntimeError` in a process that was forked after the node started.

| Packets | Returns |
| --- | --- |
| `Dataplane(config_path)` | The running node |
| `node_id` | Its number (an attribute, not a call) |
| `get_network_info()` | A `dict` of strings: `node_id`, `private_network_addr`, `public_network_addr`, `private_network_port`, `public_network_port`, `private_network_interface`, `controller_addr` and `user_space_address` |
| `wait_for_topology_ready(timeout_ms=None)` | `True` when all nodes are ready, `False` after the time. Call it once, before you send. After a `True`, a second call waits for a new signal. |
| `send_to_node(dst_node_id, frozen, src_port=None, dst_port=None)` | A random number, a new one for each call. Nothing uses it today. |
| `register_receiver_from_node(src_node_id, src_port=None, dst_port=None)` | A `PacketReceiver` |
| `register_receiver_for_group(src_node_id, group_ip, src_port=None, dst_port=None)` | A `PacketReceiver` |

| Groups | Returns |
| --- | --- |
| `create_group(label)` | Nothing. Wait with `group_is_ready`. |
| `group_is_ready(timeout_ms=None)` | `(group_id, group_ip, src_node_id)`, or `None` after the time |
| `join_group(group_id)`, `leave_group(group_id)` | Nothing |
| `wait_for_local_membership(group_id, timeout_ms=None)` | `True`, or `False` after the time |
| `set_group_routes(group_id, edges)` | Nothing. `edges` is one tree as a list of pairs, from the source outward. |
| `set_group_routes_multi(group_id, trees)` | Nothing. `trees` is a list of `(tree_id, edges)`. |
| `wait_for_group_routes(group_id, src_node_id, min_routes=1, timeout_ms=None)` | `True` when a message with at least this many trees has come, or `False` after the time |

| Lossless transfers | Returns |
| --- | --- |
| `send_data(group_id, dest_ip, receiver_ids, buffer, *, block_size=8500)` | A session number |
| `send_data_from_file(group_id, dest_ip, receiver_ids, path, *, block_size=8500)` | A session number |
| `receive_data(group_id, source_node_id)` | A session number |
| `receive_data_async(group_id, source_node_id)` | The same, to `await` |
| `receive_data_to_file(group_id, source_node_id, output_path)` | A session number |
| `lossless_wait(session_id, timeout_ms=None)` | `True` if the transfer succeeded. When the time is over, it cancels the transfer and returns `False`. |
| `lossless_wait_async(session_id, timeout_ms=None)` | The same, to `await` |
| `lossless_receivers(session_id)` | The receivers that have confirmed, in ascending order |
| `get_data_buffer(session_id, consume=True)` | The data as a `PacketView`. An unknown number raises `KeyError`. |

| Other classes | What they are |
| --- | --- |
| `PacketReceiver` | `recv(timeout_ms=None)` and `recv_async()` give one `PayloadDelivery` after the other |
| `PayloadDelivery` | One packet that has arrived |
| `PacketBuilder`, `PacketView` | [Data to send](#packet-buffers) |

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

`register_receiver_from_node` asks for the packets of one flow: this sender and these two ports. Without ports, both calls use `user_space_client_port` (45535) and `user_space_server_port` (8888) from the node file. `send_to_node` sends one packet. It raises `RuntimeError` if the data is longer than 65,495 bytes. Nobody confirms the packet or sends it again if it is lost. Use a [lossless session](#lossless-sessions) when every byte must arrive.

A `PayloadDelivery` has `payload` (bytes), `frozen_payload` (a `PacketView`), `flow_id`, `src_ip`, `dst_ip`, `src_port` and `dst_port`. The fields `message_id`, `total_len` and `fragment_count` are always `None` today.

`recv(timeout_ms=None)` waits for a packet and returns `None` on timeout. Use `recv_async()` to await a packet. Calls that wait at the same time get the packets in the order of the calls. Both raise `RuntimeError` once the node has stopped, or after a later call has registered the same flow again. Blocking calls release the Python GIL so other threads can run.

## Multicast control

One node makes a group and becomes its source. Others join. [Multicast groups](/docs/traffic/multicast-groups) shows each message on the way.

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

A receiver calls `join_group(group_id)`, waits with `wait_for_local_membership` and takes packets from `register_receiver_for_group`. After `leave_group(group_id)`, it gets nothing more. The group must exist before somebody joins. So the programs must first tell each other its number, for example with `send_to_node` as `examples/lp/toy/toy_demo.py` does.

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

`group_is_ready` returns or raises once for each `create_group`, in the order of the calls. A wait that reaches its limit does not take back the call, so the late answer goes to the next `group_is_ready`. Repeating a join or a route call for a group discards the refusals of earlier ones that have already arrived. An older node that can't read refusals doesn't get them. They are then only in the log of the controller.

## Lossless sessions

A [lossless transfer](/docs/how-it-works/lossless) brings every byte to up to 1,024 receivers. A relay can be a receiver too. The [settings](/docs/reference/lossless) of the sender choose between plain blocks, FEC and Cloudcast. Transfers need TCP or QUIC links, or WireGuard links with [`transfer_port`](/docs/reference/transport#transfers-and-split-tcp-beside-wireguard) on the controller. Otherwise the calls raise `RuntimeError`. Relays can read the data, also beside WireGuard links.

Each call returns a new session number, which means something only on this node. Group and source decide which sender and receivers belong together. Several sends with the same two run one after the other.

`block_size` is in bytes. The [limits](/docs/reference/lossless#block-size-limits) depend on the mode. A plain transfer on one tree uses at least 256 KiB, whatever you say, unless it has a rate. Above the limit, 4 MiB for plain transfers and Cloudcast, both calls raise `RuntimeError` with the largest size, also if the data is smaller.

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

`PacketView` is the data of a packet or a transfer. It never changes. If your data comes in pieces, collect it in a `PacketBuilder` first.

| Call | What it does |
| --- | --- |
| `PacketView(data)`, `PacketView.from_buffer(data)` | Makes a view from `bytes` |
| `view.slice(start, length=None)` | A part of it, without a copy |
| `view.read()`, `len(view)` | The data as `bytes`, and its length |
| `memoryview(view)` | Reads it without a copy |
| `PacketBuilder(size=4096)` | An empty buffer with room for `size` bytes |
| `builder.write(data)` | Adds `bytes` at the end |
| `builder.freeze()` | Gives a `PacketView` |

## When no packets arrive [#troubleshooting]

- Did `wait_for_topology_ready` return `True` on both sides?
- Did the receiver register before the sender sent, with the same two ports?
- Is there a [route](/docs/network/routes#when-a-route-doesnt-work) from the sender to the receiver?
- Is a [queue](/docs/network/queues) on the way full? A packet that is lost isn't sent again.
- What does the log say with `RUST_LOG=info`?

## Changes from older versions

The five calls that send and receive data, `send_data`, `send_data_from_file`, `receive_data`, `receive_data_async` and `receive_data_to_file`, no longer take `src_port` and `dst_port`. Remove them, or the call raises `TypeError`. `send_to_node` and the two `register_receiver` calls still take both.
