---
title: "Python API design"
description: "Implementation notes for how nextmini_py is embedded into the Rust dataplane."
---

`nextmini_py` is a thin wrapper around the Rust dataplane. The key point is that there is no second implementation of routing, flow policy, or transport. The Python API simply creates and configures the same node actors you would run with the binary entrypoint, then exposes a narrow API surface for app code.

## Runtime bootstrap

The `Dataplane` constructor reads the TOML file, builds a `LocalConfig`, and forces `enable_local_interface = false` so the node runs in user-space mode suitable for Python embedding. It then creates a `Conductor`, obtains the built `ProcessorHandle` and `ControllerInterfaceHandle`, and uses an internal Tokio runtime for all background work.

From there, `Dataplane::new` performs two explicit wiring steps before returning:

1. It creates a `PythonInterfaceHandle`, a channel for the events of the node.
2. It attaches that handle to the controller interface via `attach_python_interface`.

After that, `Conductor::run` is spawned in the same process. Startup handshake, server startup, controller event handling, and scheduler wiring run as background tasks, so Python code can begin interacting with a live runtime immediately.

## Where packets enter and exit

`send_to_node` builds an IPv4 packet and waits for `ProcessorHandle::process_packet` to return. Lossless transfers use dedicated streams.

For receiving, `register_receiver_from_node` and `register_receiver_for_group` compute a `FlowId` and call `ProcessorHandle::register_python_receiver`. It creates a channel and sends one end to every processor worker. A worker looks for new receivers before it delivers a local packet, so a receiver gets every packet that arrives after its registration. The worker sends the payload to the matching receiver as `PayloadDelivery`. If there is none, or its queue is full while `channel_backpressure` is off, normal forwarding continues to the user-space sender or local socket. Lossless transfers bypass these packet receivers.

That boundary is channel based, so `channel_backpressure` controls whether full queues block or drop at that edge.

## How a receive method works

`PacketReceiver` wraps a shared `mpsc::Receiver<PayloadDelivery>`.
`register_receiver...` creates that receiver and returns it to Python.
`recv` uses the Python runtime loop and can block with an optional timeout.
`recv_async` returns an awaitable and uses the same channel path.

`send_to_node` builds a TCP-style packet from a `PacketView`, derives source/destination ports and IPs from the local config, and injects it into the same processor path used by normal Rust traffic.

## How control operations flow

Group and multicast calls (`create_group`, `join_group`, `leave_group`, `set_group_routes`) are RPC messages sent through `controller.send`. The controller responds over websocket with events such as `GroupCreated`, `GroupRefused`, `GroupRoutesInstalled`, `LocalMemberJoined`, and `TopologyReady`.

`PythonInterfaceHandle` receives those events, but `Dataplane::wait_for_event_matching` does more than just block on the next event. It first checks an in-memory `event_stash` for an already-arrived event and, if none matches, polls the socket-facing stream and stashes unmatched events. This is what makes timeout-aware waiting methods stable under bursts.

`leave_group` also emits a synthetic `LocalMemberLeft` event to avoid waiting on delayed control-plane echo.

## Lossless integration

`Dataplane` sends requests to the transfer registry over a channel. The registry keeps active handles and completed results under local IDs. The source and receivers derive a common lookup key from `(group_id, source_node_id)`.

The sender chooses a fresh transfer number and opens [one stream per tree and hop](/docs/extend/node#lossless-transfer-streams). The receiver registers a buffer or file under the lookup key. All trees of a transfer share that registration.

`lossless_wait` and `lossless_wait_async` wait for a result. A timeout cancels the transfer. The sender can query `lossless_receivers` for the confirmed receivers. After a receive ends, `get_data_buffer(session_id, consume=True)` returns the available bytes as an immutable `PacketView`, including partial data after failure.

## What to remember

This design keeps Python as a front end, not a separate implementation:

- no separate route table is maintained in Python
- no separate session protocol is implemented in Python
- no separate controller client logic in Python

All of those stay in the Rust dataplane, with `nextmini_py` only binding method calls and delivery callbacks to Python objects.
