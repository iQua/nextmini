---
title: "Dataplane Design"
description: "Design-level explanation of packet processing, ingress modes, and routing lookup in the dataplane."
---

This page gives the high-level runtime flow for packet handling in the dataplane and how routes are resolved before forwarding.

The `Conductor` owns one control-plane interface, one or more processor actors, and one connector actor. Which actor handles a packet is decided by `local destination`, `operating_mode`, and transport mode.

## Implementation-level behavior

A packet never jumps directly into forwarding logic. It is first accepted by a `ProcessorHandle` and then either sent to processor lanes or to the connector path.

If the destination is the local node, routing stays inside the processor path. If the destination is remote and `OperatingMode::Max` is enabled, routing moves to the connector path. In all other cases, including normal mode, remote packets stay on the processor path.

How packets are queued depends on `Feature::Sequential` versus `Feature::Concurrent`:

In sequential mode, packets are hashed into one bounded channel per lane and handled by one task per lane. FEC lossless traffic is also lane-hashed by `(flow_id, tree_id)` so different trees do not contend on one lane by default. This is the only current processor mode that exposes a tree-visible ingress surface for multi-tree lossless backpressure.  
In concurrent mode, all packets share one bounded `flume` channel and are processed by multiple workers, with a warning that collaborative FEC trees are not isolated per-worker lane. A full shared queue in this mode only indicates global ingress pressure, not pressure on any specific tree.

In both modes, `channel_backpressure` decides behavior when queues are full: blocking send for backpressure, immediate drop when not. In the current multi-tree FEC sender, that queue pressure is observed asynchronously: a tree worker blocks in `process_packet(...).await`, its sender-local tree lane stops draining, and the sender eventually treats that lane as blocked. That is why collaborative multi-tree lossless currently depends on sequential ingress with a tree-visible queueing surface.

In sequential mode without `channel_backpressure`, packets of one flow that arrive together form a run. A run crosses a queue as one message, so its receiver wakes up once. It still takes a place in the queue for each of its packets. If too few places are free, the packets at its end are dropped. With `channel_backpressure`, each packet crosses the queues alone and waits for a place of its own.

The processor actors all subscribe to the same broadcast channel, so controller-sourced updates to routes, group directory, and other runtime state are observed consistently across lanes.

Both processor and connector tasks consume in short batches: they handle one item and then drain as many already-queued packets as possible before returning to the `select` loop. This reduces scheduling overhead and preserves cache locality.

The connector is a separate actor with its own queue and its own `RoutingTable`. In max mode, once routing chooses connector egress, it hands the packet to the task that owns the TCP connection of the flow, or starts one. See [Max mode](#max-mode). A route miss in the connector is still treated as a hard miss: the packet is dropped, and the dataplane logs the reason rather than inventing a fallback.

Local packet delivery follows a short chain: route resolution produces next hops, the processor clones packets for local multicast fan-out, then each copy is sent. If the next hop is local, the flow may continue through lossless delivery, local interface write for `local_address`, or user-space TCP send. If the next hop is remote, the packet goes to that hop’s scheduler. With `channel_backpressure`, it first waits in a queue for that hop alone, so a full scheduler does not hold up packets for other hops. `fanout_pending_capacity` sets the length of that queue.

## Processor Route Resolution

Routing decisions are centralized in `RoutingTable`.

Route keys are derived from two inputs: extracted node IDs from a packet flow and local group-directory state. Unicast keys become `(src_node_id, dst_node_id)`. Group destination IPs are first mapped to `(src_node_id, group_id)` and then either include an explicit tree id or fall back to control-tree selection.

For unicast, the first resolution result for a flow is cached, so subsequent packets from the same flow reuse the same route id.  
For multicast, route selection is tree-aware: if a packet carries an explicit tree, that tree is used; if not, the table chooses tree 0 when available, otherwise the smallest installed tree for that `(src, group)` pair.

The routing table keeps two multicast caches, one for explicit tree selection and one for control-tree fallback. Both caches are invalidated when the corresponding route set is reinstalled, so new controller state becomes effective on the next lookup.

On success, unicast and processor-local multicast can return multiple next hops. The processor sends one copy per hop. In connector mode, `get_next_hop_by_flow` enforces the single-hop behavior needed by max mode, where each flow has one connection to one next hop.

If resolution fails, the packet is intentionally dropped with a clear error path in logs. That is the design intent: forwarding only relies on control-plane-installed route state.

## Max mode

In normal mode, every node on a path reads each packet and schedules it on a shared link to the next hop. In max mode, the source opens a TCP connection of its own for each flow. Each relay accepts it, opens a connection to its next hop and joins the two. The relay then moves bytes and never looks at packets. On Linux it uses `splice(2)`, so the data stays in the kernel. Other systems copy the data through the process.

A flow is one set of source and destination addresses and ports. Packets without ports, such as pings and later IP fragments, share one flow for each pair of addresses. The replies return on the same connection if the destination node is also in max mode. A destination in normal mode sends them over the shared links.

Each flow has its own task and queue of `queue_capacity` packets. A node that cannot be reached therefore delays only its own flows. When the queue is full, the packet is dropped, or the connector waits if `channel_backpressure` is on. In that case a slow flow also delays the other flows of its source. A connection attempt may take 10 seconds. After that, the waiting packets are dropped and the next packet of the flow tries again.

The source and the destination close the connection of a flow when it has been silent for a while:

| State of the flow | Silence before it closes |
| --- | --- |
| TCP that both sides have closed, or that was reset | 2 seconds |
| Open TCP that uses the connection in both directions | 2 hours and 4 minutes |
| Everything else, including UDP, ping and TCP without a reply on this connection | 60 seconds |

If the connection breaks, both ends forget it at once. The next packet of the flow opens a new one, so a TCP transfer continues after a relay has restarted. A relay closes both of its connections as soon as either breaks.

Max mode has these limits:

- Relays do not see packets. Scheduling, packet dropping and link rates do not apply to spliced traffic, and neither do flow statistics on the relay or any hook or capture that works on packets. The source does not apply a scheduling discipline either.
- A relay holds two sockets for each flow, and on Linux also two pipes. That is six file descriptors. Raise the limit on open files for thousands of flows.
- The links must use TCP. The controller refuses a configuration that combines `operating_mode = "max"` with `udp` or `quic`.

Nodes accept max-mode connections on `max_server_port`. The same port serves the SOCKS5 proxy, which carries traffic between a client and a server outside the topology. The port does not authenticate anyone, so a node listens on it only if the experiment has a node in max mode or a configured route whose ends lie outside the topology. Use such experiments on networks where you trust every host.

## Route lifecycle and coherence

Controller updates are applied incrementally but treated as authoritative. Route installs clear relevant caches for affected `(src, dst)` or `(src, group)` keys before insertion, and pinned routes are refreshed only through explicit control updates.

Connector and processor tables are updated independently because they are different actors, but both consume the same route sources from the controller stream.

Pinned route updates flow through `ProcessorMessage::PinRouteForFlow` and are just cached pre-seeds for specific flows. They still follow the same invalidation model when controller routes refresh.
