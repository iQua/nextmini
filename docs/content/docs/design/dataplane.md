---
title: "Dataplane Design"
description: "Design-level explanation of packet processing, ingress modes, and routing lookup in the dataplane."
---

This page gives the high-level runtime flow for packet handling in the dataplane and how routes are resolved before forwarding.

The `Conductor` owns one control-plane interface, one or more processor actors, and one connector actor. Which actor handles a packet is decided by `local destination`, `operating_mode`, and transport mode.

## Implementation-level behavior

A packet never jumps directly into forwarding logic. It is first accepted by a `ProcessorHandle` and then either sent to processor lanes or to the connector path.

If the destination is the local node, routing stays inside the processor path. If the destination is remote and `OperatingMode::Max` is enabled, routing moves to the connector path. In all other cases, including normal mode, remote packets stay on the processor path.

In sequential mode, a flow hash selects a bounded processor queue. Each queue has one worker. A configured FEC or Cloudcast tree uses lane `tree_id + 1` when that lane exists. Ordinary flows use the remaining lanes. In concurrent mode, workers share one bounded queue, so a full queue gives the lossless sender no information about which tree is blocked.

### QUIC threads on Linux

A standalone Linux node uses one thread per QUIC socket. Each link the node dials runs its socket, reader, writer and scheduler together. Dialing 64 neighbors takes 64 threads, plus one thread per listening socket. All links accepted on one socket share its thread. The controller, sessions and connector stay on the ordinary Tokio workers.

Processor lanes start on the ordinary workers. Each established link, including a redial, moves all lanes to its socket's thread. Each lane finishes its current work before moving with its queue, routes and flow state. A sequential flow keeps the same lane and queue order. Packets already in flight over an old link can arrive after packets on its replacement. Concurrent processing can also reorder packets.

A node with TUN enabled has one additional TUN thread. Each TUN reader or writer follows the lanes until it handles 64 packets within 1 ms. It then uses the TUN thread until it has handled fewer than 64 packets in the past 100 ms. It finishes its batch before moving.

Namespace nodes, macOS, TCP and UDP links, and concurrent processing with `enforce_tcp_order` enabled keep the ordinary worker layout.

### Packet runs and queue limits

A Linux TUN read or a QUIC stream read can contain several consecutive packets of one flow. In normal sequential mode with backpressure off, packets that follow the same path can travel through the processor as a run. A run and an individual packet of the same flow use the same lane. Each packet on the stream still has its own four-byte length and payload.

When a Linux TUN read yields several packets, they share one buffer. Its size is the sum of the packet lengths, including the headers repeated on each segment. A single queued packet can keep that whole buffer alive. A read that yields just one packet allocates only that packet's bytes.

The QUIC reader checks lengths before passing on complete packets. It joins a packet split across reads and discards an incomplete packet at the end of the stream. Runs of seven or more complete packets can share the receive buffer. The reader copies runs that arrive with fewer than seven packets, but one packet can still keep the entire 64 KiB buffer alive if the rest of a longer run is dropped.

A run reserves one channel slot per eight packets, rounded up. A run of nine packets takes two slots. The first message holds the whole run and the rest hold its other slots. A full channel can therefore hold up to eight times `channel_capacity`, or 8,000 packets by default. If the whole run does not fit, the sender queues individual packets in order until the channel fills and drops the rest.

With `channel_backpressure` enabled, each packet waits for a place in the processor and scheduler channels. Each remote hop also has a pending queue of `fanout_pending_capacity` packets per transport scope. Other hops can continue while that queue has space. Once it fills, the processor lane waits too. Lossless tree senders observe this delay as their own queue stops draining. With backpressure off, the processor sends directly to the scheduler.

The scheduler separates runs before applying the drop policy and FIFO or weighted round-robin scheduling. When `channel_backpressure` is off, a FIFO queue using `TailDrop` keeps 256 extra places for short bursts. Once the queue reaches `queue_capacity`, only flows with fewer than eight packets still queued can use those places. All flows share the reserve, so the default queue holds at most 1,256 packets. Packets leave in arrival order.

A rate-limited writer takes up to 32 packets per turn. An unlimited writer takes up to 256. Packets in flight no longer count toward the queue limits.

### Local delivery and max mode

Each TUN queue has separate Tokio tasks for reading and writing packets. A local processor first checks for lossless delivery, then sends ordinary traffic for `local_address` to the TUN writer. Other local traffic can go to the Python interface or user-space TCP.

Each TUN reader reports a TCP flow to the statistics task when it first sees data. It reports the flow again on the first data packet at least one second after the previous report. The reader keeps 32 entries. Two flows that hash to the same entry can cause extra reports. The reader reports every FIN and RST immediately and forgets that flow, so a new connection using the same ports can be reported at once. Pure ACKs do not start a flow.

The statistics task sends flow reports to the controller once a second. If a connection reuses the same ports before the next report, the task keeps the previous connection's pending start, route assignments and finish. The controller uses the flow ID and start time to distinguish connections.

IPv4 fragments share a flow for each address pair. The node forwards them without interpreting their payload as TCP flags, data or lossless options. The destination kernel reassembles the datagram.

Processor lanes receive route and group updates over a broadcast channel. The [max-mode connector](#max-mode) has its own routing table. It receives individual packets in order and hands them to the task that owns each flow's TCP connection. If there is no route, it logs the failure and drops the packet.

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

A flow is one set of source and destination addresses and ports. Pings and all IPv4 fragments, including the first fragment, share one flow for each pair of addresses. The replies return on the same connection if the destination node is also in max mode. A destination in normal mode sends them over the shared links.

Each flow has its own task and queue of `queue_capacity` packets. A node that cannot be reached therefore delays only its own flows. The source bypasses the scheduler, so `Red` has no effect. A full queue drops the newest packet. With `channel_backpressure` on, the connector waits for space instead, so a slow flow also delays the other flows of its source. A connection attempt may take 10 seconds. After that, the waiting packets are dropped and the next packet of the flow tries again.

The source and the destination close the connection of a flow when it has been silent for a while:

| State of the flow | Silence before it closes |
| --- | --- |
| TCP that both sides have closed, or that was reset | 2 seconds |
| Open TCP that uses the connection in both directions | 2 hours and 4 minutes |
| Everything else, including UDP, ping and TCP without a reply on this connection | 60 seconds |

If the peer's machine disappears while data is in flight, an open flow can stall for up to about 15 minutes while TCP retries. Keepalive probes run only when the connection is idle.

Once TCP reports a broken connection, both ends forget it. The next packet of the flow opens a new one, so a TCP transfer continues after a relay has restarted. A relay closes both of its connections as soon as either breaks.

Max mode has these limits:

- Relays do not see packets. Scheduling, packet dropping and link rates do not apply to spliced traffic, and neither do flow statistics on the relay or any hook or capture that works on packets. The source does not apply a scheduling discipline either.
- A relay holds two sockets for each flow, and on Linux also two pipes. That is six file descriptors. Raise the limit on open files for thousands of flows.
- The links must use TCP. The controller refuses a configuration that combines `operating_mode = "max"` with `udp` or `quic`.

With TCP links, nodes accept max-mode connections on `max_server_port`. The same port serves the SOCKS5 proxy, which carries traffic between a client and a server outside the topology. The port does not authenticate anyone, so a node listens on it only if the experiment has a node in max mode or a configured route whose ends lie outside the topology. Use such experiments on networks where you trust every host.

## Split TCP

With QUIC links, an application can use its node's [SOCKS5 proxy](/docs/config/controller#node-specifications) to reach a server at a node's virtual IPv4 address. The proxy accepts unauthenticated `CONNECT` requests on loopback. Other traffic stays on the ordinary links.

The first node terminates the application's TCP connection. At each hop, the connector selects one neighbor. Flows to that neighbor share a separate QUIC connection. Each gets its own bidirectional stream. Replies follow the same streams in reverse. The last node connects only to its own virtual address. **The server sees the last node's address.** Firewall rules on the TUN interface do not see this local connection.

The proxy waits for the result of the last node's TCP connection attempt before replying. The last node has 5 seconds to connect. Each upstream node allows 10 seconds in total to obtain a connection and stream and receive the reply. SOCKS5 reports success as `00`, a refusal as `05`, an unreachable next hop or missing route as `04`, a disallowed destination as `02` and a timeout or other failure as `01`.

Only the dialer opens streams. It can have 128 active flows per connection. A further flow waits for a slot within the same 10-second limit. QUIC batches credit updates, so the receiver allows 144 streams and 36 MiB per connection to keep the last flow moving when the other 127 stall.

Each direction has a 256 KiB send buffer and a 256 KiB receive window per hop. When a reader stalls, its stream stops accepting data once the buffers fill. One flow can send at most 256 KiB per round trip on a hop, about 42 Mbit/s at 50 ms.

Each QUIC flow socket has its own thread. The first node runs the flow on the outgoing socket's thread. Relays and destinations use the incoming socket's thread. Flow sockets never host packet processing lanes. Link rates, weights, packet scheduling, configured drops, hooks and capture do not apply to these streams.

A TCP half-close ends just that direction after the final bytes. A reset aborts the whole flow. Each node then resets its own TCP connection at once, while a QUIC stream delivers the data that it has queued before its reset. macOS can lose such a TCP reset while the application reads slowly, so an application there may not learn that its connection broke. If the server has stopped reading, the flow keeps one of the 128 slots to each neighbor until the server reads on or closes, or a node on the path is gone, even if the client has given up. If the first or last node's process exits during a transfer, the local application reading from it gets a TCP reset. On macOS, if the application is still sending after a half-close, its first write after the node exits can succeed and the next can fail with “broken pipe”. Peers detect a dead node when QUIC's 30-second idle timer expires. Only the dialer sends keep-alives. Its first keep-alive after the last packet can restart the timer once, adding up to 3 seconds.

Running flows keep their path when routes change. When the controller announces a neighbor again, even at the same address, the next flow dials a fresh connection.

The controller records the first node's virtual address as the source and the client's source port. Both endpoints report the start and finish, using the reversed flow ID at the last node. Each hop reports application bytes written to its neighbor in each direction.

Replies travel back along the original streams. For reporting, each node looks up the reverse route using the reversed flow ID. If the directions follow different routes or a pair of nodes has several routes, both the stored reply route and the reply byte counts per link can be wrong. A missing reverse route can leave those counts out.

## Route lifecycle and coherence

Controller updates are applied incrementally but treated as authoritative. Route installs clear relevant caches for affected `(src, dst)` or `(src, group)` keys before insertion, and pinned routes are refreshed only through explicit control updates.

Connector and processor tables are updated independently because they are different actors, but both consume the same route sources from the controller stream.

Pinned route updates flow through `ProcessorMessage::PinRouteForFlow` and are just cached pre-seeds for specific flows. They still follow the same invalidation model when controller routes refresh.
