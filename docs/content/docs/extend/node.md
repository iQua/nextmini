---
title: "Dataplane design"
description: "Design-level explanation of packet processing, ingress modes, and routing lookup in the dataplane."
---

This page gives the high-level runtime flow for packet handling in the dataplane and how routes are resolved before forwarding.

The `Conductor` owns one control-plane interface, one or more processor actors, and one connector actor. Which actor handles a packet is decided by `local destination`, `operating_mode`, and transport mode.

## Implementation-level behavior

A packet never jumps directly into forwarding logic. It is first accepted by a `ProcessorHandle` and then either sent to processor lanes or to the connector path.

Max mode applies to IPv4 packets that the node creates for a remote destination. The connector handles those packets. Packets arriving over a shared link stay on shared links at every relay, even in max mode. Local packets stay with the processors. [Lossless transfer streams](#lossless-transfer-streams) bypass them.

In sequential mode, a flow hash selects a bounded processor queue. Each queue has one worker. In concurrent mode, workers share one bounded packet queue. Transfer streams bypass these queues.

### Link hello

A shared TCP or QUIC packet link starts with eight bytes in each direction. All integers use network byte order.

| Bytes | Value |
| --- | --- |
| 0 | `07` |
| 1 | Version `03` |
| 2–4 | Zero |
| 5–7 | Sending node ID |

The listener answers as soon as it has all eight bytes, even if it will reject the version. The dialer can send records immediately. Its reader checks the answer before accepting records. A mismatched version or node ID closes the link. After five seconds without a complete answer the dialer warns and keeps waiting. A busy listener can answer later. TCP trusts the ID in the hello. Keep its ports on a trusted network.

On QUIC links, each end checks that the node ID in the hello matches the peer's certificate. The dialer also checks the ID of the intended neighbor during TLS. The separate QUIC connection for split TCP streams has no link hello. Its dialer checks the next hop and its listener checks membership in the same network.

Two neighbors have one link. Packets of all multicast trees share it with unicast packets.

A node refuses hellos of other versions and logs `Run the same Nextmini release on both sides`. Older versions also opened a link for each multicast tree. Upgrade all nodes together.

### Link records

Each TCP or QUIC link record starts with a four-byte length in network byte order. The high bit says whether the record reuses a header. The lower 31 bits count the bytes that follow.

| High bit | Bytes after the length | Count |
| --- | --- | --- |
| 0 | A 28-byte header and the payload | 29 through 65,563 |
| 1 | Just the payload, with the preceding record's header | The payload length allowed for that kind |

The first record in each direction on each stream must include a header. The writer sends another header only when a field changes, even across separate writes. A skipped record or a TCP probe also sets the header for the next record. The reader closes the link if the first record omits the header or if the length is outside the range in the table.

The scheduler and traffic counters use the size of the payload.

The 28-byte header uses the Geneve format (RFC 8926) with one critical path option.

| Header bytes | Value in network byte order |
| --- | --- |
| 0–1 | `05 40` |
| 2–3 | Kind |
| 4–6 | Path number |
| 7 | Zero |
| 8–11 | `FF 4E 81 04` |
| 12 | Hops left, initially 255 |
| 13–15 | Source node |
| 16 | Zero |
| 17–19 | Destination node or group |
| 20–27 | Flow label |

Kind `0x0800` carries an IPv4 packet of 20 through 65,535 bytes. The source takes the endpoints from the selected path. A link writer counts and drops packets that have no header.

Kind `0x88B6` carries a control record. TCP links take [probes](/docs/run/measure-a-link) with path zero and form 1. The form is the first payload byte. Control records and unsupported kinds allow 1 through 65,535 payload bytes. The reader counts and skips unsupported forms and kinds. This includes kind `0x88B5`, which older versions used for lossless packets. A wrong header constant or a zero path on a non-control record closes a TCP or QUIC link.

### WireGuard messages

One task per node, in `dataplane/src/node/network/wireguard/owner.rs`, owns the secret key, all sessions and the sockets. On Linux it runs on [a thread of its own](#wireguard-thread-on-linux). Each of its turns reads from every socket that has messages, sends up to five batches from the queues and runs the timers when they are due, so neither direction can hold up the other. A direct neighbor gets bare WireGuard messages. Any other node gets the same message behind the 28-byte header with kind `0x7A12`. This includes handshakes, so a relay needs paths in both directions.

A relay accepts this kind only from a neighbor's confirmed address and only for an installed unicast path. It lowers the hop limit and leaves the message unchanged. The destination opens the message with the session of the source in the header, and then checks that the inner source address belongs to that node.

The label is zero on handshakes and keepalives. On encrypted data it is the first half of a BLAKE2s tag over the flow ID, with a random key that never leaves the source. Packets for a neighbor wait in its queue until its session is ready. Packets for a node behind a relay wait separately, so they cannot block others with the same next hop.

[Without encryption](/docs/reference/transport#wireguard-links-without-encryption), the same task sends every packet behind the header with kind `0x0800`, also to a direct neighbor. It makes no sessions and no handshakes, and accepts packets only from the address that the controller gave for a neighbor. The processors then check the path and its two ends, as for packets from QUIC links.

### Flow openings

Max-mode connections, split TCP streams and lossless transfer streams share a 42-byte prefix in network byte order. Byte 0 is `06`. Bytes 1–28 hold the header above with kind `0x88B6` and a nonzero path. Byte 29 is the form. Bytes 30–37 hold the source and destination IPv4 addresses, followed by the two 16-bit ports in the same order. Upgrade all nodes together. The old 17-byte opening is rejected.

The source chooses the path and sets the hop limit to 255. A relay checks the path number and endpoints, subtracts one hop and copies the form, addresses and ports unchanged. It needs at least two hops left to forward. The last node checks the addresses against the path. Replies use the same connection even without a reverse route.

- Form 2 carries one TCP byte stream. The far end sends one byte before any payload, with `00` for connected, `01` for failure, `02` for denied, `04` for unreachable or `05` for refused. Each direction then carries plain bytes.
- Form 3 carries IPv4 packets from a max-mode source to another node. Each packet has a four-byte length followed by the packet itself. There is no answer byte. A relay closes the connection if the next hop is an outside server or the path fails.

### Lossless transfer streams

Form 4 opens a controller-managed, Python or integration lossless transfer on the link port, or on `transfer_port` beside WireGuard links. There the listener refuses the hello of a packet link, which would replace the WireGuard link. The opening gets no link hello. The max and split TCP listeners reject this form. TCP opens a fresh connection per transfer, tree and hop. Over QUIC each sending node keeps a separate connection to each neighbor with up to 512 concurrent transfer streams. A stream waits at most 10 seconds to open. A broken connection loses its running transfers. The next transfer dials again.

The opening is 66 bytes. Offsets below start at zero in each message. All integers use network byte order.

| Message | Bytes | Fields |
| --- | --- | --- |
| Opening | 0, 1–28, 29 | Version `06`, control header, form `04`. The header carries the path number, remaining hops, source, destination and a fresh transfer number in the label. |
| Opening | 30–33, 34–37, 38–41 | Source and destination user-space IPv4 addresses, then four zero bytes. A group destination uses its directory address. |
| Opening | 42–49, 50–57 | Receiver lookup key, total payload bytes. |
| Opening | 58–61, 62–63, 64–65 | Block size in bytes, symbols per block, tree count. Both counts are 1 for controller-managed flows and plain transfers. A symbol count of 1 denotes uncoded data. The reserved value 65,535 represents FEC with one source symbol. |
| Downstream record | 0–3, 4–7, 8–11, then data | Zero-based block number, symbol number (0 for uncoded data), payload length, payload. The last block can be short. |
| Upstream answer | 0, 1–4, 5–12 | Kind, node ID, value. `1 Here` names the adjacent node and gives its cumulative payload bytes read. `2 Ready`, `4 Done` and `5 Lost` name the receiver and carry zero. |

Each hop trusts its next hops to report receiver IDs accurately.

A group or coded stream starts with a record numbered `0xffffffff`, symbol 0. Its payload lists the admitted receivers on that branch in ascending order, each a four-byte node ID. There are 1 to 1,024 distinct IDs. A coded round reserves the same block number with the round number in the symbol field and zero length. In a `3 Missing` answer the value holds a 32-bit round number and a 32-bit count followed by that many pairs of 32-bit block numbers and deficits in increasing block order. A receiver reports up to 65,536 deficits per round.

The listener releases its handshake slot before a relay dials. The connector follows the selected path. It holds up to 1,024 openings without routes for at most 10 seconds and retries them when routing or group updates arrive. Route changes leave running transfers on their existing streams. Each end of a stream has one reader and one writer task. The source or relay feeds a bounded queue of [`queue_records`](/docs/reference/lossless) per next hop. It continues handling answers while waiting for room.

The first TCP transfer that needs forwarding starts two writer threads at that node. The connector assigns outgoing relay hops to them in turn. Socket registration, readers and source writers stay on the ordinary workers. Both writer threads stop with the node.

QUIC stream readers, data writers and reply writers all run on the connection worker. The reader passes up to 256 KiB or 64 available chunks per message through a two-message queue. It sends a short message as soon as no more bytes are ready.

A QUIC writer limits outstanding payload to 4 MiB for every full 10 ms of round trip, at least 4 MiB and at most 32 MiB. The limit therefore grows in steps of 10 ms. At 80 ms it allows about 3.4 Gbit/s. More data in flight makes transfers over short paths slower. As the round trip, the writer uses the time that the handshake of the link took, which includes a few milliseconds of work on both nodes. The limit stays the same for as long as the link is up. If nodes are so busy that a handshake takes 20 ms or more, a short link gets a higher limit than it needs. A lost handshake packet has the same effect.

The trees of a transfer share the limit. It is lower if the record headers need more room in the stream window, of which each limit may use five quarters of its own size. A record larger than a tree's share is sent in parts. The receiver counts such a record in steps of the tree's share of 4 MiB. Without a link rate, each part except the last is a multiple of a step. With a rate, a part is at most what the rate allows at once and never crosses a step. Each hop can hold the limit at the sender and as much again at the receiver, so at most 64 MiB per transfer and hop.

QUIC announces credit in batches. For 512 active streams the listener allows 576 bidirectional streams. The listener announces a stream window of 40 MiB for the largest limit and the connection window of 4 GiB that is the most s2n-quic accepts. A finished stream can still hold unread data. With 4 MiB in flight, all 576 streams can stall at once and leave credit for others. Longer paths use more credit per stream: at 32 MiB in flight, about 115 stalled transfers use up the credit of a link. Transfers that are already running then wait until a receiver reads or its branch is dropped. A new transfer can be reported lost after 10 seconds, because its opening does not arrive.

QUIC negotiates credit before the listener can read the form. The listener therefore advertises the same receive limits to ordinary and transfer clients. In the other direction, ordinary clients still advertise the library defaults. The send buffer per stream is 3,750,000 bytes on an ordinary client, 4 MiB on the link listener and 40 MiB on a transfer client. An ordinary link with `channel_backpressure = true` can therefore hold up to 40 MiB of unread data at a slow node. Split TCP uses a separate listener.

The receiver matches by key and, when known, length. The source waits up to `ready_grace_ms` (15 seconds by default) for `Ready`. A receiver omitted from the first record waits for the next opening. Each reader sends `Here` every second and on QUIC after each quarter of the tree's share of 4 MiB. A slow child does not stop these reports. After 10 seconds of silence the parent drops the branch and reports its lost receivers. A relay that also receives can abandon a stalled local write after 10 seconds and keep forwarding. If every tree that has reached a receiver breaks while another has not opened there yet, the receiver keeps its blocks for that tree until 10 seconds after the first opening. Then the transfer fails there.

The transfer key is predictable. TCP does not authenticate it. Use trusted networks for TCP experiments.

### QUIC threads on Linux

On Linux, standalone and namespace nodes use one thread per QUIC socket. Each link the node dials runs its socket, reader, writer and scheduler together. Dialing 64 neighbors takes 64 threads, plus one thread per listening socket. All links accepted on one socket share its thread. The controller and connector stay on the ordinary Tokio workers.

Processor lanes start on the ordinary workers. Each established link, including a redial, moves all lanes to its socket's thread. Each lane finishes its current work before moving with its queue, routes and flow state. A sequential flow keeps the same lane and queue order. Packets already in flight over an old link can arrive after packets on its replacement. Concurrent processing can also reorder packets.

A node with TUN enabled has one additional TUN thread. Each TUN reader or writer follows the lanes until it handles 64 packets within 1 ms. It then uses the TUN thread until it has handled fewer than 64 packets in the past 100 ms. It finishes its batch before moving.

Nodes on macOS, TCP links, and concurrent processing with `enforce_tcp_order` enabled keep the ordinary worker layout.

### WireGuard thread on Linux

On Linux, a node with WireGuard links has one additional thread, however many neighbors and ports it has. This thread runs the task that owns the sessions and sockets, and the scheduler of each neighbor. Processor lanes, TUN readers and TUN writers stay on the ordinary Tokio workers. The thread ends with the node. Standalone nodes, namespace nodes and nodes in Python programs all use it. On macOS everything stays on the ordinary workers.

[Transfers and split TCP](/docs/reference/transport#transfers-and-split-tcp-beside-wireguard) never run on this thread. On Linux and macOS, their listeners and every neighbor dialed for them have threads of their own, like the [flow sockets](#split-tcp) on QUIC links.

### Packet runs and queue limits

A Linux TUN read or a QUIC stream read can contain several consecutive packets of one flow. In normal sequential mode with backpressure off, packets that follow the same path can travel through the processor as a run. A run and an individual packet of the same flow use the same lane.

On a QUIC link, each explicit header starts a run. The following records share it until the next explicit header. Each packet has its own length and payload. The reader can pass on a run at the end of a read and use the same header for the next read. It reads the first inner packet of each run for the flow ID.

When a Linux TUN read yields several packets, they share one buffer. Its size is the sum of the packet lengths, including the headers repeated on each segment. A single queued packet can keep that whole buffer alive. A read that yields just one packet allocates only that packet's bytes.

The QUIC reader checks lengths before passing on complete packets. It joins a packet split across reads and discards an incomplete packet at the end of the stream. Runs of seven or more complete packets can share the receive buffer. The reader copies runs that arrive with fewer than seven packets, but one packet can still keep the entire 64 KiB buffer alive if the rest of a longer run is dropped.

Before writing a run to TUN, the node checks every packet's source and destination against the path. If any address fails the check, the node counts and drops the entire run.

A run reserves one channel slot per eight packets, rounded up. A run of nine packets takes two slots. The first message holds the whole run and the rest hold its other slots. A full channel can therefore hold up to eight times `channel_capacity`, or 8,000 packets by default. If the whole run does not fit, the sender queues individual packets in order until the channel fills and drops the rest. Each TUN writer or scheduler handle counts dropped packets and logs its running total at most once every 500 ms.

With `channel_backpressure` enabled, each packet waits for a place in the processor and scheduler channels. Each remote hop also has a pending queue of `fanout_pending_capacity` packets. Other hops can continue while that queue has space. Once it fills, the processor lane waits too. With backpressure off, the processor sends directly to the scheduler.

The scheduler separates runs before applying the drop policy and FIFO or weighted round-robin scheduling. When `channel_backpressure` is off, a FIFO queue using `TailDrop` keeps 256 extra places for short bursts. Once the queue reaches `queue_capacity`, only flows with fewer than eight packets still queued can use those places. All flows share the reserve, so the default queue holds at most 1,256 packets, or 4,256 on a WireGuard link without a rate. Packets leave in arrival order.

Behind the queue of a TCP or QUIC link, more packets can wait in the socket or the stream. A WireGuard link has only its queue, because its socket passes messages on at once. The bursts of all flows must fit into it, so its default is larger. With 1,000 packets, eight TCP flows lost so many that the WireGuard thread often had nothing to do. On a relay, the handshakes of other nodes wait in the same queue, and a session ends if they wait too long. A link with a rate therefore keeps the default of 1,000 packets.

`Red` follows Random Early Detection. Each arrival moves an average of the queue length 1/512 of the way to the current length, in packets. Below 70% of `queue_capacity` the average drops nothing. From there the drop probability rises linearly to 80% at an average of 90%, and above that every arrival is dropped. A short burst can therefore fill the queue. The average only moves on arrivals and does not decay while the queue is idle. With weighted round-robin, the length is that of the arriving flow's queue and all flows share one average. An arrival is therefore never dropped early while its own queue is below 70%, so an old average or a busy flow does no harm to it. Drops are not spaced by counting packets, as the original algorithm does.

One task for each TCP or QUIC link owns its queue. It takes up to 256 packets per turn from the queue and sends them, or up to 32 on a link with a rate. While that send waits for the network or the rate, the task keeps moving packets from its channel into the queue, so the drop policy and the weights also decide on a stalled link. Packets in flight do not count toward the queue limits. With `channel_backpressure` they do: the task takes a packet from the channel only while fewer than `queue_capacity` packets are queued or in flight.

### Local delivery and max mode

Each TUN queue has separate Tokio tasks for reading and writing packets. The processor sends IPv4 traffic for `local_address` to the TUN writer. Other local IPv4 traffic can go to a Python receiver or user-space TCP. Each processor lane has its own table of these flows. A packet of a flow that is not in it goes to the task that starts the user-space TCP servers.

Each TUN reader reports a TCP flow to the statistics task when it first sees data. It reports the flow again on the first data packet at least one second after the previous report. The reader keeps 32 entries. Two flows that hash to the same entry can cause extra reports. The reader reports outgoing FINs and resets immediately. When the TUN writer delivers a peer reset, it also reports the end of the local sending flow. A peer FIN leaves that direction open. After a reset from the peer, the statistics task ignores queued data for the finished flow. A new SYN lets the same ports be reused immediately. Pure ACKs do not start a flow.

The statistics task sends flow reports to the controller once a second. If a connection reuses the same ports before the next report, the task keeps the previous connection's pending start, route assignments and finish. The controller uses the flow ID and start time to distinguish connections.

IPv4 fragments share a flow for each address pair. The node forwards them without interpreting their payload as TCP flags or data. The destination kernel reassembles the datagram.

Each processor lane has a control channel of its own for routes, links, rates and registrations of flows. It has no limit, so a busy lane misses no update. The [max-mode connector](#max-mode) has its own routing table. It receives individual packets in order and hands them to the task that owns each flow's TCP connection. If there is no route, it logs the failure and drops the packet.

## Processor route resolution

Every processor worker and the connector keep their own routing table. The controller installs path numbers, endpoints and next hops by message. Upgrade all nodes and the controller together. The group route message now includes a separate `tree_id`.

An ordinary path uses its database `route_id`, from 1 to 8,388,607. The controller logs and skips other IDs. Keep the number when editing a path with `UPDATE`. Deleting and inserting routes consumes new numbers. A full mesh of 100 nodes uses 9,900 numbers per installation, so about 847 complete installations fit. Do not reuse numbers while nodes are running.

The controller computes a group path as `8388608 + group_id * 256 + tree_id`. Group IDs run from 1 to 32,767 and tree IDs from 0 to 255. A tree keeps its number when its edges change. Nodes use the supplied number and tree ID directly.

For unicast, the source selects among routes for the two endpoints using rendezvous hashing. It caches the path number. IPv4 packets carry a 64-bit hash of the flow ID as their label. A transfer's opening carries the transfer number. Pinning a flow at its source fixes the path carried on every packet link until the route table changes. At a unicast branch the label modulo the number of next hops selects one of them. A path to multiple destinations sends a copy to every next hop.

For groups, the directory maps the destination address to a group ID. The source looks up the group and requested tree. With no tree specified it uses the lowest installed tree.

A receiving node looks up the path number and checks both endpoint IDs against the path entry. The relay keeps the label and follows this entry even if it would have chosen a different path itself. Replacing a route with a different number causes nodes that have removed the old entry to drop packets on the old path. Transfer streams already open keep their original next hops.

A path can have at most 255 hops. The source writes 255 into the one-byte hop field. A relay forwards only when at least two hops remain, subtracting one before it sends. Local delivery still works with one or zero left, including at a group member that also has downstream neighbors.

At every hop the lossless flow ID consists of the four-byte source address, four-byte destination address and eight-byte session ID or transfer number in network byte order. The path identifies the nodes in the user-space subnet or the destination group in the group directory. All hops report the same ID in `metrics.flow_id` even if the sender supplied a TUN address. Transfer streams count payload bytes at each hop. The monitor decodes this field and `app_flows.flow_id` the same way. It displays a session ID when the last four bytes are nonzero and ports otherwise.

Before local IPv4 delivery, the node checks each inner address pair against the path's endpoints, including every packet in a run. It counts drops and limits warnings to twice per second per worker. A packet created here for this node needs no path. A packet read from a max-mode flow connection must also be for this node, so a reply on that connection needs no route back.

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

- In either mode, all lossless transfers use form 4 on the link port.
- Relays do not see packets. Scheduling, packet dropping and link rates do not apply to spliced traffic, and neither do flow statistics on the relay or any hook or capture that works on packets. The source does not apply a scheduling discipline either.
- A relay holds two sockets for each flow, and on Linux also two pipes. That is six file descriptors. Raise the limit on open files for thousands of flows.
- The links must use TCP. The controller refuses a configuration that combines `operating_mode = "max"` with any other link protocol.

With TCP links, nodes accept max-mode connections on `max_server_port`. The same port serves the SOCKS5 proxy, which carries traffic between a client and a server outside the topology. The port does not authenticate anyone, so a node listens on it only if the experiment has a node in max mode or a configured route whose ends lie outside the topology. Use such experiments on networks where you trust every host.

The proxy allows ten seconds to connect and receive the form 2 answer before replying to the client. A relay passes the answer through the splice. The last node connects directly to the outside server and sends it only application bytes. This also applies when the proxy itself is the last node. A path ending at a dataplane node returns `02` for form 2.

## Split TCP

With QUIC or WireGuard links, an application can use its node's [SOCKS5 proxy](/docs/reference/controller#node-specifications) to reach a server at a node's virtual IPv4 address. The proxy accepts unauthenticated `CONNECT` requests on loopback. Other traffic stays on the ordinary links. Every relay can read these streams, also on a network with WireGuard links.

The first node terminates the application's TCP connection and selects the path. Each relay follows the path and label in the form 2 opening. Flows to the same neighbor share a separate QUIC connection. Each gets its own bidirectional stream. Replies follow the same streams in reverse. The last node connects only to its own virtual address. **The server sees the last node's address.** Firewall rules on the TUN interface do not see this local connection.

The proxy waits for the result of the last node's TCP connection attempt before replying. The last node has 5 seconds to connect. Each upstream node allows 10 seconds in total to obtain a connection and stream and receive the reply. SOCKS5 reports success as `00`, a refusal as `05`, an unreachable next hop or missing route as `04`, a disallowed destination as `02` and a timeout or other failure as `01`. While the controller replaces a route, a new connection can get SOCKS5 code `04` and succeed on a second attempt once the nodes have the new route.

Only the dialer opens streams. It can have 128 active flows per connection. A further flow waits for a slot within the same 10-second limit. QUIC batches credit updates, so the receiver allows 144 streams and 81 MiB per connection to keep the last flow moving when the other 127 stall.

Each direction has a 512 KiB send buffer and a 512 KiB receive window per hop. When a reader stalls, its stream stops accepting data once the buffers fill. One flow can send at most 512 KiB per round trip on a hop, about 84 Mbit/s at 50 ms.

Each QUIC flow socket has its own thread. The first node runs the flow on the outgoing socket's thread. Relays and destinations use the incoming socket's thread. Flow sockets never host packet processing lanes. Link rates, weights, packet scheduling, configured drops, hooks and capture do not apply to these streams.

A TCP half-close ends just that direction after the final bytes. A reset aborts the whole flow. Each node then resets its own TCP connection at once, while a QUIC stream delivers the data that it has queued before its reset. macOS can lose such a TCP reset while the application reads slowly, so an application there may not learn that its connection broke. If the server has stopped reading, the flow keeps one of the 128 slots to each neighbor until the server reads on or closes, or a node on the path is gone, even if the client has given up. If the first or last node's process exits during a transfer, the local application reading from it gets a TCP reset. On macOS, if the application is still sending after a half-close, its first write after the node exits can succeed and the next can fail with “broken pipe”. Peers detect a dead node when QUIC's 30-second idle timer expires. Only the dialer sends keep-alives. Its first keep-alive after the last packet can restart the timer once, adding up to 3 seconds.

Running flows keep their path when routes change. When the controller announces a neighbor again, even at the same address, the next flow dials a fresh connection.

The controller records the first node's virtual address as the source and the client's source port. Both endpoints report the start and finish, using the reversed flow ID at the last node. Each hop reports application bytes written to its neighbor in each direction.

Replies travel back along the original streams. For reporting, each node looks up the reverse route using the reversed flow ID. If the directions follow different routes or a pair of nodes has several routes, both the stored reply route and the reply byte counts per link can be wrong. A missing reverse route can leave those counts out.

## Route lifecycle and coherence

Each processor and the connector install controller messages independently. A changed unicast table replaces the previous paths and clears cached flow choices. Replaying an identical table on reconnect preserves the cache. A group update replaces the paths for that source and group.

`ProcessorMessage::PinRouteForFlow` sets the source's cached path number and label. The next packet carries that choice over the packet links. Relays use their installed entry for that number even when their own flow cache contains a different choice.
