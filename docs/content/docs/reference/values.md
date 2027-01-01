---
title: "Allowed values"
description: "The words that a setting accepts, how they are written, and what each one means."
---

Write these values exactly as they stand here, also their capital letters. In the file, they are in quotes.

## For the controller

| Setting | Value | Meaning |
| --- | --- | --- |
| [`protocol`](/docs/reference/controller#protocol-settings) | `tcp` (default) | One [TCP](/docs/links/tcp) connection for each link |
| | `quic` | One [QUIC](/docs/links/quic) connection, encrypted from node to node |
| | `wireguard` | [WireGuard](/docs/links/wireguard), encrypted from end to end |
| [`flow_transport`](/docs/reference/controller#flow-configuration) | `tcp` (default) | The controller's flows are TCP inside the nodes |
| | `lossless_unicast` | They are [lossless transfers](/docs/traffic/lossless-transfers) |
| [`scheduler_type`](/docs/reference/controller#protocol-settings) | `fifo` (default) | First in, first out |
| | `wrr` | [A turn for each flow](/docs/network/queues#a-queue-for-each-flow), by weight |
| [`operating_mode`](/docs/reference/controller#node-specifications) | `normal` (default) | All flows share the links |
| | `max` | [A connection for each flow](/docs/links/max-mode), with TCP links |
| [`split_tcp`](/docs/reference/controller#node-specifications) | `off` (default) | No proxy. The node still passes on the flows of others. |
| | `proxy` | A [SOCKS5 proxy](/docs/links/split-tcp) for the programs on this node, with QUIC or WireGuard links |
| | `all` | [Every TCP connection](/docs/links/split-tcp#without-a-proxy) of the programs on this node to another node, without a proxy, on Linux |
| `type` in [`[topology]`](/docs/reference/controller#topology-configuration) | `full_mesh`, `ring`, `fat_tree`, `torus` | A [ready-made shape](/docs/network/topologies#four-ready-made-shapes) |
| `protocol` in [`[routing]`](/docs/reference/controller#routing-configuration) | `shortest_path` | A shortest path for each pair of nodes |
| `login` in [`[tailnet]`](/docs/reference/controller#tailscale-clients) | `off` (default) | Tailscale machines join only with a key |
| | `operator` | They can also ask with a link |

## For a node

| Setting | Value | Meaning |
| --- | --- | --- |
| [`scheduler_drop_strategy`](/docs/reference/node#transport-and-scheduling) | `TailDrop` (default) | A full queue [drops the new packet](/docs/network/queues#fill-a-queue) |
| | `Red` | It [begins earlier](/docs/network/queues#drop-earlier), before it is full |
| [`feature`](/docs/reference/node#processing-mode) | `sequential` (default) | One processor for each flow. Packets stay in order. |
| | `concurrent` | All processors for all packets. They can overtake each other. |
| [`quic_congestion_control`](/docs/reference/node#transport-and-scheduling) | `cubic` (default) | CUBIC |
| | `bbr` | [BBR](/docs/links/quic#congestion-control), for connections that others open to this node |
| [`session_mode`](/docs/reference/lossless#fields) | `plain` (default) | Blocks on one tree |
| | `fec` | Coded symbols on several trees |
| | `cloudcast` | A share of the blocks on each tree |

As options, two words of the drop strategy are written differently: `--scheduler-drop-strategy tail-drop` and `red`.

## Only in messages

`RouteForwardingMode` is `unicast` or `multicast`. The controller sends it with each route: to one next node, or as copies to several. No file accepts it.
