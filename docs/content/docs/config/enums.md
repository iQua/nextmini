---
title: "Config enums"
description: "Reference for all enum values used in Nextmini controller and dataplane configuration."
---

## Protocol

Transport protocol for inter-node communication.

| Value | Description |
|-------|-------------|
| `tcp` | TCP transport (default). |
| `udp` | UDP transport. |
| `wireguard` | [WireGuard](/docs/config/transport#wireguard-links) transport, encrypted unless `wireguard_encryption = false`. |
| `quic` | QUIC transport with configurable congestion control. |

## FlowTransport

Transport for controller-managed flows.

| Value | Description |
|-------|-------------|
| `tcp` | TCP-based flow transport (default). |
| `lossless_unicast` | Controller-managed transfer on a dedicated TCP or QUIC stream at each hop. |

## SchedulingDiscipline

Scheduler discipline for packet queues.

| Value | Description |
|-------|-------------|
| `fifo` | First-in, first-out (default). |
| `wrr` | Weighted round-robin. |

## DropStrategy

Use the TOML spelling for `scheduler_drop_strategy` and the CLI spelling for `--scheduler-drop-strategy`.

| TOML | CLI | Description |
|------|-----|-------------|
| `TailDrop` | `tail-drop` | Drop the incoming packet when the queue is full (default). With backpressure off, FIFO has [extra places for small flows](/docs/design/dataplane#packet-runs-and-queue-limits). |
| `Red` | `red` | [Random Early Detection](/docs/design/dataplane#packet-runs-and-queue-limits) drops packets before a lasting queue fills. |

## Feature

Packet processing mode.

| Value | Description |
|-------|-------------|
| `sequential` | Single processor per flow, guarantees packet order (default). |
| `concurrent` | Multiple processors, higher throughput but may reorder packets. |

## OperatingMode

Node operating mode.

| Value | Description |
|-------|-------------|
| `normal` | Standard operation (default). |
| `max` | One connection per flow. Requires TCP links. |

## SplitTcp

Set `split_tcp` in the controller's [node specifications](/docs/config/controller#node-specifications).

| Value | Description |
|-------|-------------|
| `off` | No local split TCP proxy (default). The node can still relay or receive flows from other nodes. |
| `proxy` | Serve SOCKS5 on loopback for applications that choose [split TCP](/docs/design/dataplane#split-tcp). Requires QUIC or WireGuard links. |

## CongestionControl

Congestion control on the accepting side of a QUIC link. The dialing side always uses CUBIC.

| Value | Description |
|-------|-------------|
| `bbr` | BBR congestion control. |
| `cubic` | CUBIC congestion control (default). |

## RouteForwardingMode

How routes forward traffic. The controller sets this value in its route messages. No configuration file accepts it.

| Value | Description |
|-------|-------------|
| `unicast` | Point-to-point forwarding (default). |
| `multicast` | Fan-out to multiple next hops. |
