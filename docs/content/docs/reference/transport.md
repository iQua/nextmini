---
title: "Settings and limits of the links"
description: "TCP, QUIC and WireGuard links, max mode, split TCP and the connections beside the links: their settings, ports, limits and who is protected from whom."
---

[Choose the links](/docs/links) helps you to decide. This page has every setting and every limit.

The controller chooses for the whole network. Put these lines at the top of its [`config.toml`](/docs/reference/controller#protocol-settings):

```toml
protocol = "quic"
scheduler_type = "fifo"
```

A node refuses both in its own file and has no option for them. Don't confuse `protocol` with `flow_transport`, which is for the [flows of the controller](/docs/reference/controller#flow-configuration), or with `protocol` in `[routing]`.

## What works with which links

| | TCP | QUIC | WireGuard |
| --- | --- | --- | --- |
| Nodes | no limit | no limit | at most 512 |
| Largest `mtu` | 65,535 | 65,535 | 9,000 |
| Packets to a [multicast group](/docs/traffic/multicast-groups) | yes | yes | no |
| [Lossless transfers](/docs/how-it-works/lossless) | yes | yes | with `transfer_port` |
| [Max mode](#max-mode) | yes | no | no |
| [Split TCP](#split-tcp) | no | yes | yes |
| SOCKS5 for clients and servers outside | yes | no | no |
| [Probes](/docs/run/measure-a-link) | yes | no | no |
| `channel_backpressure` | yes | yes | no |

On macOS, the TUN interface carries at most 9,000 bytes with all links. Plain UDP links no longer exist. The controller refuses `protocol = "udp"`. Take WireGuard, if you like [without encryption](#wireguard-links-without-encryption).

## Who is protected from whom

| Link | Others on the way | Relays | Who is at the other end? |
| --- | --- | --- | --- |
| TCP, also in max mode | can read and change | can read and change | Nobody checks |
| QUIC | can't read | can read and change | Checked by certificate |
| WireGuard | can't read | can't read or change | Checked by key |
| WireGuard without encryption | can read, change and forge | can read and change | Only the address is checked |
| Transfers and split TCP, beside WireGuard too | as with QUIC, and with TCP links as with TCP | can read and change | Checked by certificate, except with TCP links |

**All of this is only as good as the connection to the controller.** It hands out the certificates and keys. Without [invites](/docs/run/invites), anyone who reaches it can take a free number, and somebody on the way can replace the keys. Set `require_invite = true` unless everything runs on one trusted machine or network. The ports of SOCKS5 and PostgreSQL need protection of their own.

## WireGuard links

[WireGuard links](/docs/links/wireguard) encrypt from the first node of a path to the last.

| What | Value |
| --- | --- |
| Port | UDP, [`private_network_port` or `public_network_port`](/docs/reference/node#network-interface-configuration). Neighbors must reach each other there. |
| Largest packet of a program | `mtu`, 1,280 bytes by default. Set the same on all nodes. A node refuses larger packets. |
| More bytes on the cable | 60 to a neighbor, 88 behind a relay. A message that is too long is dropped with a warning, never divided. |
| Order | A packet that is more than 8,000 packets behind the newest one of the same two nodes is lost. Take paths of similar delay. |
| A neighbor that doesn't answer | After 90 seconds, its packets are dropped. The node tries again every 30 seconds. |
| Keys | New at each start and only in memory. The controller passes on the public half. |

All nodes need the same release. Links go on while the controller is away. A node that restarts gets a new key, which replaces the old one everywhere.

### What a relay sees

The numbers of the two end nodes, the path, and the size, number and time of the messages. It also sees a label for each flow. The label separates the flows in the queues, but tells nothing about addresses and ports.

In the table [`metrics`](/docs/reference/database#metrics), the source therefore reports the exact flow and size. A relay reports the two nodes with ports 0, and up to 15 more bytes for each packet. With `"wrr"`, relays give every flow the same weight.

### WireGuard links without encryption

`wireguard_encryption = false` is for experiments on a network that you trust: to read the packets in a capture, or to measure what encryption costs. Links, queues and routes stay the same.

- It holds for the whole network. Restart the controller and all nodes after a change. Nodes with different settings drop each other's messages and say so in the log. The controller and each node warn at their start.
- `private_network_port` and `public_network_port` must be equal. A node accepts packets only from the address and port that the controller has named, so NAT between neighbors must not change them.
- The cable must carry 56 bytes more than `mtu`, also behind a relay.
- Relays report the exact flow and size. With `"wrr"`, they still give every flow the same weight, as on QUIC links.
- Transfers and split TCP stay encrypted between neighbors.

### Transfers and split TCP beside WireGuard

Both use QUIC connections of their own, and both are off at first.

```toml
protocol = "wireguard"
transfer_port = 8082  # lossless transfers

[[nodes]]
node_id = 1
split_tcp = "proxy"   # or "all": split TCP, on max_server_port (8081 by default)
```

- **Relays can read this data**, also when the links hide everything else. Encrypt it yourself if they must not.
- Every node listens on UDP `transfer_port`, and with split TCP also on UDP `max_server_port`. A port that is off isn't opened.
- The ports of the links, `transfer_port` and `max_server_port` must all differ. A node that can't open one of them doesn't start. For many nodes on one machine, use [namespace mode](/docs/run/namespace-mode).
- A node connects when the first transfer or flow needs it, and keeps the connection.
- Without `transfer_port`, the controller refuses `flow_transport = "lossless_unicast"`, and transfers in Python raise an error.

## QUIC links

| Setting of a node | Default | Meaning |
| --- | --- | --- |
| [`quic_congestion_control`](/docs/reference/node#transport-and-scheduling) | `"cubic"` | `"cubic"` or `"bbr"` for [everything that this node sends over QUIC](/docs/links/quic#congestion-control) |

[Split TCP](/docs/links/split-tcp#who-repairs-and-how-fast) shows what BBR can change. The limits:

| What | Value |
| --- | --- |
| Attempts to open a link | [Until it works](/docs/how-it-works/links#when-a-node-was-asleep), one second after each failure. For split TCP one, and the next flow tries again. |
| A dead neighbor is noticed | on links after 10 seconds of silence, with split TCP and transfers after 30 |
| Datagrams in one system call on Linux | 44, at most 65,507 bytes together |
| Waiting data before that call | 128 KiB |

If a connection doesn't come up, the log has the address and the TLS error. [When a link doesn't come up](/docs/links/quic#when-a-link-doesnt-come-up) continues from there.

### QUIC certificates

Each node makes a P-256 key at its start and keeps it in memory. The controller signs the public half with its [`signer.pem`](/docs/reference/controller#protocol-settings). The certificate has the name of the node, such as `node-7`.

- Both sides accept only certificates from this controller. Programs that were built separately can still connect.
- The side that dials checks the number of its neighbor. On links, both sides do. The ports for split TCP and transfers check only that the other one belongs to the network.
- A certificate says who the neighbor is, not who sent a packet or flow first.
- It is valid from 1970 to 4096. When a node leaves, its number is free again, but its certificate stays valid. If a key leaks, replace `signer.pem`, give out new invites and restart all nodes.

## Buffers of the sockets

A burst must not overflow the socket, so a node asks for 4 MiB for what arrives on a QUIC socket, and for 7 MiB in each direction on a WireGuard socket. On Linux, a node with `CAP_NET_ADMIN` can go beyond `net.core.rmem_max`. Otherwise the log says how much it got, and the node goes on. [Room for what arrives](/docs/performance/queues#room-for-what-arrives) explains the sizes.

## Max mode

Each flow has TCP connections of its own. [Max mode](/docs/links/max-mode) shows it, and [inside a node](/docs/extend/node#max-mode) is how it works.

| What | Value |
| --- | --- |
| Port | TCP `max_server_port`, 8081. It asks nobody who they are. Use it only where you trust every machine. |
| Waiting packets of a flow | `queue_capacity`. Then the newest is dropped. With `channel_backpressure`, the flow waits, and other flows of this source may have to wait too. |
| Time to connect | 10 seconds. Then the waiting packets are dropped, and the next packet tries again. |
| Open files in a relay | 2 for each flow, and on Linux 4 more for its two pipes. Raise the limit for thousands of flows. |
| Doesn't apply | Rates, schedulers, `Red`, and everything that looks at packets in a relay |

When does the connection of a flow close?

| State of the flow | After silence of |
| --- | --- |
| TCP that both sides have closed, or that was reset | 2 seconds |
| Open TCP that uses this connection in both directions | 2 hours and 4 minutes |
| All others: UDP, ping, and TCP without an answer on this connection | 60 seconds |

If a machine disappears while data is on its way, an open flow can hang for about 15 minutes, as long as TCP tries again. If a relay restarts, the next packet of the flow opens a new connection, and a download goes on.

The same port serves SOCKS5 for a client and a server outside the network, as in [Web traffic](/docs/traffic/curl). The client waits at most 10 seconds for an answer.

## Split TCP

[Split TCP](/docs/links/split-tcp) offers a SOCKS5 proxy on `127.0.0.1`. It knows only `CONNECT` to the address of a node, without a password.

| What | Value |
| --- | --- |
| Port | TCP `max_server_port` on `127.0.0.1` for programs, and UDP with the same number between the nodes |
| Flows at once to a neighbor | 128. A further one waits for a place, at most 10 seconds. |
| Data of a flow on its way on each hop | 512 KiB. With a round trip of 50 ms, that is about 84 Mbit/s. |
| Time for the last node to reach the server | 5 seconds |
| Time for the whole opening | 10 seconds on each node |
| A dead neighbor is noticed | after 30 seconds, sometimes 3 more |
| Doesn't apply | Rates, weights, queues, and everything that looks at packets |

The proxy answers with these codes:

| Code | Meaning |
| --- | --- |
| `00` | Connected |
| `01` | Timeout, or another failure |
| `02` | This destination isn't allowed |
| `04` | No route, or the next node can't be reached. While routes are replaced, a second attempt can succeed. |
| `05` | The server has refused |

The server sees the last node as its client. That is a connection on this one machine, so rules of a firewall on the TUN interface don't see it. A flow keeps its path when routes change.

With [`split_tcp = "all"`](/docs/links/split-tcp#without-a-proxy), there is no proxy. These limits apply to programs on the nodes.

| What | Value |
| --- | --- |
| Port | TCP at the node's own address in Nextmini's network. Linux chooses the number. It closes every connection that the node hasn't turned there itself. |
| Time for the whole opening | 1 second, then the tunnel |
| Time for the program's connection to arrive at the node | 1 second. If a firewall drops it, the next attempt takes the tunnel. |
| After such a failure | 60 seconds in the tunnel for this server, address and port. Not after a refusal. |
| Connections at once | 4,096 on a node, then the tunnel |
| The server sees | the client's address and port. A firewall on the TUN interface sees the connection too. |

### TCP from a laptop to a website

With `"all"` at the [entry](/docs/tailscale/split-website), a laptop can use split TCP through a different exit. Its streams share the 128 places per neighbor with programs on the nodes. The exit opens an ordinary TCP connection to the website. The website sees the exit's address.

| What happens | What the entry does |
| --- | --- |
| Any hop has used all 128 places | Sends the first packet through the tunnel immediately. Tries splitting the next connection. |
| No split path after one second, or a repeated SYN before Linux at the entry answers | Uses the tunnel to the chosen exit. Skips splitting for 60 seconds for this IPv4 address and port. |
| The exit denies the connection or the website refuses it | Returns a TCP reset to the laptop. |
| The exit disappears | Resets the split connection. |

These connections count toward the [limit of 65,536 at the entry](/docs/reference/controller#when-the-choice-changes). There is no extra listening port or forwarding rule.
