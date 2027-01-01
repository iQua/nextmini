---
title: "Transport configuration"
description: "Select the link protocol on the controller and tune QUIC congestion control on each node."
---

This page has every setting and limit of the links. If you still have to choose, begin with [Choose the links](/docs/links).

## Controller settings

The [controller](/docs/reference/controller) sends the link protocol and scheduling discipline to each node at startup. Put these fields at the top of the controller's `config.toml`, before any TOML table. Nodes reject `protocol` and `scheduler_type` in their files and have no `--protocol` or `--scheduler-type` flags.

```toml
protocol = "quic"
scheduler_type = "fifo"
```

The link protocol defaults to `tcp`. Use `wireguard` for [datagrams that are encrypted by default](#wireguard-links) or `quic` for QUIC streams. The top-level `flow_transport` setting separately selects how the controller generates application traffic. The `protocol` field inside `[routing]` selects a routing algorithm.

[Max mode](/docs/extend/node#max-mode) and SOCKS5 for external clients and servers require `tcp`. With `quic` or `wireguard`, [split TCP](/docs/extend/node#split-tcp) offers a local SOCKS5 proxy for connections to nodes' virtual IPv4 addresses. Enable it with [`split_tcp = "proxy"`](/docs/reference/controller#node-specifications). Each hop uses a separate QUIC connection on UDP `max_server_port` for these streams.

Nextmini no longer has plain UDP links, and the controller refuses `protocol = "udp"`. Use `protocol = "wireguard"` in its place, with `wireguard_encryption = false` for packets that are readable on the wire. Unlike plain UDP links, [WireGuard links](#wireguard-links) allow at most 512 nodes and carry no ordinary multicast. TCP and QUIC links do both.

## WireGuard links

With `protocol = "wireguard"`, nodes exchange ordinary traffic in encrypted [WireGuard](https://www.wireguard.com/protocol/) messages, unless you [turn encryption off for an experiment](#wireguard-links-without-encryption). The two end nodes of a flow share the encryption keys. This also holds over several hops: a relay forwards messages that it cannot read or change.

```toml
protocol = "wireguard"
```

Each node makes a new X25519 key when it starts and keeps the secret in memory. The controller passes on the public keys. A restarted node replaces its old key on all other nodes. Links and routes stay up while the controller is away.

**Set [`require_invite = true`](/docs/reference/controller#node-invites) unless everything runs on one trusted machine.** The keys are only as trustworthy as the controller connection that delivers them. Without invites, anyone who can reach the controller can claim a free node ID, and someone on the path can replace keys.

A relay still sees the numbers of the two end nodes and the path, and the size, count and timing of messages. It also sees a random-looking label per flow, which separates flows in its queues but does not tell their addresses or ports.

In the `metrics` table, the source reports the exact flow and size of its packets. A relay reports the virtual addresses of the end nodes with both ports zero, and up to 15 bytes of padding per packet. With `wrr`, relays give all flows the same weight.

Limits:

- The controller needs a [topology](/docs/reference/controller#topology-configuration) with at most 512 nodes. It counts them from a preset or from the edges. If you have neither, set `topology.n_nodes`. All nodes need the same Nextmini release.
- Neighbors must reach each other over UDP on `private_network_port` or `public_network_port`, 8080 by default.
- The MTU defaults to 1,280 bytes. The network below must carry 60 bytes more on a direct link and 88 bytes more behind a relay. Nodes never fragment these messages. If one is too long, the node drops it and logs a warning. You can set `mtu` up to 9,000, with the same value on all nodes. A node refuses packets above its own `mtu`.
- Ordinary multicast, max mode, link probes and `channel_backpressure = true` do not work on these links.
- A packet that arrives more than 8,000 packets behind the newest one of the same two nodes is lost. Use paths of similar delay between two nodes.
- After 90 seconds without an answer from a neighbor, a node drops the packets for it and tries again after 30 seconds.

### WireGuard links without encryption

Set `wireguard_encryption = false` beside `protocol = "wireguard"` on the controller to see the packets in a capture, or to measure what encryption costs. The same packets then travel over the same links, queues and routes, each behind the [28-byte header](/docs/extend/node#link-records) and readable.

**Anyone on the way can read, change and forge these packets.** Use this only for experiments on a trusted network. The controller and every node log a warning when they start. Transfers and split TCP beside the links stay encrypted between neighbors.

- The setting holds for the whole network. Restart the controller and all nodes to change it. Nodes with different settings drop each other's messages and log it. A node never falls back to the other mode.
- A node takes packets only from the address and port that the controller gave for a neighbor. `private_network_port` and `public_network_port` must therefore be equal, and NAT between neighbors must not change the address or the port.
- The network below must carry 56 bytes more than the MTU, also behind a relay. Relays report the exact flow and size of each packet. With `wrr`, relays still give all flows the same weight, as on QUIC links.

### Transfers and split TCP beside WireGuard

[Lossless transfers](/docs/reference/lossless) and [split TCP](/docs/extend/node#split-tcp) don't travel in WireGuard messages. They use separate QUIC connections between neighbors, as on QUIC links. Both are off by default.

```toml
protocol = "wireguard"
transfer_port = 8082  # lossless transfers

[[nodes]]
node_id = 1
split_tcp = "proxy"   # split TCP, on max_server_port (8081 by default)
```

**Relays can read this data.** QUIC encrypts it on each hop, but every relay on the path decrypts it and could change it. Only ordinary traffic is hidden from relays, and only with encryption on. Encrypt the data yourself if a relay must not see it.

- Every node listens on UDP `transfer_port`, and with split TCP also on UDP `max_server_port`. Neighbors must reach each other there. A port that is off opens no socket.
- A node dials a neighbor when the first transfer or split TCP flow needs it, and then keeps the connection.
- The link ports of each node, `transfer_port` and `max_server_port` must all differ. A node that can't open one of them refuses to start. For several nodes on one host, use [namespace mode](/docs/run/namespace-mode).
- Without `transfer_port`, the controller refuses `flow_transport = "lossless_unicast"`, and Python transfer calls raise an error.
- The connections use [QUIC certificates](#quic-certificates) from the controller.

## Dataplane settings

Ordinary QUIC links and the QUIC connections for split TCP and transfers use CUBIC by default. The `quic_congestion_control` setting applies only to the side that accepts the connection. The dialing side always uses the library's default, CUBIC.

To use BBR on links a node accepts, put the following in the node's configuration file or pass `--quic-congestion-control bbr` to `nextmini`.

```toml
quic_congestion_control = "bbr"
```

To absorb bursts, each QUIC socket requests a 4 MiB receive buffer if the host default is smaller, and each WireGuard socket 7 MiB. On Linux, a node with `CAP_NET_ADMIN` can request more than `net.core.rmem_max`. If the socket reports less than it requested, the node logs the available size and keeps using the socket.

On Linux, QUIC can send up to 44 datagrams together using UDP segmentation offload. At 1,472 bytes per datagram, the group fits within the 65,507-byte UDP payload limit. The internal send queue stays at 128 KiB. On macOS, QUIC uses the library's default socket provider.

## QUIC certificates

Each node generates a P-256 key at startup and keeps the private key in memory. The [controller](/docs/reference/controller#protocol-settings) signs the public key after registration. A certificate has one name, such as `node-7`. Both ends of a QUIC connection trust only certificates issued by that controller. Nodes built separately can connect.

The dialer checks the next hop's number. On packet links, both peers also compare the number in the hello with the certificate. A listener for split TCP or transfers checks membership only. A relay can read what it forwards. The certificate does not authenticate the original source of a packet or flow.

**Use [node invites](/docs/reference/controller#node-invites) or keep the controller on a trusted network.** Without invites, registration uses plain WebSocket. Anyone who can reach it can claim a free number, and someone on the path can replace the signer in the reply. Set `require_invite = true` on the controller and `invite` on each node to protect that connection with TLS 1.3.

All invited nodes trust each other. An invite does not bind a node to a number. The controller refuses a second registration while the first is connected. A disconnect frees the number without revoking the certificate. Certificates are valid from 1970 to 4096 without renewal. If a credential leaks, replace the signer, distribute a new invite if enabled and restart all nodes.

TCP, max mode and WireGuard links with `wireguard_encryption = false` have no link encryption or peer authentication. Protect the SOCKS5 ports and PostgreSQL separately.

If a connection fails, check the dataplane logs for the peer address and TLS error. The client makes up to ten attempts for an ordinary link. For split TCP it tries once. A new flow can try again after a failed dial.
