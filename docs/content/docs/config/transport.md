---
title: "Transport Configuration"
description: "Select the link protocol on the controller and tune QUIC congestion control on each node."
---

## Controller settings

The [controller](/docs/config/controller) sends the link protocol and scheduling discipline to each node at startup. Put these fields at the top of the controller's `config.toml`, before any TOML table. Nodes reject `protocol` and `scheduler_type` in their files and have no `--protocol` or `--scheduler-type` flags.

```toml
protocol = "quic"
scheduler_type = "fifo"
```

The link protocol defaults to `tcp`. Use `udp` for datagrams or `quic` for QUIC streams. The top-level `flow_transport` setting separately selects how the controller generates application traffic. The `protocol` field inside `[routing]` selects a routing algorithm.

[Max mode](/docs/design/dataplane#max-mode) and SOCKS5 for external clients and servers require `tcp`. With `quic`, [split TCP](/docs/design/dataplane#split-tcp) offers a local SOCKS5 proxy for connections to nodes' virtual IPv4 addresses. Enable it with [`split_tcp = "proxy"`](/docs/config/controller#node-specifications). Each hop uses a separate QUIC connection on UDP `max_server_port` for these streams.

## Dataplane settings

Both ordinary QUIC links and QUIC connections for split TCP use CUBIC by default. The `quic_congestion_control` setting applies only to the side that accepts the connection. The dialing side always uses the library's default, CUBIC.

To use BBR on links a node accepts, put the following in the node's configuration file or pass `--quic-congestion-control bbr` to `nextmini`.

```toml
quic_congestion_control = "bbr"
```

To absorb bursts, each QUIC socket requests a 4 MiB receive buffer if the host default is smaller. On Linux, a node with `CAP_NET_ADMIN` can request more than `net.core.rmem_max`. If the socket reports less than 4 MiB, the node logs the available size and keeps using the socket.

On Linux, QUIC can send up to 44 datagrams together using UDP segmentation offload. At 1,472 bytes per datagram, the group fits within the 65,507-byte UDP payload limit. The internal send queue stays at 128 KiB. On macOS, QUIC uses the library's default socket provider.

## QUIC certificates

Each node generates a P-256 key at startup and keeps the private key in memory. The [controller](/docs/config/controller#protocol-settings) signs the public key after registration. A certificate has one name, such as `node-7`. Both ends of a QUIC connection trust only certificates issued by that controller. Nodes built separately can connect.

The dialer checks the next hop's number. On ordinary and tree links, both peers also compare the number in the hello with the certificate. A split TCP listener checks membership only. A relay can read what it forwards. The certificate does not authenticate the original source of a packet or flow.

**Use [node invites](/docs/config/controller#node-invites) or keep the controller on a trusted network.** Without invites, registration uses plain WebSocket. Anyone who can reach it can claim a free number, and someone on the path can replace the signer in the reply. Set `require_invite = true` on the controller and `invite` on each node to protect that connection with TLS 1.3.

All invited nodes trust each other. An invite does not bind a node to a number. The controller refuses a second registration while the first is connected. A disconnect frees the number without revoking the certificate. Certificates are valid from 1970 to 4096 without renewal. If a credential leaks, replace the signer, distribute a new invite if enabled and restart all nodes.

TCP, UDP and max mode have no link encryption or peer authentication. Protect the SOCKS5 ports and PostgreSQL separately.

If a connection fails, check the dataplane logs for the peer address and TLS error. The client makes up to ten attempts for an ordinary link. For split TCP it tries once. A new flow can try again after a failed dial.
