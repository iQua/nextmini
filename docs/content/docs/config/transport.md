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

The QUIC client trusts the certificate in its local `server_cert.pem`. Separate dataplane image builds generate different self-signed certificates. For an isolated experiment, run all nodes from the same image build. If a connection fails, check the dataplane logs for the peer address and TLS error. The client makes up to ten attempts for an ordinary link. For split TCP it tries once. A new flow can try again after a failed dial.
