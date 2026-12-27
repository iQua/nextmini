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

The link protocol defaults to `tcp`. Use `udp` for datagrams or `quic` for QUIC streams. [Max mode](/docs/design/dataplane#max-mode) and the SOCKS5 proxy work only with `tcp`. The top-level `flow_transport` setting separately selects how the controller generates application traffic. The `protocol` field inside `[routing]` selects a routing algorithm.

## Dataplane settings

For QUIC links, each server uses BBR by default. To select CUBIC, put the following in the node's configuration file or pass `--quic-congestion-control cubic` to `nextmini`.

```toml
quic_congestion_control = "cubic"
```

Each QUIC socket asks for a receive buffer of 4 MiB, because bursts overflow the usual default of Linux. A node with `CAP_NET_ADMIN` always gets this size. Other nodes get at most `net.core.rmem_max`, and a warning in the log gives the size that the host granted.

The QUIC client trusts the certificate in its local `server_cert.pem`. Separate dataplane image builds generate different self-signed certificates. For an isolated experiment, run all nodes from the same image build. If a connection fails, check the dataplane logs for the peer address and TLS error. The client makes up to ten connection attempts.
