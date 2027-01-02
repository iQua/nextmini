---
title: "Settings of a node"
description: "Every setting of the node file and its option on the command line: the default, the limits, and the lesson that uses it."
---

A node reads `config.toml` in the folder where it starts, or the file that you name with `--config-path`. Without a file, give it at least the address of the controller:

```bash
nextmini --node-id 4 192.168.1.10:3000
```

- **Options are named like settings**, with `-` in place of `_`: `queue_capacity` is `--queue-capacity`. An option wins over the file. In the tables, *file only* marks the settings without an option.
- On/off options need a value: `--channel-backpressure true`.
- A file that you name must exist. An unknown name, a wrong type or invalid TOML stops the node with a message.
- The kind of links, the scheduler, max mode and split TCP aren't here. The [controller](/docs/reference/controller) sets them for all nodes.

## Controller connection

| Setting | Default | Meaning and limits |
| --- | --- | --- |
| `controller_addr` | required | `host:port` or a `ws://` address. Always write the port. Without it, the node tries port 80, not 3000. `nextmini ADDRESS` wins over `--controller-addr`, and both win over the file. |
| `invite` | none | The secret line from [`controller invite`](/docs/run/invites). File only, because others can see the options of a program. |
| `controller_connect_timeout_ms` | `5000` | Longest time for one attempt to connect, in milliseconds. File only. |

**With an invite**, the node uses TLS 1.3, whatever the address says. It checks the certificate of the controller before it proves that it belongs here. `the controller's certificate doesn't match the invite` means a wrong address or an old line. Without an invite, the node refuses `wss://`. Keep the file private (mode `0600`) and out of Git. Don't use `RUST_LOG=trace` with an invite, because the log then contains the line.

**If the connection breaks**, the node goes on and connects again by itself. Its links and flows keep working.

| What | Value |
| --- | --- |
| A sign of life to the controller | every 10 seconds, or after 256 messages |
| Connection counts as broken | after 30 seconds without an answer |
| First new attempt | within half a second |
| Further attempts | every 2 to 2.5 seconds |
| Messages that wait meanwhile | 16,384. Then the oldest ones are dropped. |

- The reports about flows wait for a confirmation and are repeated. Metrics aren't: a break can cost about 30 seconds of them, and more if the queue is full. They keep their time. When the node is back, its log says how long it was away and how much it kept and dropped.
- New connections to known neighbors still work without the controller. A link that breaks can stay down if the neighbor restarts at the same address meanwhile.
- A number that is in use stops a node that starts. A node that comes back tries again until the controller has closed the old connection.
- A running node keeps the settings from its first `StartUp`. The entry gets the current exit choices and access rules again when it reconnects. See [what to restart](/docs/reference/controller#restarts-and-new-experiments).

Remove `restart_on_disconnect` from old files. It is no longer needed.

## Node identity

| Setting | Default | Meaning and limits |
| --- | --- | --- |
| `node_id` | `0` (none) | Number of the node, 1 to 16,777,215, and within the [network](/docs/reference/controller#network-address-configuration) |
| `n_nodes` | `1` | Number of nodes that this command starts. More than 1 means [namespace mode](/docs/run/namespace-mode), only on Linux. |
| `node_id_offset` | `0` | Added to the numbers in [namespace mode](/docs/reference/namespace#settings) |
| `external_base_addr` | `172.16.8.3` | For the calculation below. File only. |
| `local_netmask` | `255.255.255.0` | For the calculation below. File only. |

**Always set the number.** Without one, a node subtracts `external_base_addr` from its own private address, so `172.16.8.4` becomes node 1. Some of the Docker examples rely on this. It works only if the node finds this address itself, and if it is higher than the base and in the same network under `local_netmask`. Otherwise the node has no number, and the controller refuses it.

## Network interface configuration

| Setting | Default | Meaning and limits |
| --- | --- | --- |
| `private_network_name` | `""` | Nodes with the same name here reach each other over their private addresses. All others use the public ones. Without a name, a node uses the public addresses. |
| `private_network_interface` | `"eth0"` | Interface in the private network |
| `private_network_addr` | that of the interface | Its IPv4 address |
| `private_network_port` | `"8080"` | Port for the links there, in quotes |
| `public_network_interface` | `"eth0"` | The same for the public network |
| `public_network_addr` | that of the interface | |
| `public_network_port` | `"8080"` | |
| `enable_local_interface` | `true` | `false` runs the node without a TUN interface. Python programs always do. |
| `tun_interface_name` | `"utun"` | Name of the TUN interface |
| `allow_exit` | `false` | Let this node [forward client packets](#forwarding-for-tailscale-clients) to public addresses and assigned private ranges. Linux only. File only. |
| `mtu` | `1400`, with WireGuard links `1280` | Largest packet of a program in bytes, 68 to 65,535. With WireGuard links and on macOS, at most 9,000. All nodes need the same value. |

[Several machines](/docs/run/several-machines) uses both kinds of addresses. The packets on the cable are larger than `mtu`. For WireGuard, [the exact sizes](/docs/reference/transport#wireguard-links) matter.

### Forwarding for Tailscale clients

With `allow_exit = true`, **you let the controller send Tailscale clients through this machine to public IPv4 addresses and to private ranges it assigns to this node**. The exit checks each private destination against its own assignments when it forwards a packet or opens a split connection. A range assigned only to another exit stays closed. The setting `to = ["internet"]` alone includes no private addresses.

Several nodes can serve as [exits](/docs/reference/controller#internet-access). Restart a node after changing `allow_exit`. Each exit needs `enable_local_interface = true`, at least one TUN queue and a free, fixed interface name of 1 to 15 characters. Use ASCII letters, digits, `-`, `_` or `.`. The names `.` and `..` are refused.

When the controller names an entry, **every node with `allow_exit = true`** prepares to forward packets at startup. It needs `iptables` and `CAP_NET_ADMIN`. If forwarding is off, it also needs permission to write `/proc/sys/net/ipv4/ip_forward`. If setup fails, the node stops.

- The node turns on IPv4 forwarding. It forwards packets from clients on the TUN interface to other interfaces. `MASQUERADE` replaces the client's address with the address of the outgoing interface.
- It forwards only answers and related packets (`ESTABLISHED`, `RELATED`) back to the clients. It drops client packets for its own addresses outside the TUN network. It also drops client packets when Linux at the exit changes their destination to another machine or container (`DNAT`), as Docker does for published ports.
- At a normal stop it removes its own rules and restores the old value of `ip_forward`. After a crash, start it again with the same TUN name, `allow_exit = true` and an entry. It first removes the old rules. Their comments, such as `nextmini:exit:utun:0`, give the interface and the old value of `ip_forward`.

With [split TCP at the entry](/docs/tailscale/split-website), the exit can open its own TCP connection to a website. The `FORWARD` rules never see that connection. The exit requires the [controller's permission](/docs/reference/controller#split-tcp-through-an-exit), the entry as source and a client address. It refuses its own addresses, including secondary addresses and ports published there by containers.

To check the address, the exit tries to bind a UDP socket to it on port zero. This sends no packet. Only `EADDRNOTAVAIL` lets the TCP connection proceed. With `net.ipv4.ip_nonlocal_bind = 1` the exit therefore refuses every split connection to a website. A refusal goes straight back to the client.

**The rules protect only addresses in the exit's network namespace.** In [namespace mode](/docs/run/namespace-mode#an-internet-exit) or a container, clients can reach the host at a public address or at a private address in an allowed range. The host's firewall must refuse connections from the bridge or the container network to private services.

The exit puts its `ACCEPT` rule above your existing `FORWARD` rules. Use [grants](/docs/tailscale/node-rules#private-ranges) at the entry to limit which addresses and ports clients can reach.

Other machines see the exit's address. Where a firewall trusts that address, it also lets in every client with a grant for the port. This applies to the controller's port and other nodes' link ports on public addresses. Set [`require_invite = true`](/docs/reference/controller#node-invites) on the controller and use QUIC or encrypted WireGuard for the links.

Use TCP links or WireGuard links with `wireguard_encryption = false` only if you control every machine that can reach the link ports of any node. These links don't check who sends, and each node forwards packets along their path. Anyone who reaches such a port can send packets to the Internet from the exit's address. A modified node can also send packets that look like replies from a website. QUIC checks the neighbor on each link, so you have to trust every node in the network. For packets in the encrypted WireGuard tunnel the entry checks the exit itself, even through a relay. Split streams use QUIC between neighbors, so you must trust every node with access to the exit.

## Processing configuration

| Setting | Default | Meaning and limits |
| --- | --- | --- |
| `num_packet_processors` | `0` | Number of [processors](/docs/how-it-works/packet#one-processor-for-each-flow). `0` means one for each CPU. |
| `num_tun_queues` | `1` | Queues of the TUN interface. Only Linux can have several. |
| `channel_capacity` | `1000` | Places between two tasks, at least 1. A place holds one packet, or up to eight that [travel together](/docs/extend/node#packets-that-travel-together). |
| `queue_capacity` | `1000`, with WireGuard links `4000` | [Places in the queue](/docs/network/queues) of each link, in packets. A WireGuard link with a [rate](/docs/reference/controller#link-rate-configuration) has 1,000 too. `0` takes `channel_capacity`. |
| `channel_backpressure` | `false` | `true` makes a node [wait](/docs/how-it-works/queues#let-the-waiting-travel-back) where it would drop a packet. Not with WireGuard links. With QUIC, up to 40 MiB for each link then wait in a slow node. |
| `fanout_pending_capacity` | `channel_capacity` | Places in front of each link for copies to several neighbors, at least 1. Used only with `channel_backpressure`. More places delay the waiting. |

A queue with `TailDrop` has [256 more places](/docs/performance/queues#a-reserve-for-small-flows) for flows with fewer than eight packets in it, unless `channel_backpressure` or `"wrr"` is on. In front of a queue, more packets can wait: `channel_capacity` places with up to eight packets each.

## Transport and scheduling

| Setting | Default | Values and meaning |
| --- | --- | --- |
| `scheduler_drop_strategy` | `"TailDrop"` | What a full queue drops. `"Red"` begins [earlier](/docs/network/queues#drop-earlier). On the command line: `tail-drop`, `red`. A flow in max mode doesn't use this queue. Its own one drops the newest packet. |
| `quic_congestion_control` | `"cubic"` | [`"cubic"` or `"bbr"`](/docs/links/quic#congestion-control) for everything that this node sends over QUIC |

## User-space ports

| Setting | Default | Meaning |
| --- | --- | --- |
| `user_space_client_port` | `45535` | First port on the sending side of the controller's flows, and the usual source port in Python |
| `user_space_server_port` | `8888` | Port on the receiving side |

## Metrics

| Setting | Default | Meaning |
| --- | --- | --- |
| `metrics_collection_interval` | `5` | Seconds between two reports, at least 1, into the table [`metrics`](/docs/reference/database#metrics) |

[Read the results](/docs/run/results#what-did-each-link-carry) uses them.

## Namespace mode configuration

[Settings of namespace mode](/docs/reference/namespace#settings) has a page of its own: the bridge, its addresses, the waiting times, forwarding and NAT.

## Lossless session configuration

The section `[lossless_runtime_config]` also has [its own page](/docs/reference/lossless). Transfers don't pass through processors and queues, so these settings don't change them: `num_packet_processors`, `channel_backpressure`, `fanout_pending_capacity`, `queue_capacity` and `scheduler_drop_strategy`. Link rates do apply.

## What the node gets from the controller [#runtime-populated-dataplane-state]

These names are in the code and in the log, but the node refuses them in its file.

| Name | Comes from |
| --- | --- |
| `protocol`, `wireguard_encryption`, `scheduler_type` | [Protocol settings](/docs/reference/controller#protocol-settings) |
| `max_server_port`, `transfer_port` | [Server settings](/docs/reference/controller#server-settings). `0` means that nobody listens. |
| `operating_mode`, `split_tcp` | [Node specifications](/docs/reference/controller#node-specifications) |
| `entry`, `entry_port` | [Tailscale clients](/docs/reference/controller#tailscale-clients) |
| `virtual_base_addr`, `user_space_base_addr` | [Network addresses](/docs/reference/controller#network-address-configuration) |
| `local_address`, `user_space_address` | The number of the node and these base addresses |
| `quic` | The key of the node and the certificates that the controller signed |
| `flow` | An older name. [Flows](/docs/reference/controller#flow-configuration) belong to the controller. |
