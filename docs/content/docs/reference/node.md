---
title: "Dataplane configuration"
description: "Reference for dataplane startup inputs, node and network settings, runtime state, and lossless runtime configuration."
---

The dataplane configuration file (typically `config.toml` or `node.toml`) defines node-specific settings.

## Startup CLI inputs

The node reads `./config.toml` if present. Without that file, supply the controller address on the command line. A file named with `-c` or `--config-path` must exist and be readable. Invalid TOML, unknown keys and incorrect types, including in nested tables, stop startup with a diagnostic.

Boolean options require a value. The CLI column shows an example for each one. Use `true` to enable an option or `false` to disable it.

| Input | Default | Description |
|-------|---------|-------------|
| `CONTROLLER_ADDR` (positional) | unset | Optional positional override for `controller_addr`. When provided, it takes precedence over values from the config file and CLI flags. |
| `-c`, `--config-path` | `config.toml` | Select a file on the command line. The file itself cannot set `config_path`. |

## Controller connection

Supply a host, a `host:port` pair or a WebSocket URL. Without an invite the node uses plain `ws://` and rejects `wss://` at startup. Use plain WebSocket only on a trusted network.

If the controller [requires invites](/docs/reference/controller#node-invites), put `invite = "<entire line from controller invite>"` at the top of the node file. Replace the text between the quotes, including the angle brackets. The node then uses TLS 1.3 even for a bare address or a `ws://` override. It checks the controller certificate and handshake signature before sending the membership proof. A different signer produces the message “the controller's certificate doesn't match the invite”. Check the address and obtain the current line from the controller operator.

Keep the file private (mode `0600`) and out of version control. The Python API and namespace children use the same setting. There is no command-line option because arguments are visible in process listings. Avoid `RUST_LOG=trace` with invites. The WebSocket library logs frame contents at that level, including the secret proof.

The node reconnects automatically. Remove `restart_on_disconnect` and the `--restart-on-disconnect` flag from older configurations. Neither is needed.

The node pings the controller every 10 seconds or after 256 outgoing messages, whichever comes first. At the message limit it waits for a pong before sending more messages. Each side closes the connection after 30 seconds without an incoming frame. After a disconnect the node waits up to 500 ms before trying again. After each failed attempt it waits 2 to 2.5 seconds. The startup exchange has its own 30-second limit.

A duplicate node ID stops the first startup. On reconnect the node retries while the controller releases the previous connection. A dropped Python `Dataplane` object keeps its node ID until the process exits.

Traffic can continue over existing links. New connections, including max mode connections, can use known addresses. A broken peer link can stay down if the peer restarts at the same address while the controller is unavailable.

The node keeps up to 16,384 outgoing messages, including flow reports awaiting confirmation. It drops the oldest when the queue fills. On reconnect it logs the time offline and the numbers kept and dropped. Metrics keep their original timestamps. A network cut can lose about 30 seconds of metrics that the node wrote before detecting the cut. Queue overflow can lose more.

Restart the nodes after changing the topology or other controller settings. A running node keeps its original settings and refuses a changed startup reply. Also restart the nodes after `--reset-db` or switching databases. See [Restarts and new experiments](/docs/reference/controller#restarts-and-new-experiments).

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `controller_addr` | `String` | unset | `--controller-addr` | Required here or on the command line, for example `ws://192.168.1.1:3000`. |
| `invite` | `String` | unset | (not exposed) | Shared secret line for the controller. File only. |
| `controller_connect_timeout_ms` | `u64` | `5000` | (not exposed) | Timeout in milliseconds for each WebSocket connection attempt, including reconnects. Config-file only. |

## Node identity

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `node_id` | `usize` | `0` | `--node-id` | Unique node number, starting at 1. See below for the default. |
| `n_nodes` | `usize` | `1` | `--n-nodes` | Number of nodes this process starts. A value above 1 selects [namespace mode](/docs/run/namespace-mode), which requires Linux. The controller sets the size of the experiment. |
| `node_id_offset` | `usize` | `0` | `--node-id-offset` | Offset added to the node numbers in [namespace mode](/docs/reference/namespace#settings). |

The controller does not assign node numbers. A single node with `node_id = 0` subtracts `external_base_addr` from its private IPv4 address. With the defaults, `172.16.8.4` becomes node 1 and `172.16.8.5` becomes node 2. The Docker examples without a `node_id` rely on this. The address must be above the base and in the same subnet under `local_netmask`. This only happens if `private_network_addr` is unset and the node finds the address itself. In every other case the node is left without a number. The controller refuses node 0 and the dataplane exits with that reason, so set `node_id` yourself on any other network.

## Network interface configuration

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `private_network_name` | `String` | `""` | `--private-network-name` | Shared private network identifier. |
| `private_network_interface` | `String` | `"eth0"` | `--private-network-interface` | Network interface for private network. |
| `private_network_addr` | `String` | `""` | `--private-network-addr` | Explicit IPv4 address for private network interface (auto-detected when empty). |
| `private_network_port` | `String` | `"8080"` | `--private-network-port` | Port for private network communication. |
| `public_network_interface` | `String` | `"eth0"` | `--public-network-interface` | Network interface for public network. |
| `public_network_addr` | `String` | `""` | `--public-network-addr` | Explicit IPv4 address for public network interface (auto-detected when empty). |
| `public_network_port` | `String` | `"8080"` | `--public-network-port` | Port for public network communication. |
| `tun_interface_name` | `String` | `"utun"` | `--tun-interface-name` | Name of the TUN interface. |
| `mtu` | `i32` | `1400`, or `1280` on WireGuard links | `--mtu` | TUN MTU in bytes, from 68 to 65535. The dataplane refuses other values when it reads the configuration. The TUN reader on macOS carries at most 9000 bytes. With WireGuard links, the node refuses to start with more than 9000. |
| `enable_local_interface` | `bool` | `true` | `--enable-local-interface false` | Enable the kernel TUN interface. Disable it when using the Python API. |

For node ID inference before the controller handshake, the file also accepts `external_base_addr` (default `172.16.8.3`) and `local_netmask` (default `255.255.255.0`). The controller supplies both values at startup. The spelling `external_base_address` is invalid.

## Processing configuration

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `num_tun_queues` | `usize` | `1` | `--num-tun-queues` | Number of TUN queues on Linux. Other platforms use one queue. |
| `num_packet_processors` | `usize` | `0` | `--num-packet-processors` | Number of packet processors (0 = use CPU count). |
| `channel_capacity` | `usize` | `1000` | `--channel-capacity` | Slots per channel between actors. Each slot holds one individual packet or up to eight packets of a [run](/docs/extend/node#packet-runs-and-queue-limits). |
| `fanout_pending_capacity` | `usize` | `channel_capacity` | `--fanout-pending-capacity` | Pending packets per child when `channel_backpressure` is enabled. Values below 1 become 1. Larger buffers delay backpressure. |
| `queue_capacity` | `usize` | `1000`, or `4000` on WireGuard links | `--queue-capacity` | Base capacity of each scheduler queue in packets. With backpressure off, FIFO with `TailDrop` reserves [256 extra places for small flows](/docs/extend/node#packet-runs-and-queue-limits). The channel feeding the scheduler can hold up to eight times as many packets as it has slots when packets travel together. Without a value, a WireGuard link [with a rate](/docs/reference/controller#link-rate-configuration) also gets 1,000, because the rate limits it and a longer queue would only add delay. |
| `channel_backpressure` | `bool` | `false` | `--channel-backpressure true` | Wait for space when a packet channel is full. With the default setting, a full channel can drop packets. When this is on, a slow node can hold up to 40 MiB of unread data for each QUIC link. |

## Transport and scheduling

The [controller](/docs/reference/controller) selects the link protocol and scheduling discipline for all nodes. Each dataplane configures its own queue drop strategy and [QUIC congestion control](/docs/reference/transport).

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `quic_congestion_control` | `CongestionControl` | `cubic` | `--quic-congestion-control` | Congestion control for links the node accepts, either `cubic` or `bbr`. The dialing side always uses the library default, CUBIC. |
| `scheduler_drop_strategy` | `DropStrategy` | `TailDrop` | `--scheduler-drop-strategy` | Use `TailDrop` or `Red` in TOML and `tail-drop` or `red` on the command line. The source of a max-mode flow bypasses the scheduler. Its full queue drops the newest packet unless backpressure is enabled. |

## Processing mode

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `feature` | `Feature` | `sequential` | `--feature` | Processing mode: `sequential` (in-order) or `concurrent` (parallel, may reorder). |

## Runtime-populated dataplane state

The node rejects the following fields in its configuration file. It also rejects `flow`. Configure flows on the [controller](/docs/reference/controller#flow-configuration).

| Field | Runtime source |
|-------|----------------|
| `local_address` | Computed from node identity and controller-provided base network settings. |
| `virtual_base_addr` | Received from controller startup configuration (`base_addr`). |
| `user_space_base_addr` | Received from controller startup configuration. |
| `user_space_address` | Computed from node identity and user-space base network. |
| `operating_mode` | Updated from controller node specifications. |
| `protocol`, `wireguard_encryption`, `scheduler_type` | Received from the [controller configuration](/docs/reference/controller#protocol-settings). |
| `quic` | Holds the node's QUIC key and the certificates signed by the controller. |
| `split_tcp` | Set per node in the [controller configuration](/docs/reference/controller#node-specifications). The node rejects `proxy` unless the links use QUIC or WireGuard. |
| `max_server_port` | The controller sends `0` to disable the listeners. With [split TCP](/docs/extend/node#split-tcp) enabled, every node accepts QUIC flow streams on this UDP port. Nodes set to `proxy` also accept SOCKS5 on loopback over TCP. |
| `transfer_port` | Received from the [controller configuration](/docs/reference/controller#server-settings). With WireGuard links, the node accepts lossless transfers on this UDP port. `0` turns them off. |

## TCP reordering configuration

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `enforce_tcp_order` | `bool` | `true` | `--enforce-tcp-order false` | Reorder TCP packets by sequence number before delivery. |
| `delay_tolerance` | `u64` | `500` | `--delay-tolerance` | Max microseconds to hold a flow waiting for missing TCP segment. |
| `backlog_tolerance` | `u64` | `0` | `--backlog-tolerance` | Max queued TCP packets before forcing delivery (0 = disabled). |

## User-space ports

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `user_space_client_port` | `u16` | `45535` | `--user-space-client-port` | User-space client port. |
| `user_space_server_port` | `u16` | `8888` | `--user-space-server-port` | User-space server port. |

## Metrics

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `metrics_collection_interval` | `u64` | `5` | `--metrics-collection-interval` | Metrics collection interval in seconds. |

## Namespace mode configuration

With `n_nodes` above 1, the node file describes many nodes on one Linux machine. [Namespace mode](/docs/reference/namespace#settings) lists the settings for its bridge, addresses, start-up delays, forwarding and NAT.

## Lossless session configuration

A partial `[lossless_runtime_config]` table inherits defaults for omitted fields, including `default_block_size = 8500`. For controller-managed lossless flows and all lossless Python or namespace transfers, set `queue_records` from 1 to 256 to bound each outgoing stream's queue. See [Lossless session configuration](/docs/reference/lossless) for the settings that apply to each transport.

Transfer streams bypass packet processors and the scheduler. Changing `num_packet_processors`, `feature`, `channel_backpressure`, `fanout_pending_capacity`, packet queue sizes or drop policy does not change how these streams forward records. [Link rates](/docs/reference/controller#link-rate-configuration) still apply to their payload bytes.
