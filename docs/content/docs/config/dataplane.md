---
title: "Dataplane Configuration"
description: "Reference for dataplane startup inputs, node and network settings, runtime state, and lossless runtime configuration."
---

The dataplane configuration file (typically `config.toml` or `node.toml`) defines node-specific settings.

## Startup CLI Inputs

The node reads `./config.toml` if present. Without that file, supply the controller address on the command line. A file named with `-c` or `--config-path` must exist and be readable. Invalid TOML, unknown keys and incorrect types, including in nested tables, stop startup with a diagnostic.

Boolean options require a value. The CLI column shows an example for each one. Use `true` to enable an option or `false` to disable it.

| Input | Default | Description |
|-------|---------|-------------|
| `CONTROLLER_ADDR` (positional) | unset | Optional positional override for `controller_addr`. When provided, it takes precedence over values from the config file and CLI flags. |
| `-c`, `--config-path` | `config.toml` | Select a file on the command line. The file itself cannot set `config_path`. |

## Controller Connection

Supply a host, a `host:port` pair or a WebSocket URL. Without an invite the node uses plain `ws://` and rejects `wss://` at startup. Use plain WebSocket only on a trusted network.

If the controller [requires invites](/docs/config/controller#node-invites), put `invite = "<entire line from controller invite>"` at the top of the node file. Replace the text between the quotes, including the angle brackets. The node then uses TLS 1.3 even for a bare address or a `ws://` override. It checks the controller certificate and handshake signature before sending the membership proof. A different signer produces the message “the controller's certificate doesn't match the invite”. Check the address and obtain the current line from the controller operator.

Keep the file private (mode `0600`) and out of version control. The Python API and namespace children use the same setting. There is no command-line option because arguments are visible in process listings. Avoid `RUST_LOG=trace` with invites. The WebSocket library logs frame contents at that level, including the secret proof.

The node reconnects automatically. Remove `restart_on_disconnect` and the `--restart-on-disconnect` flag from older configurations. Neither is needed.

The node pings the controller every 10 seconds or after 256 outgoing messages, whichever comes first. At the message limit it waits for a pong before sending more messages. Each side closes the connection after 30 seconds without an incoming frame. After a disconnect the node waits up to 500 ms before trying again. After each failed attempt it waits 2 to 2.5 seconds. The startup exchange has its own 30-second limit.

A duplicate node ID stops the first startup. On reconnect the node retries while the controller releases the previous connection. A dropped Python `Dataplane` object keeps its node ID until the process exits.

Traffic can continue over existing links. New connections, including max mode connections, can use known addresses. A broken peer link can stay down if the peer restarts at the same address while the controller is unavailable.

The node keeps up to 16,384 outgoing messages, including flow reports awaiting confirmation. It drops the oldest when the queue fills. On reconnect it logs the time offline and the numbers kept and dropped. Metrics keep their original timestamps. A network cut can lose about 30 seconds of metrics that the node wrote before detecting the cut. Queue overflow can lose more.

Restart the nodes after changing the topology or other controller settings. A running node keeps its original settings and refuses a changed startup reply. Also restart the nodes after `--reset-db` or switching databases. See [Restarts and new experiments](/docs/config/controller#restarts-and-new-experiments).

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `controller_addr` | `String` | unset | `--controller-addr` | Required here or on the command line, for example `ws://192.168.1.1:3000`. |
| `invite` | `String` | unset | (not exposed) | Shared secret line for the controller. File only. |
| `controller_connect_timeout_ms` | `u64` | `5000` | (not exposed) | Timeout in milliseconds for each WebSocket connection attempt, including reconnects. Config-file only. |

## Node Identity

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `node_id` | `usize` | `0` | `--node-id` | Unique node number, starting at 1. See below for the default. |
| `n_nodes` | `usize` | `1` | `--n-nodes` | Number of nodes this process starts. A value above 1 selects [namespace mode](#namespace-mode-configuration), which requires Linux. The controller sets the size of the experiment. |
| `node_id_offset` | `usize` | `0` | `--node-id-offset` | Offset added to computed node IDs (for namespace mode). |

The controller does not assign node numbers. A single node with `node_id = 0` subtracts `external_base_addr` from its private IPv4 address. With the defaults, `172.16.8.4` becomes node 1 and `172.16.8.5` becomes node 2. The Docker examples without a `node_id` rely on this. The address must be above the base and in the same subnet under `local_netmask`. This only happens if `private_network_addr` is unset and the node finds the address itself. In every other case the node is left without a number. The controller refuses node 0 and the dataplane exits with that reason, so set `node_id` yourself on any other network.

## Network Interface Configuration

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
| `mtu` | `i32` | `1400`, or `1280` on WireGuard links | `--mtu` | TUN MTU in bytes, from 68 to 65535. The dataplane refuses other values when it reads the configuration. UDP links, and the TUN reader on macOS, carry at most 9000 bytes. With WireGuard links, the node refuses to start with more. |
| `enable_local_interface` | `bool` | `true` | `--enable-local-interface false` | Enable the kernel TUN interface. Disable it when using the Python API. |

For node ID inference before the controller handshake, the file also accepts `external_base_addr` (default `172.16.8.3`) and `local_netmask` (default `255.255.255.0`). The controller supplies both values at startup. The spelling `external_base_address` is invalid.

## Processing Configuration

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `num_tun_queues` | `usize` | `1` | `--num-tun-queues` | Number of TUN queues on Linux. Other platforms use one queue. |
| `num_packet_processors` | `usize` | `0` | `--num-packet-processors` | Number of packet processors (0 = use CPU count). |
| `channel_capacity` | `usize` | `1000` | `--channel-capacity` | Slots per channel between actors. Each slot holds one individual packet or up to eight packets of a [run](/docs/design/dataplane#packet-runs-and-queue-limits). |
| `fanout_pending_capacity` | `usize` | `channel_capacity` | `--fanout-pending-capacity` | Pending packets per child when `channel_backpressure` is enabled. Values below 1 become 1. Larger buffers delay backpressure. |
| `queue_capacity` | `usize` | `1000` | `--queue-capacity` | Base capacity of each scheduler queue in packets. With backpressure off, FIFO with `TailDrop` reserves [256 extra places for small flows](/docs/design/dataplane#packet-runs-and-queue-limits). The channel feeding the scheduler can hold up to eight times as many packets as it has slots when packets travel together. |
| `channel_backpressure` | `bool` | `false` | `--channel-backpressure true` | Wait for space when a packet channel is full. With the default setting, a full channel can drop packets. |

## Transport and Scheduling

The [controller](/docs/config/controller) selects the link protocol and scheduling discipline for all nodes. Each dataplane configures its own queue drop strategy and [QUIC congestion control](/docs/config/transport).

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `quic_congestion_control` | `CongestionControl` | `cubic` | `--quic-congestion-control` | Congestion control for links the node accepts, either `cubic` or `bbr`. The dialing side always uses the library default, CUBIC. |
| `scheduler_drop_strategy` | `DropStrategy` | `TailDrop` | `--scheduler-drop-strategy` | Use `TailDrop` or `Red` in TOML and `tail-drop` or `red` on the command line. The source of a max-mode flow bypasses the scheduler. Its full queue drops the newest packet unless backpressure is enabled. |

## Processing Mode

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `feature` | `Feature` | `sequential` | `--feature` | Processing mode: `sequential` (in-order) or `concurrent` (parallel, may reorder). |

## Runtime-populated Dataplane State

The node rejects the following fields in its configuration file. It also rejects `flow`. Configure flows on the [controller](/docs/config/controller#flow-configuration).

| Field | Runtime source |
|-------|----------------|
| `local_address` | Computed from node identity and controller-provided base network settings. |
| `virtual_base_addr` | Received from controller startup configuration (`base_addr`). |
| `user_space_base_addr` | Received from controller startup configuration. |
| `user_space_address` | Computed from node identity and user-space base network. |
| `operating_mode` | Updated from controller node specifications. |
| `protocol`, `scheduler_type` | Received from the [controller configuration](/docs/config/controller#protocol-settings). |
| `quic` | Holds the node's QUIC key and the certificates signed by the controller. |
| `split_tcp` | Set per node in the [controller configuration](/docs/config/controller#node-specifications). The node rejects `proxy` unless the links use QUIC. |
| `max_server_port` | The controller sends `0` to disable the listeners. With [split TCP](/docs/design/dataplane#split-tcp) enabled, every node accepts QUIC flow streams on this UDP port. Nodes set to `proxy` also accept SOCKS5 on loopback over TCP. |

## TCP Reordering Configuration

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `enforce_tcp_order` | `bool` | `true` | `--enforce-tcp-order false` | Reorder TCP packets by sequence number before delivery. |
| `delay_tolerance` | `u64` | `500` | `--delay-tolerance` | Max microseconds to hold a flow waiting for missing TCP segment. |
| `backlog_tolerance` | `u64` | `0` | `--backlog-tolerance` | Max queued TCP packets before forcing delivery (0 = disabled). |

## User-Space Ports

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `user_space_client_port` | `u16` | `45535` | `--user-space-client-port` | User-space client port. |
| `user_space_server_port` | `u16` | `8888` | `--user-space-server-port` | User-space server port. |

## Metrics

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `metrics_collection_interval` | `u64` | `5` | `--metrics-collection-interval` | Metrics collection interval in seconds. |

## Auto-Configuration (Namespace Mode)

| Field | Type | Default | CLI Flag | Description |
|-------|------|---------|----------|-------------|
| `auto_enable_ip_forward` | `bool` | `false` | `--auto-enable-ip-forward true` | Automatically enable IPv4 forwarding. |
| `auto_add_forward_rules` | `bool` | `false` | `--auto-add-forward-rules true` | Allow forwarding within each bridge and, when available, through the default IPv4 interface. |
| `auto_add_nat` | `bool` | `false` | `--auto-add-nat true` | Add a MASQUERADE rule for the namespace subnet. Requires an IPv4 default route. |

These options change the host network namespace for the duration of the run. They are off by default. Use a dedicated Linux test host. The manager removes the rules it inserted and restores forwarding if it enabled it. Only one run at a time can reserve the forwarding setting. Both rule options require `ip` and `iptables`. Without an IPv4 default route, `auto_add_forward_rules` logs a warning and installs only the rule for traffic within each bridge. If `auto_add_nat` is enabled, startup fails instead.

## Namespace Mode Configuration

With `n_nodes` greater than 1 on Linux, the manager places each node in a network namespace. Each bridge and its node interfaces use a fixed `/22` prefix.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `bridge_name` | `String` | `"isobr0"` | The default selects a unique bridge name for each run. Set another name to reserve it exclusively. Startup fails if the name is in use. |
| `bridge_ip` | `String` | `"172.16.8.1"` | IPv4 address for the bridge. |
| `subnet` | `u8` | `16` | Prefix length for the NAT source network calculated from `bridge_ip`. Used only when `auto_add_nat` is enabled. |
| `interval_between_spawn` | `u64` | `50` | Milliseconds between node creation. |
| `carrier_max_wait_ms` | `u64` | `20000` | Max wait time for veth interface carrier. |
| `carrier_poll_interval_ms` | `u64` | `100` | Poll interval for carrier checks. |
| `child_start_delay_ms` | `u64` | `150` | Delay after spawning child before handshake. |
| `handshake_timeout_ms` | `u64` | `25000` | Timeout for network setup handshake. |

## Lossless Session Configuration

A partial `[lossless_runtime_config]` table inherits defaults for omitted fields, including `default_block_size = 8500`. For controller-managed lossless flows and all lossless Python or namespace transfers, set `queue_records` from 1 to 256 to bound each outgoing stream's queue. See [Lossless Session Configuration](/docs/config/lossless) for the settings that apply to each transport.

Transfer streams bypass packet processors and the scheduler. Changing `num_packet_processors`, `feature`, `channel_backpressure`, `fanout_pending_capacity`, packet queue sizes or drop policy does not change how these streams forward records. [Link rates](/docs/config/controller#link-rate-configuration) still apply to their payload bytes.

## Namespace Integration Tests

The [ns-lossless example](/docs/examples/networking/ns-lossless) generates a TOML-only `[integration_test]` table for the `python-extension` build of `nextmini`. The harness is disabled by default. Use `examples/ns-lossless/generate.py` to keep the controller topology, node roles and trees in sync. Remove `src_port` and `dst_port` from old `[integration_test]` tables. The node rejects either key as unknown.

| Fields | Purpose |
|--------|---------|
| `enabled`, `case_name`, `group_label` | Enable the harness and name the case and multicast group. |
| `source_node_id`, `receiver_ids` | Identify the sender and receivers. The other nodes act as routers. |
| `artifact_dir`, `payload_path`, `synthetic_payload`, `payload_size` | Set the output directory and choose a file or a synthetic payload of the given size in bytes. |
| `group_timeout_ms`, `receive_timeout_ms` | Limit the time spent on group setup and reception, in milliseconds. |
| `block_size` | Set the session block size in bytes. |
| `[[integration_test.trees]]` | Supply a `tree_id` from 0 to 255 and directed `edges` for each tree. The source requires at least one tree. |
