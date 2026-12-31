---
title: "Example configurations"
description: "Collects practical TOML snippets for common Nextmini controller and dataplane setups."
---

## Minimal controller configuration

You can override individual `[db]` fields. If only the hostname differs from the [defaults](/docs/reference/controller#database-configuration), set just `host`. Use a new database for each example to load its configured routes and flows.

```toml
[topology]
type = "full_mesh"
full_mesh_config = { n_nodes = 4 }

[db]
host = "postgres"
```

## Minimal dataplane configuration

Give every node its own number.

```toml
node_id = 1
controller_addr = "ws://192.168.1.1:3000"
private_network_interface = "eth0"
```

## Full controller configuration

```toml
port = 3000
protocol = "tcp"
scheduler_type = "fifo"
flow_transport = "tcp"

[topology]
type = "full_mesh"
full_mesh_config = { n_nodes = 4 }

[routing]
protocol = "shortest_path"

[[link_rates]]
src_node_id = 1
dst_node_id = 2
rate = 100_000_000
bucket_size = 312_000_000

[[flows]]
src_node_id = 1
dst_node_id = 2
flow_spec = { flow_len = { Bytes = 10_000_000 }, flow_rate = 10_000_000 }

[[nodes]]
node_id = 1
operating_mode = "max"

[db]
user = "pgusr"
password = "pgpwrd"
host = "postgres"
database = "nextmini"
port = "5432"
```

## Full dataplane configuration

```toml
controller_addr = "ws://192.168.1.1:3000"
private_network_interface = "eth0"
private_network_name = "cluster-net"

node_id = 1
mtu = 1400

scheduler_drop_strategy = "TailDrop"
feature = "sequential"

num_tun_queues = 1
num_packet_processors = 0
channel_capacity = 1000
queue_capacity = 1000

enforce_tcp_order = true
delay_tolerance = 500
backlog_tolerance = 0

[lossless_runtime_config]
default_block_size = 8500
ready_grace_ms = 15000
session_mode = "plain"
fec_default_symbols_per_block = 32
fec_default_tree_ids = [0]
```
