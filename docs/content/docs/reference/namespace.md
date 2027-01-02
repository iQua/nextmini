---
title: "Settings of namespace mode"
description: "The settings for many nodes on one Linux machine, their names and addresses, and the settings of the lossless test."
---

[Namespace mode](/docs/run/namespace-mode) starts many nodes on one Linux machine with one command. This page lists what you can set there, and what the nodes are called.

## Settings

They stand at the top of the [node file](/docs/reference/node), without a section. `n_nodes`, `node_id_offset` and the three `auto_*` settings are also options, for example `--n-nodes 8` or `--auto-add-nat true`.

| Setting | Default | Meaning and limits |
| --- | --- | --- |
| `n_nodes` | `1` | Number of nodes to start. More than 1 means namespace mode. |
| `node_id_offset` | `0` | Added to every number, so the first node is this plus 1. |
| `bridge_name` | `"isobr0"` | With the default, each run gets a name of its own, as [below](#names-and-addresses). Another name is used as it is, and the start fails if it exists. |
| `bridge_ip` | `"172.16.8.1"` | Address of the first bridge. The nodes get the other addresses of the `/22` network around it. |
| `subnet` | `16` | Size of the network around `bridge_ip` to which the NAT rule applies, as a prefix. Used only with `auto_add_nat`. The bridges always have `/22`. |
| `auto_enable_ip_forward` | `false` | Turns on IPv4 forwarding on the host while the nodes run |
| `auto_add_forward_rules` | `false` | Adds `iptables` rules that let traffic through: within each bridge, between the bridges of the run, and between each bridge and the interface of the default IPv4 route |
| `auto_add_nat` | `false` | Adds a `MASQUERADE` rule for addresses beyond the host. Without a default IPv4 route, the start fails. |
| `interval_between_spawn` | `50` | Pause after each node, in milliseconds |
| `child_start_delay_ms` | `150` | Pause between the start of a node's process and the wait for its network, in milliseconds |
| `handshake_timeout_ms` | `25000` | Longest wait until a node has set up its network, in milliseconds, more than 0 |
| `carrier_max_wait_ms` | `20000` | Longest wait until the interface of a node is up, in milliseconds |
| `carrier_poll_interval_ms` | `100` | Time between two looks at the interface, in milliseconds, more than 0 |

All other [settings](/docs/reference/node) of the file hold for every node. The program that starts them, the **supervisor**, sets `node_id`, `private_network_addr` and `public_network_addr` for each node and ignores your values.

The three `auto_*` settings change the network of the host, so they are off at first. Use a test machine. The supervisor removes the rules that it added and turns forwarding off again if it turned it on. Only one run at a time can use `auto_enable_ip_forward`. The two rule settings need the `ip` and `iptables` commands. Without a default IPv4 route, `auto_add_forward_rules` warns and adds only the rules within and between the bridges. For nodes that reach addresses beyond the host, turn on all three.

**On a machine with Docker, turn on `auto_add_forward_rules`.** Docker can make the host drop forwarded packets, and with `net.bridge.bridge-nf-call-iptables = 1` also those within a bridge. The nodes then register, but their links don't come up.

## Match the controller

- **Number of nodes.** The [topology](/docs/reference/controller#topology-configuration) must have as many nodes as you start. If one is missing, the experiment never begins.
- **Node numbers.** Use the numbers from `node_id_offset` + 1 in edges, routes and flows.
- **Links and modes.** The controller sets `protocol`, max mode and split TCP. For [split TCP to a website](/docs/tailscale/split-website), set `split_tcp = "all"` for the entry and keep [forwarding and NAT](/docs/run/namespace-mode#an-internet-exit) on. See [What works](/docs/run/namespace-mode#what-works).
- **Invites.** With `require_invite = true`, put the same [`invite`](/docs/reference/node#controller-connection) line in the node file. All nodes use it.
- **Addresses.** The node numbers must fit `net_mask`. The default has room for 65,535 nodes.

## Names and addresses

| Item | Value |
| --- | --- |
| Node numbers | `node_id_offset` + 1, then one more for each node in the order they start |
| Bridge | `nm<PID>-br0`, with the launcher's PID in hexadecimal |
| Host end of a pair | `nm<PID>-0a` for the first node, then `nm<PID>-1a` and so on. It is attached to the bridge. |
| Node end of a pair | The same name with `b` in place of `a` |
| Addresses | `172.16.8.1` for the bridge, `172.16.8.2` for the first node and so on, with the prefix `/22` |
| TUN address | `10.0.0.0` plus the node number, from the controller's [`base_addr`](/docs/reference/controller#network-address-configuration) |
| Hostname | `nextmini-` and five random characters |

The bridge and the host ends carry the alias `nextmini:<PID>` in decimal. The bridge keeps its MAC address when nodes join or leave. `ip netns list` doesn't show the namespaces. Use `nsenter` with the PID of a node.

A bridge takes 1,020 nodes. For more nodes, the supervisor adds bridges named `nm<PID>-br1`, `nm<PID>-br2` and so on. Each address block starts 1,024 after the previous one, so the second bridge is `172.16.12.1` and its first node is `172.16.12.2`. Traffic between bridges goes through the host, so it needs IPv4 forwarding.

## Settings of the lossless test

The [lossless example](/docs/run/namespace-lossless) uses a test inside the node. It exists only in a `nextmini` that was built with `--features python-extension`, and is off at first. `examples/ns-lossless/generate.py` writes its `[integration_test]` table together with a matching topology, node roles and trees.

| Fields | Purpose |
| --- | --- |
| `enabled`, `case_name`, `group_label` | Turns the test on (`false` at first), and names the case and its multicast group |
| `source_node_id`, `receiver_ids` | The node that sends and the nodes that receive. All others are routers. |
| `artifact_dir`, `payload_path`, `synthetic_payload`, `payload_size` | The folder for the results, and either a file to send or generated data of the given size in bytes. |
| `group_timeout_ms`, `receive_timeout_ms`, `poll_interval_ms` | The longest wait for the group setup (120,000 by default) and for the transfer (600,000), and the time between two checks (200), in milliseconds. |
| `block_size` | Block size of the transfer in bytes. Without it, `default_block_size` from `[lossless_runtime_config]` applies. |
| `[[integration_test.trees]]` | One tree with a `tree_id` from 0 to 255 and its directed `edges`. The source needs at least one tree. |

The test refuses the keys `src_port` and `dst_port` from older files.

