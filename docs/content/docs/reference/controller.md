---
title: "Settings of the controller"
description: "Every setting in the controller's config.toml: its default, its limits, and the lesson that uses it."
---

The controller reads `config.toml` in the folder where it starts. Many examples keep the file under another name, such as `controller-config.toml`, and mount it there. The file must exist, but every setting has a default.

A mistake stops the controller before it opens the database: invalid TOML, an unknown name, a wrong type or a value out of range. The message names the file, the line and the setting. **Settings without a section must stand at the top of the file, before the first `[section]`.**

Nodes learn their settings when they connect. [What to restart](#restarts-and-new-experiments) depends on what you changed.

## Server settings

| Setting | Default | Meaning and limits |
| --- | --- | --- |
| `port` | `3000` | Port to which the nodes connect, on all addresses |
| `require_invite` | `false` | Only nodes with the right [invite](/docs/run/invites) may join, over TLS 1.3. See [below](#node-invites). |
| `max_server_port` | `8081` | Port of the nodes for [max mode](/docs/links/max-mode) and [split TCP](/docs/links/split-tcp). `0` turns both off, so it is an error with `split_tcp = "all"`. |
| `transfer_port` | `0` (off) | UDP port of the nodes for [lossless transfers beside WireGuard links](/docs/links/wireguard#transfers-travel-beside-the-links). Ignored with other links, where transfers use the port of the links. |

A node opens `max_server_port` only if somebody needs it:

| Links | The port is open | On |
| --- | --- | --- |
| TCP | if a node uses max mode, or a route in this file leads outside the topology. Routes that are only in the database don't count. | TCP, all addresses, on every node |
| QUIC or WireGuard | if a node has `split_tcp = "proxy"` or `"all"` | UDP, all addresses, on every node. In addition TCP on `127.0.0.1` for SOCKS5, on the nodes with `"proxy"`. |

With TCP links, the port asks nobody who they are. With the others, it accepts only nodes of this network. The port must differ from `transfer_port` and from the [ports of the links](/docs/reference/node#network-interface-configuration), with every kind of link. A firewall between neighbors must let UDP through in both directions. A node can't start split TCP flows toward a neighbor whose NAT blocks the port. With `"all"`, the tunnel then carries them.

## Node invites

Without invites, the nodes talk to the controller over plain WebSocket. Anyone who can reach the port can take a free number. Do this only on a network that you trust. [Invites for nodes](/docs/run/invites) shows each step of the other way.

- `controller invite` prints the secret line on standard output and the path of the file `signer.pem` on standard error. It creates this file if it is missing, with every kind of link.
- The first part of the line identifies the certificate of the controller, the second one proves membership. Put the line into [`invite`](/docs/reference/node#controller-connection) in the file of each node, over a private channel.
- All nodes with an invite trust each other. The line isn't tied to a number, and it protects only the connection to the controller. For the links, see [link protection](/docs/reference/transport#quic-certificates).
- The line comes from `signer.pem`. It never expires and survives `--reset-db`. You can't take it back from a single node.

**If the line leaks**, stop everything, delete `signer.pem`, run `controller invite` and give the new line to all nodes. The same helps if you have lost the file and have no private copy of it. A restart alone leaves the nodes with the old line.

## Network address configuration

| Setting | Default | Meaning and limits |
| --- | --- | --- |
| `base_addr` | `10.0.0.0` | Node 1 gets this address plus 1, node 2 plus 2, and so on |
| `net_mask` | `255.255.0.0` | Size of the network. All node numbers must fit into it, and none is larger than 16,777,215. |
| `user_space_base_addr` | `192.168.0.0` | The same for the flows of the controller and for Python |
| `external_base_addr` | `172.16.8.3` | The same for the real addresses in Docker. A node [computes its number](/docs/reference/node#node-identity) before it talks to the controller, with the value in its own file. So if you change it, change it in both. |

[Addresses and names](/docs/network/addresses) explains the three kinds and changes them.

## Multicast configuration

| Setting | Default | Meaning and limits |
| --- | --- | --- |
| `multicast_pool_base` | `239.255.0.0` | The first [group](/docs/traffic/multicast-groups) gets this address |
| `multicast_pool_mask` | `255.255.0.0` | Size of the pool. A group needs one address, and there are at most 32,767 groups. |

## Protocol settings

| Setting | Default | Values and meaning |
| --- | --- | --- |
| `protocol` | `"tcp"` | Kind of all links: `"tcp"`, `"quic"` or `"wireguard"`. See [Choose the links](/docs/links). |
| `wireguard_encryption` | `true` | `false` makes the packets on WireGuard links [readable](/docs/links/wireguard#look-inside-for-an-experiment). **Then anyone on the way can also change and forge them.** Refused with other links. |
| `flow_transport` | `"tcp"` | How the [flows](#flow-configuration) of the controller travel: `"tcp"` or [`"lossless_unicast"`](/docs/traffic/lossless-transfers) |
| `scheduler_type` | `"fifo"` | [Order in the queues](/docs/network/queues#a-queue-for-each-flow): `"fifo"`, or `"wrr"` for a turn for each flow by weight |

WireGuard links need a topology with at most 512 nodes, or `n_nodes`. [Settings of the links](/docs/reference/transport) has all further limits.

**`signer.pem`** is the private key with which the controller signs certificates. It stands beside `config.toml`. The controller needs it for QUIC links, for invites, and for transfers and split TCP beside WireGuard links.

- If it is missing, the controller makes a new one. Running nodes keep their links but can't register again. Renew the invites, if you use them, and restart every node.
- It must be private (mode `0600`). If it is empty, damaged or readable by others, the controller doesn't start.
- Keep it when you replace the container. In Compose, give the controller a volume as its working folder:

```yaml
services:
  controller:
    build: { context: ., dockerfile: controller/Dockerfile }
    command: ["/var/nextmini/controller"]
    working_dir: /state
    volumes:
      - state:/state
      - ./config.toml:/state/config.toml:ro
volumes:
  state:
```

`docker compose down -v` deletes this volume and the file with it.

## Topology configuration

The topology in `[topology]` says which nodes are linked. [Topologies](/docs/network/topologies) draws and runs them. Use a list of links, a ready-made shape, or both.

| Setting | Default | Meaning and limits |
| --- | --- | --- |
| `edges` | `[]` | List of links, for example `[[1, 2], [2, 3]]`. Each link works in both directions. |
| `type` | none | A ready-made shape, from the table below. `topology` is an older name for it. |
| `n_nodes` | counted | Number of nodes that must be ready before the experiment starts. Set it if some nodes have no link. It can't be smaller than the nodes in `edges`, and with a shape it must be exact. |

| `type` | Needs | Nodes |
| --- | --- | --- |
| `"full_mesh"` | `full_mesh_config = { n_nodes = 4 }` | `n_nodes`, at least 1 |
| `"ring"` | `ring_config = { n_nodes = 4 }` | `n_nodes`, at least 1 |
| `"fat_tree"` | `fat_tree_config = { k = 4 }`, `k` even | 5 × k² ÷ 4 switches, here 20. It adds no servers. |
| `"torus"` | `torus_config = { dim = 2, n = 4 }`, `dim` from 1 to 3 | n^dim, here 16 |

A shape without its settings, or with those of another shape, stops the controller.

**The experiment starts when all these nodes are ready.** Without a topology, the controller doesn't know the number. It warns in its log, and no flow ever starts.

## Routing configuration

| Setting | Default | Meaning |
| --- | --- | --- |
| `protocol` in `[routing]` | none | `"shortest_path"` gives each pair of nodes a shortest path in each direction. Without it, only the routes from `[[routes]]` exist. |

Pairs without a connection get no route. If several paths are equally short, the same topology always gives the same one, but nothing says which. Write a route yourself if it matters.

## Custom routes

Each `[[routes]]` is one path. [Routes and several paths](/docs/network/routes) explains how a source chooses between them.

```toml
[[routes]]
route = [1, 2, 3, 4]                       # one way

[[routes]]
route = [[1, 2], [2, 4], [1, 3], [3, 4]]   # links that branch and meet again
```

A route needs exactly one node where it starts and one where it ends. The controller refuses others. For several receivers, use one route for each or a [multicast group](/docs/traffic/multicast-groups).

## Link rate configuration

Each `[[link_rates]]` slows down one direction of a link. [Slow links](/docs/network/link-rates) measures it.

| Setting | Meaning and limits |
| --- | --- |
| `src_node_id`, `dst_node_id` | The link, and its direction |
| `rate` | Bytes per second, more than 0 |
| `bucket_size` | Bytes that may leave at once after a pause. A packet that is larger than this, plus 5 milliseconds of the rate, is dropped. |

```toml
[[link_rates]]
src_node_id = 1
dst_node_id = 2
rate = 100_000_000         # 100 MB per second
bucket_size = 312_000_000
```

- All four are required.
- A node that waits often sleeps a few milliseconds too long. So the bucket holds 5 milliseconds of the rate on top, here 500,000 bytes.
- **Packets and lossless transfers have a bucket each.** Together they can use twice the rate, here 200 MB per second.
- A rate has no effect on connections in max mode and on split TCP.

## Flow configuration

Each `[[flows]]` is one flow that the controller starts when all nodes are ready. [Flows of the controller](/docs/traffic/flows) shows them at work.

```toml
[[flows]]
src_node_id = 1
dst_node_id = 2
flow_spec = { flow_len = { Bytes = 10_000_000 }, flow_rate = 10_000_000, flow_weight = 1 }
```

### FlowSpec fields

| Field | Default | Meaning and limits |
| --- | --- | --- |
| `flow_len` | required | `{ Bytes = 10_000_000 }` or `{ Duration = 5.0 }`, in seconds |
| `flow_rate` | none | Highest speed in bytes per second. Required for a lossless flow with a duration. |
| `flow_weight` | 1 | Share of the flow with [`scheduler_type = "wrr"`](/docs/traffic/weighted-flows). Lossless flows ignore it, and the controller warns once if their weights differ. |

`flow_transport` holds for all flows. To compare the two, run two experiments. The controller assigns numbers and routes, so `controller_id`, `route_id` and `transport` aren't allowed here. To fix the path of a flow, use the table [`flow_routes`](/docs/reference/database#flow_routes).

| | `"tcp"` | `"lossless_unicast"` |
| --- | --- | --- |
| Links | All | TCP and QUIC. WireGuard needs `transfer_port`, or the controller doesn't start. |
| At the same time | 256 flows for each receiving node. Further ones wait and try again, and the node warns. | With TCP links, no such limit. With QUIC and WireGuard, about 512 transfers over the same link. A further one waits for 10 seconds and then fails. |
| Finished when | the receiver has confirmed all data | the receiver has confirmed all data |
| After a failure | `is_finished` stays `f`, and `finish_time` is empty | The same |
| `flow_rate` | | The flow may send 50 milliseconds of it at once, or one block if that is more. A block is at most 100 milliseconds of it. |

## Node specifications

Each `[[nodes]]` changes one node.

| Setting | Default | Meaning and limits |
| --- | --- | --- |
| `node_id` | required | The node |
| `operating_mode` | `"normal"` | `"max"` gives each flow that starts here [a TCP connection of its own](/docs/links/max-mode). Only with TCP links. |
| `split_tcp` | `"off"` | `"proxy"` offers programs on this node a [SOCKS5 proxy](/docs/links/split-tcp) at `127.0.0.1`, on `max_server_port`. Only with QUIC or WireGuard links. |
| | | `"all"` splits [every TCP connection](/docs/links/split-tcp#without-a-proxy) that programs on this node open to another node, without a proxy. At the entry it also splits [TCP from Tailscale clients through a different exit](/docs/tailscale/split-website). Servers on this node see the address of the client. Needs Linux, a TUN interface and `num_tun_queues = 1`, or the node doesn't start. |

Relays and receivers can keep the defaults. The proxy takes the address of a node such as `10.0.0.4` and a TCP port. It refuses names and IPv6 addresses, and every program on the machine can use it without a password.

## Tailscale clients

The section `[tailnet]` turns on a second listener, for [Tailscale clients](/docs/tailscale). Without the section, it is off.

| Setting | Default | Meaning and limits |
| --- | --- | --- |
| `listen` | required | Address and port of this listener |
| `server_url` | required | The address that clients use. It must be `https://`, except for localhost and private addresses. |
| `key_file` | required | Secret key of the server. It is created if it is missing. |
| `tls_cert`, `tls_key` | none | Certificate and key for HTTPS, both or neither |
| `relays` | none | JSON file with your [own relays](/docs/tailscale/own-machines#from-anywhere), at most 1 MiB. The entry uses the region with the lowest number. |
| `policy` | none | JSON file with [access rules](/docs/tailscale/access-rules) |
| `login` | `"off"` | `"operator"` lets people ask to join with [a link](/docs/tailscale/join#a-link-in-place-of-a-key). Needs HTTPS. |
| `node_key_days` | none | Days until [the key of a machine expires](/docs/tailscale/leave#keys-that-end), 1 to 3650 |
| `entry` | none | The node through which machines [reach the nodes](/docs/tailscale/reach-nodes) and the [Internet](#internet-access). Set exactly one of `entry_user` and `policy`. |
| `entry_user` | none | The user whose machines reach all nodes and may use every destination on the exit list. With `policy`, [rules](/docs/tailscale/node-rules) decide instead. |
| `entry_port` | the port of the links | UDP port of the entry for clients. [Required with QUIC links](/docs/tailscale/reach-nodes#other-kinds-of-links), refused with WireGuard links. |
| `resolver` | none | IPv4 address of the DNS server the entry asks for ordinary names while the exit is on. Required with exits and refused without them. The list must cover it. |

Without an entry, clients reach only each other.

### Internet access

To [use the Internet through your network](/docs/tailscale/internet), put `resolver` in `[tailnet]` after the settings for the entry. Add one or more exits. The app always selects the entry. The entry chooses an exit for each new connection [by name](/docs/tailscale/choose-exit-by-name) or [by IPv4 address](/docs/tailscale/choose-exit).

```toml
resolver = "9.9.9.9"

[[tailnet.exits]]
node = 4
to = ["internet"]

[[tailnet.exits]]
node = 5
to = ["youtube.com", "googlevideo.com", "203.0.113.0/24", "10.20.0.0/16"]

[[tailnet.exits]]
node = 6
to = ["internet"]
```

Node 5 gets both ranges and the public addresses the laptop looks up under `youtube.com` and `googlevideo.com`. Node 4 gets other public addresses. If node 4 goes away, node 6 takes its place for new connections. Node 5 has no substitute.

- `node` must belong to the [topology](#topology-configuration). The entry and all exits must run in normal mode. The entry can itself be an exit, even with `n_nodes = 1`. Two different nodes need routes in both directions.
- `to` lists one or more destinations. Use a name, `"internet"`, a single IPv4 address or a range with its first address and prefix length. For example, `"203.0.113.8"` means `"203.0.113.8/32"` and `"203.0.113.0/24"` covers 256 addresses.
- A name has at least two parts separated by dots. Use 1 to 63 ASCII letters, digits or hyphens per part, up to 253 characters in all. Write other letters in their `xn--` form. The last part must contain something besides digits. Case and a final dot make no difference.
- `example.org` covers itself and `www.example.org`. It leaves out `myexample.org`. For a public address, the longest matching name comes first, then the smallest matching range and finally `"internet"`. Private addresses use ranges alone. For the **same** destination, the first connected node in file order that allows forwarding wins. The controller copies the list when it creates the [`exits` table](/docs/reference/database#exits), including on an upgrade. From then on the table decides the order.
- `"internet"` leaves out private addresses. A range that touches `10.0.0.0/8`, `172.16.0.0/12` or `192.168.0.0/16` must fit entirely within one of them. Addresses reserved for examples, such as `203.0.113.2`, count as public.
- No destination may include [Nextmini's three networks](#network-address-configuration), `0.0.0.0/8`, `100.64.0.0/10`, `127.0.0.0/8`, Azure's `168.63.129.16`, `169.254.0.0/16`, `192.0.0.0/24` or `224.0.0.0/3`. The entry excludes them from `"internet"` too.
- Cover `resolver` with an address, a range or `"internet"`. A private resolver needs a matching private range. The controller warns if you later remove coverage in the table.

#### How the entry uses DNS

Leave DNS on in the app. While the exit is on, the app sends ordinary questions to the entry. With exits in the list, the entry reserves port 53 on its own address for these questions, so a DNS server you run on that node needs another address or port. The entry always returns an empty `NOERROR` reply for IPv6 address (AAAA) questions. It does the same for HTTPS (type 65) questions only when the list includes names. Otherwise it forwards them to `resolver`.

The entry forwards other questions to `resolver` through the exit for the name. Unlisted names use the exit for the resolver's address. If the resolver is private, all forwarded questions go through its range. A name whose exits are all unavailable gets `SERVFAIL` at once.

The entry remembers each public IPv4 address in the answer under the name the laptop asked for, even across aliases. The last name asked for on that laptop wins, including an unlisted name. The entry keeps up to 65,536 addresses across all laptops, oldest forgotten first. Each lasts for the answer's lifetime or five minutes, whichever is longer. Until the entry sees a lookup, the address ranges apply.

A cut-off UDP answer can still teach the entry addresses. The entry passes DNS over TCP through the resolver's own exit without reading the answers. With only address ranges in the list, a lookup can start over TCP.

With names in the list, the entry accepts a new DNS connection over TCP only within five seconds of a cut-off UDP answer to that laptop. Otherwise it sends a reset to keep the next connection from silently bypassing the name rule. Outside that window, `dig +tcp` through the app still works for ordinary questions because the app also asks over UDP, but answers too long for UDP stay cut off and the entry refuses `dig +tcp` sent directly to its address. If a UDP packet is lost, the program has to ask again. The entry leaves direct queries to other DNS servers alone.

#### When the choice changes

The entry remembers the client and destination addresses, the protocol and both ports. A TCP SYN without ACK starts a new connection. When the entry tries to split it, another SYN with the same addresses, ports and sequence number is a retry and keeps the same exit. For ping the entry uses the identifier. For both UDP and ping, the entry forgets the choice after two minutes without a packet in either direction. Fragments without ports follow the current choice.

A change of priority leaves an open connection on its original exit. Only that exit may answer. The entry remembers up to 65,536 connections. It forgets the oldest first and chooses again when the client next sends a packet for a forgotten connection. Taking away a private range at an exit also stops existing traffic there.

When an exit disconnects, the controller sends the entry a new choice. A silent connection to the controller expires after 30 seconds. After a [controller restart](/docs/tailscale/restarts) or a lost connection to the controller, the entry keeps its previous list until all nodes in the `exits` table are connected or 10 seconds have passed since the entry registered again.

Without a matching exit, the entry resets new TCP connections immediately and drops other packets. A split connection is reset when its exit disappears. An existing connection in the tunnel stays with its missing exit. If that exit returns before the client sends again, the connection can continue. Otherwise the next TCP packet from the client gets a reset.

#### Split TCP through an exit

With `split_tcp = "all"` at the entry, the same names, ranges and grants apply. The entry tries to [split TCP](/docs/tailscale/split-website) only for a connection through a different exit. Connections to nodes and lookups at the entry's port 53 stay in the tunnel. The exit and relays can leave `split_tcp` off. Neighbors need to reach one another on UDP port [`max_server_port`](#protocol-settings).

**Trust every node to use the exit.** The controller lets other nodes with `allow_exit = true` accept website streams while the entry is connected, has a resolver and uses `"all"`. A node can present a stream in the name of the entry and a client. Relays can read and change the bytes even with encrypted WireGuard links. HTTPS still protects the contents of a page.

#### Who can use an exit

- Set [`allow_exit = true`](/docs/reference/node#forwarding-for-tailscale-clients) on each exit. This lets the controller send clients to public addresses and assign private ranges on that machine. The controller warns once about a listed node that registers without consent and skips it.
- With `policy`, grant `autogroup:internet` for public addresses. Give [private ranges](/docs/tailscale/node-rules#private-ranges) their own grants. `"*"` grants neither. Use user names or `autogroup:member` in `src`.
- Any exit grant lets the client ask the entry for names. This includes a grant for a private range alone. No separate grant for port 53 is needed.
- To restrict ports, use a grant at the entry. The exit puts its rule above your own forwarding rules, so those rules don't limit the connections clients open on the Internet.
- Other machines see the exit's address. A firewall that opens a port to that address also admits every client whose grant allows the port. This applies to the controller's `port` and the link ports of other nodes with public addresses. Set [`require_invite = true`](#node-invites) before the first section of the controller's file and use [QUIC or encrypted WireGuard](#protocol-settings).
- Reserve TCP links and WireGuard links with `wireguard_encryption = false` for networks where only your own machines can reach the link ports of any node. These links don't check who sends, and each node forwards packets along their path. Anyone who reaches such a port can send packets to the Internet from the exit's address. A modified node can also make packets look like replies from a website. QUIC checks each neighbor but still requires trust in every node in the network.
- The exit protects only addresses in its own network namespace. In a container or in [namespace mode](/docs/run/namespace-mode#an-internet-exit), clients can also reach the host at a public address or an address in an allowed private range. Set the host firewall to refuse connections from the container network or the bridge to private services.

## Database configuration

| Setting in `[db]` | Default | Meaning |
| --- | --- | --- |
| `host` | `"172.16.8.2"` | Machine of PostgreSQL. In the Docker examples, it is `"postgres"`. |
| `port` | `5432` | A number, or a number in quotes |
| `user` | `"pgusr"` | |
| `password` | `"pgpwrd"` | |
| `database` | `"nextmini"` | |

Set only what differs. The [tables](/docs/reference/database) have a page of their own. The controller opens 50 connections at its start and up to 100 later.

The log shows each report about a flow at `INFO`, and a report that can't be stored at `ERROR`. It doesn't mention stored metrics.

### Restarts and new experiments

**The controller keeps an experiment.** It takes the routes and flows from the file only if the tables `routes` and `flows` are both empty. Otherwise it continues with the stored ones and warns about this once. The [`exits` table](/docs/reference/database#exits) keeps even an empty list. The controller still reads the links, the number of nodes and the other Tailscale settings from the file. [Why the old results are still there](/docs/run/results#why-the-old-results-are-still-there) shows it.

| You want to | Do this |
| --- | --- |
| continue after a crash or a pause | Start the controller again with the same file and database. |
| change which exit serves a destination | Edit the [`exits` table](/docs/reference/database#exits) while the network runs. |
| change the resolver or access rules | Restart the controller. Restart a node if you changed its `allow_exit`. |
| change the topology, the entry or another startup setting | Restart the controller and all nodes. |
| start a new experiment | Stop all nodes. Use an empty database or run `controller --reset-db` once. Start the nodes again. |
| install another version | Update the controller and all nodes together. |

When a node comes back, it gets its neighbors, rates, routes, groups and unfinished flows again. A node that kept running doesn't start a flow twice. A node that was restarted begins its unfinished flows from the start. If the answer of the controller differs from the first one, a running node logs the difference, keeps its settings and tries again. But it can't notice every change, for example one in the list of links. So restart the nodes yourself.

**Why stop the nodes before a reset?** The numbers of flows begin at 1 again. A node that kept running would take a new flow for an old one and skip it. It could also send results of the old experiment.

`--reset-db` deletes all tables of the controller, also the Tailscale machines and keys, even if `[tailnet]` is off. The file with the server key stays. Use it only on a database that you can lose, and never in a service that restarts by itself. The variable [`CONTROLLER_RESET_DB`](/docs/reference/environment) does the same.

When the nodes lose the controller, they can lose about 30 seconds of metrics, and more if their [queue for reports](/docs/reference/node#controller-connection) is full.

At its start, the controller changes the columns `metrics.bytes` and `flows.flow_rate` of an old database from `INTEGER` to `BIGINT`. With large tables, this takes time and disk space.
