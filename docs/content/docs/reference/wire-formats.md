---
title: "Formats on the wire"
description: "Byte by byte: the hello of a link, the records, the 28-byte header, the openings of streams, path numbers, and the messages between controller and nodes."
---

You look at a capture, or you write a program that reads a stream of Nextmini. Which byte means what? [The way of a packet](/docs/how-it-works/packet) explains the ideas, this page has the bytes. Offsets start at zero. All numbers are in network byte order, the most significant byte first.

A release of Nextmini speaks only its own formats. Upgrade the controller and all nodes together.

## Path numbers

A header names a path by its number. A path starts at one node, and every node on it knows the next hops.

| Path | Number | Limits |
| --- | --- | --- |
| Route | its `route_id` in the [database](/docs/reference/database#routes) | 1 to 8,388,607. The controller logs and skips others. |
| Tree of a group | 8,388,608 + `group_id` × 256 + `tree_id` | Groups 1 to 32,767, trees 0 to 255 |

For example, tree 2 of group 1 has the number 8,388,608 + 256 + 2 = 8,388,866.

- A path has at most 255 hops. Node numbers go up to 16,777,215, because they have three bytes.
- `UPDATE` of a route keeps its number. Deleting and inserting uses a new one. A full mesh of 100 nodes needs 9,900 numbers each time, so about 847 such installations fit. Don't reuse numbers while nodes are running.
- A tree keeps its number when its edges change.

## The header

28 bytes say where a packet goes. They have the format of Geneve (RFC 8926) with one critical option.

| Bytes | Value |
| --- | --- |
| 0–1 | `05 40` |
| 2–3 | Kind |
| 4–6 | Path number |
| 7 | Zero |
| 8–11 | `FF 4E 81 04` |
| 12 | Hops left, 255 at the source |
| 13–15 | Source node |
| 16 | Zero |
| 17–19 | Destination node, or the group |
| 20–27 | Label of the flow |

| Kind | What follows |
| --- | --- |
| `0x0800` | An IPv4 packet of 20 to 65,535 bytes |
| `0x88B6` | A control record. Its first byte is the form. |
| `0x7A12` | A [WireGuard message](#wireguard-messages) for a node behind a relay |
| `0x88B5` | Lossless packets of older versions. Readers count and skip them. |

**The label** of an IPv4 packet is a 64-bit hash of its flow. In the opening of a lossless transfer it is the transfer number, and on encrypted WireGuard data it is [something else](#wireguard-messages).

**The hops** go down by one at each relay. A relay forwards only if at least two are left. Local delivery still works with one or zero.

For [Internet traffic](/docs/tailscale/internet) the header names the entry and the exit. Inside, the IPv4 packet carries the client's address in Nextmini and the address of the site. Answers travel with both pairs reversed. If the entry is the exit, no link is needed.

## Link hello

A TCP or QUIC link between two neighbors begins with eight bytes in each direction.

| Bytes | Value |
| --- | --- |
| 0 | `07` |
| 1 | Version `03` |
| 2–4 | Zero |
| 5–7 | Number of the sending node |

- The listener answers as soon as it has all eight bytes, even if it then refuses the version.
- The dialer may send records at once. It reads the answer before it accepts records.
- A wrong version or node number closes the link. The log says `Run the same Nextmini release on both sides`.
- After five seconds without a complete answer, the dialer warns and keeps waiting.
- QUIC compares the number with the certificate of the other side. TCP trusts it, so keep its ports on a trusted network.

Two neighbors have one link. The packets of all trees share it with all other packets.

## Link records

On a TCP or QUIC link, each packet is a record. It starts with a length of four bytes. The highest bit says whether the header is the same as before.

| Highest bit | After the length | Value of the other 31 bits |
| --- | --- | --- |
| 0 | The header and the packet | 29 to 65,563 |
| 1 | Only the packet, with the header of the record before | The length of the packet |

- The first record in each direction of a stream must have a header. Otherwise the reader closes the link, as it does for a length out of range.
- The writer sends the next header only when a field changes, also across separate writes. A skipped record and a probe set the header for the next record too.
- A zero path on a packet, or a wrong constant in the header, closes the link. Unknown kinds and forms of 1 to 65,535 bytes are counted and skipped.
- A writer counts and drops a packet that has no header.
- Queues, rates and the table `metrics` count the packet without length and header.

[Probes](/docs/run/measure-a-link) are control records of form 1 with path zero. Only TCP links take them.

## WireGuard messages

WireGuard links have no hello and no records. Each UDP datagram is one message.

| Destination | Datagram |
| --- | --- |
| A neighbor | The bare WireGuard message |
| A node behind a relay | The header with kind `0x7A12`, then the same message |
| Any node, [without encryption](/docs/reference/transport#wireguard-links-without-encryption) | The header with kind `0x0800`, then the IPv4 packet |

Handshakes to a node behind a relay travel the same way, so a relay needs paths in both directions. The label is zero on handshakes and keepalives. On encrypted data it is the first half of a BLAKE2s tag over the flow, with a random key that never leaves the source.

## Openings of streams

A connection in [max mode](/docs/links/max-mode), a stream of [split TCP](/docs/links/split-tcp) and a [lossless transfer](/docs/how-it-works/lossless) start with the same 42 bytes.

| Bytes | Value |
| --- | --- |
| 0 | `06` |
| 1–28 | The header with kind `0x88B6` and a path that isn't zero |
| 29 | Form |
| 30–33, 34–37 | Source and destination IPv4 address |
| 38–39, 40–41 | Source and destination port |

| Form | Carries | Answer |
| --- | --- | --- |
| 2 | One TCP byte stream | One byte before all data, as below. Then plain bytes in both directions. |
| 3 | IPv4 packets of a flow in max mode, each behind a length of four bytes | None |
| 4 | A [lossless transfer](#lossless-transfer-streams) | See below |

| Answer to form 2 | Meaning |
| --- | --- |
| `00` | Connected |
| `01` | Failed |
| `02` | Denied |
| `03` | No free stream to a neighbor. Only for a split connection through an exit. |
| `04` | Unreachable |
| `05` | Refused |

The source chooses the path and sets 255 hops. A relay checks the path and its two ends, takes one hop away and copies the rest. The last node checks the addresses against the path. Replies use the same connection, also without a route back.

For [split TCP to a website](/docs/tailscale/split-website), the path runs from the entry to the exit. Bytes 30–41 name the laptop and the website, with their original TCP ports. The exit checks the source node, the client address, `allow_exit`, `SetExits` and the [destination](/docs/reference/node#forwarding-for-tailscale-clients). Answer `03` sends the connection through the tunnel immediately. Answers `02` and `05` give the laptop a reset.

## Lossless transfer streams

A transfer opens one stream for each tree on each hop. It uses the port of the links, or [`transfer_port`](/docs/reference/transport#transfers-and-split-tcp-beside-wireguard) beside WireGuard links. The ports of max mode and split TCP refuse form 4. There is no link hello.

**The opening** has 66 bytes.

| Bytes | Value |
| --- | --- |
| 0–29 | As above, with form `04`. The label is a fresh transfer number. |
| 30–33, 34–37 | Source and destination in the user-space network. For a group, its address. |
| 38–41 | Zero |
| 42–49 | Key under which the receiver has registered |
| 50–57 | Bytes of the whole transfer |
| 58–61 | Block size in bytes |
| 62–63 | Symbols per block. 1 means not coded, and 65,535 means coded with one symbol. |
| 64–65 | Number of trees |

**A record downstream** has 12 bytes in front of its data.

| Bytes | Value |
| --- | --- |
| 0–3 | Block number, from zero |
| 4–7 | Symbol number, 0 if not coded |
| 8–11 | Length of the data |

Two records are special. Their block number is `0xFFFFFFFF`:

- With symbol 0, the data lists the receivers on this branch: 1 to 1,024 node numbers of four bytes, in ascending order. A group or coded stream starts with it.
- With another symbol number and length 0, it ends a round of coded data. The symbol number is the round.

**An answer upstream** has 13 bytes: the kind, a node number of four bytes and a value of eight.

| Kind | Node | Value |
| --- | --- | --- |
| 1 `Here` | The next node | All bytes that it has read so far |
| 2 `Ready` | A receiver | 0 |
| 3 `Missing` | A receiver | The round and a count of four bytes each. Then that many pairs of a block number and the symbols that it still needs, four bytes each, at most 65,536. |
| 4 `Done` | A receiver | 0 |
| 5 `Lost` | A receiver | 0 |

Each node trusts the next one to report its receivers correctly. The key is easy to guess, and TCP doesn't check who is there. Use trusted networks for TCP.

## Flow numbers in the database

`flow_id` in [`metrics` and `app_flows`](/docs/reference/database#metrics) has 16 bytes.

| Traffic | Bytes 0–3 | Bytes 4–7 | Bytes 8–15 |
| --- | --- | --- | --- |
| Packets | Source address | Destination address | Source port, destination port, then four zero bytes |
| Lossless transfers | Source address | Destination address | Transfer number |

For a transfer, the addresses are those of the user-space network, even if the sender used others, and all hops report the same number. The IP fragments of two addresses are one flow without ports.

For Internet traffic, the source of a path records the site's address in `metrics`. A [relay on encrypted WireGuard links](/docs/reference/transport#what-a-relay-sees) sees only the two nodes. In `app_flows`, `flow_id` keeps the site's address and the node numbers are those of the entry and the exit.

## Messages between controller and nodes

Each node has one WebSocket connection to the controller. Each binary frame is one message in MessagePack. Structures are encoded as arrays, so the order of the fields counts. `messages/src/lib.rs` defines all of them.

**From a node:**

| Message | Meaning |
| --- | --- |
| `StartUp` | The first message. Private network name, private and public addresses, node number, public TLS key and proof of the [invite](/docs/run/invites). The node may append its public WireGuard key, `reads_refusals` for `GroupRefused` and `allow_exit`, in that order without gaps. It omits false flags. |
| `NodeTopologyReady` | The node has its routes, and its links are open. |
| `Metrics` | Bytes given to each neighbor |
| `UserFlowStart`, `FlowFinished` | Start and end of a flow |
| `AppFlowStart`, `RouteAssigned` | A TCP connection of a program has started, and the route that it took. |
| `CreateGroup`, `JoinGroup`, `LeaveGroup` | Calls of a Python program about a group |
| `SetGroupRoutes`, `SetGroupRoutesMulti` | One tree or several trees of a group. Only its source may send them. |
| `ProbeLinkResult` | The speed that the receiver of a probe has measured |

**From the controller:**

| Message | Meaning |
| --- | --- |
| `StartUp` | The answer. Node number, network mask, three base addresses, [`max_server_port`](/docs/reference/controller#server-settings), kind of links, scheduler, settings of this node and QUIC certificates. The controller may append `transfer_port`, `wireguard_encryption`, `entry` and `entry_port`, in that order without gaps. |
| `AddNode`, `AddNodeAddress` | A neighbor to dial, or the address of a node that needn't be dialed now. Both can carry its WireGuard key. |
| `InstallRoutes` | All routes that this node needs. An empty list removes them. |
| `SetLinkRate` | The rate of one outgoing link |
| `AddFlows` | Flows that start or end here |
| `TopologyReady` | All expected nodes are ready. |
| `GroupCreated`, `GroupRefused` | The answer to a call about a group |
| `InstallGroupDirectory`, `InstallGroupRoutes` | The addresses of all groups, and the trees of one |
| `SetExits` | The current destinations and available nodes for the [entry](/docs/tailscale/reach-nodes), and the private ranges assigned to the receiving exit. |
| `SetRelay` | Only to the entry, with `relays`. The servers of [the relay](/docs/tailscale/reach-nodes#what-you-should-know), each with its name, address, port and certificate pin. |
| `SetClients` | Only to the entry. All Tailscale clients that it lets in, followed by `access` if the controller uses `policy`. |
| `ProbeLink` | Measure the link to a neighbor. |

The first frame must be a `StartUp` of at most 4,096 bytes and arrive within 30 seconds. If the controller refuses a node, it closes the connection with the reason.

`SetExits` carries a complete list. It can arrive independently of `SetClients`, on joining or when the list changes. The entry keeps its previous choices until the controller sends a replacement. In compact MessagePack, `exits` is `[choices, connected, private, dns, split_tcp]`. The encoder omits trailing defaults, first `false` for `split_tcp`, then `nil` for `dns` and then an empty `private`. A list without `dns` has no resolver or names.

- `choices` lists `[destination, node]` pairs in decreasing prefix length. A destination is `[network, mask]`, each an array of four IPv4 octets. Two all-zero addresses mean `internet`. A `nil` node means the destination is unavailable and prevents a match on a wider range.
- `connected` lists the numbers of connected nodes with `allow_exit` in ascending order. A node can still carry old connections after its row disappears.
- `private` lists the private destinations this node may forward, including those for which it is a substitute. A separate exit gets empty `choices` and `connected`.
- Only the entry gets `dns`, a pair `[resolver, names]`. The resolver is an array of four IPv4 octets. Each item in `names` is `[name, node]`, longest names first, lower case without the final dot. A `nil` node prevents fallback to a shorter name or a range.
- `split_tcp` lets this exit open connections to websites for the entry. Only exits other than the entry receive `true`, with `[]` for an empty `private` and `nil` for `dns`. Missing means `false`.

Without `access` in `SetClients`, all listed clients may reach all nodes and use all configured destinations. Otherwise each group is `[clients, nodes, internet, private]`. The first two fields list the client numbers and their node grants. Each node grant is `[first node, last node, services]`. Each service is `[IP protocol, first port, last port]`.

`internet` lists services on public addresses. `private` lists `[destination, services]` pairs. Empty trailing fields are omitted. A group with private access alone has an empty `internet` array before `private`. A missing grant gives no access.

## What the controller sends to the app

For users who may use any public or private destination through an exit, the controller puts the entry's `Addresses` plus `0.0.0.0/0` and `::/0` in its `AllowedIPs`. Only these users get the entry's own IPv4 address in `DNSConfig.FallbackResolvers`. The app uses it while the exit is selected.

For UDP questions sent to the entry's own IPv4 address on port 53, the entry replaces that address with the [configured resolver's address](/docs/reference/controller#how-the-entry-uses-dns). It caps the EDNS UDP payload size at 1,232 bytes. It matches each answer by client, port and DNS ID, checks the exit, name and question type, and restores the entry's address. It reads A records only in the answer section. TCP retries after truncation go through the resolver's exit without inspection.

The app needs a Tailscale address to select a peer. If the entry's IPv4 address falls outside `100.64.0.0/10` or in the reserved `100.115.92.0/23`, the controller also gives it `fd7a:115c:a1e0::1/128` for selection. The entry's name still gives its IPv4 address.

The app needs both routes to offer the exit. The entry forwards only IPv4. An IPv6 TCP SYN gets a reset unless it has extension headers. The entry drops all other IPv6 packets.
