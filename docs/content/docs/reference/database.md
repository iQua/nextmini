---
title: "Tables in the database"
description: "Every table of the controller: what a row is, who writes it, and what happens when you change it."
---

The controller keeps an experiment in PostgreSQL: its routes, exits, flows and results. [Read the results](/docs/run/results) shows how to ask questions. This page lists the tables. [`[db]`](/docs/reference/controller#database-configuration) says where the database is.

| You want to know | Table |
| --- | --- |
| when a flow of the controller started and ended | [`flows`](#flows) |
| how many bytes crossed a link | [`metrics`](#metrics) |
| which TCP connections your programs opened | [`app_flows`](#app_flows) |
| which paths exist | [`routes`](#routes) |
| which exits can serve each destination | [`exits`](#exits) |
| how fast a link is | [`probe_requests` and `probe_results`](#probe_requests-and-probe_results) |

Three rules hold for all of them:

- **Time.** Columns that end in `_time` or `_at` and have the type `bigint` are milliseconds since 1970, except for `time_read`, `created_at` of the probes and the tables of Tailscale, which are `timestamptz`.
- **Changes count at once.** The controller listens to PostgreSQL. A new row in `flows` starts a flow, and a change in `routes` reaches all nodes. The sections below say what each change does.
- **Rows stay.** A restart of the controller keeps them. Only `controller --reset-db` [removes them](/docs/reference/controller#restarts-and-new-experiments). If the connection to PostgreSQL breaks, the controller opens it again and reads both `routes` and `exits` again. Other changes made meanwhile are lost.

## nodes

One row for each node that has registered. The controller writes it when a node connects.

| Column | Type | Meaning |
| --- | --- | --- |
| `id` | `integer` | Number of the node |
| `private_network_name` | `text` | The network that it shares with others, or empty |
| `private_network_addr`, `public_network_addr` | `text` | Its addresses |

A row doesn't say that the node is connected now.

## routes

One row for each path. The controller fills it at the first start from `[[routes]]` and `[routing]`.

| Column | Type | Meaning |
| --- | --- | --- |
| `route_id` | `integer` | The [number of the path](/docs/reference/wire-formats#path-numbers), counted up from 1 |
| `src_node_id`, `dst_node_id` | `integer` | First and last node |
| `edges` | `jsonb` | The links as pairs, for example `[[1, 2], [2, 4]]` |

**If you insert, change or delete a row**, the controller reads the whole table again and sends each node its routes. [Change routes while the network runs](/docs/network/routes#change-routes-while-the-network-runs) shows it.

## exits

One row for each combination of exit and destination. When it creates this table, the controller writes a row for each item in [`to`](/docs/reference/controller#internet-access). This includes an upgrade from a version without the table, even if `routes` already exists. All three columns are required.

| Column | Type | Meaning |
| --- | --- | --- |
| `node_id` | `integer` | Node in the topology that may forward the packets |
| `destination` | `text` | A [name](/docs/tailscale/choose-exit-by-name), `internet`, an IPv4 address or a range such as `203.0.113.128/25` |
| `priority` | `integer` | Position of the `[[tailnet.exits]]` section in the file, starting at 1 |

On `INSERT` or a change of `destination`, the table stores names in lower case and removes the final dot. For example, `Example.ORG.` becomes `example.org`. To move it, run `UPDATE exits SET node_id = 5 WHERE destination = 'example.org';`. New connections use the change even if the laptop already looked up the name.

For public addresses, the longest matching name wins before any address range. Then the smallest matching range wins before `internet`. Private addresses use ranges alone. For the same destination, the controller chooses the available node with the smallest `priority`, then the smallest `node_id`. A node must be connected and have [`allow_exit = true`](/docs/reference/node#forwarding-for-tailscale-clients).

**An existing `exits` table wins even when empty.** On startup with exits in the file, the controller warns once that “Configured exits were not applied”. For example, to add node 4 as your first exit without disturbing any registered machines, run this in the controller's database.

```sql
INSERT INTO exits (node_id, destination, priority) VALUES (4, 'internet', 1);
```

The controller still checks the file at startup. Keep the entry, resolver and list in it. Private grants must fit within that list. The table determines which nodes actually get the private ranges.

[Insert, update or delete rows](/docs/tailscale/choose-exit) while the network runs. The controller reads the table again after commit, reports each unusable row in the log and uses the remaining rows. Make several changes in one transaction to send one update. `TRUNCATE exits` removes all choices.

## flows

One row for each flow of the controller.

| Column | Type | Meaning |
| --- | --- | --- |
| `id` | `integer` | Number of the flow |
| `src_node_id`, `dst_node_id` | `integer` | Sender and receiver |
| `flow_len_type` | `text` | `bytes` or `duration` |
| `flow_len_bytes` | `bigint` | Length for `bytes` |
| `flow_len_duration` | `double precision` | Length in seconds for `duration` |
| `flow_rate` | `bigint` | Bytes per second, or empty for no limit |
| `flow_weight` | `integer` | [Weight](/docs/traffic/weighted-flows), or empty for 1 |
| `start_time`, `finish_time` | `bigint` | Start and end, reported by the source |
| `is_finished` | `boolean` | `f` while it runs, and also after a failure |
| `is_probe` | `boolean` | Always `f`. Nothing uses it today. |

**If you insert a row**, the flow [starts at once](/docs/traffic/flows). A wrong row, such as a lossless flow with a duration but no rate, is skipped with a warning in the log. Changing or deleting a row has no effect on a running flow.

## flow_routes

Fixes the path of a flow. It has two columns, `flow_id` and `route_id`, and is empty unless you fill it. The controller reads it when it sends the flow to its nodes, so insert both rows in one transaction:

```sql
BEGIN;
INSERT INTO flows (src_node_id, dst_node_id, flow_len_type, flow_len_bytes)
VALUES (1, 4, 'bytes', 10000000);
INSERT INTO flow_routes VALUES (currval('flows_id_seq'), 2);
COMMIT;
```

Without a row, the source [chooses the path](/docs/how-it-works/packet#two-flows-two-paths) itself.

## metrics

One row for each flow, each neighbor and each interval in which a node sent something. The nodes report [every 5 seconds](/docs/reference/node#metrics).

| Column | Type | Meaning |
| --- | --- | --- |
| `id` | `integer` | Number of the row |
| `flow_id` | `bytea` | [Addresses and ports](/docs/reference/wire-formats#flow-numbers-in-the-database) |
| `local_node_id`, `remote_node_id` | `integer` | The node that sent, and the neighbor |
| `bytes` | `bigint` | Bytes since the last report, with the headers of IP and TCP. For a lossless transfer, only the data. |
| `time_read` | `timestamptz` | Time of the report |

In max mode, a relay [counts nothing](/docs/links/max-mode#what-you-give-up). On encrypted WireGuard links, it reports the addresses [without the ports](/docs/reference/transport#what-a-relay-sees).

## app_flows

Each TCP connection that starts at the TUN interface of a node has one row in each direction. For a [connection through an exit](/docs/tailscale/internet), `flow_id` contains the laptop and website addresses and ports. The node numbers are the entry and exit. This holds for both the tunnel and [split TCP](/docs/tailscale/split-website).

| Column | Type | Meaning |
| --- | --- | --- |
| `id` | `integer` | Number of the row |
| `flow_id` | `bytea` | As in `metrics`, so you can join the two |
| `src_node_id`, `dst_node_id` | `integer` | The two nodes |
| `start_time`, `finish_time` | `bigint` | Start and end |
| `is_finished` | `boolean` | Whether it has ended |
| `route_id` | `integer` | The path that the source chose |

`flow_id` and `start_time` together are unique, because a program can use the same ports again.

## groups

One row for each [multicast group](/docs/traffic/multicast-groups). `create_group` in Python makes it.

| Column | Type | Meaning |
| --- | --- | --- |
| `id` | `integer` | Number of the group, from 1 to 32,767 |
| `label` | `text` | Its name, which must be new in this database |
| `src_node_id` | `integer` | Its only source |
| `group_ip` | `text` | Its address, from the [pool](/docs/reference/controller#multicast-configuration) |
| `created_at` | `bigint` | When it was made |

## group_members

One row for each node in a group: `group_id`, `node_id` and `joined_at`. **If you insert or delete a row**, the controller computes the routes of the group again and sends them to its nodes. A node that stops stays a member.

## group_routes

One row for each tree of a group.

| Column | Type | Meaning |
| --- | --- | --- |
| `group_id`, `tree_id` | `integer` | The group, and the tree from 0 to 255 |
| `src_node_id` | `integer` | The source |
| `edges` | `jsonb` | The links of the tree as pairs |
| `weight` | `double precision` | Kept for programs. Nodes use [their own weights](/docs/reference/lossless#fields). |
| `updated_at` | `bigint` | When it was last set |

A change that you make here with SQL reaches the nodes only with the next change of the group. Use `set_group_routes` or `set_group_routes_multi` instead.

## probe_requests and probe_results

**If you insert a row into `probe_requests`**, a node [measures a link](/docs/run/measure-a-link). The result is a new row in `probe_results`. This works only with TCP links. With others, the `INSERT` fails and says why.

| `probe_requests` | Type | Meaning |
| --- | --- | --- |
| `id` | `integer` | Number of the request |
| `from_node_id`, `to_node_id` | `integer` | The link, two neighbors |
| `probe_bytes` | `integer` | Data to send, 1,360,000 by default, about 1,000 packets |
| `created_at` | `timestamptz` | When you asked |

| `probe_results` | Type | Meaning |
| --- | --- | --- |
| `id` | `integer` | Number of the row |
| `probe_id` | `bigint` | The `id` of the request |
| `from_node_id`, `to_node_id` | `integer` | The link |
| `bandwidth_mbps` | `double precision` | Measured speed in Mbit/s |
| `created_at` | `timestamptz` | When the result came |

A request to a node that isn't connected is logged and lost.

## Tables for Tailscale

They exist only after you have used [`[tailnet]`](/docs/tailscale).

| Table | A row is |
| --- | --- |
| `tailnet_nodes` | A registered machine with its name, its user, its keys and when its key expires |
| `tailnet_auth_keys` | A join key. Only its hash is stored, with its user and the time until which it is valid. |
| `tailnet_logins` | A login that waits for approval. It is valid for 5 minutes. |

Use the [commands](/docs/reference/commands#controller) in place of SQL.

## How the controller notices a change

Triggers in the database send notifications. You need their names only if you [change the controller](/docs/extend/controller).

| Table | Channel | The controller then |
| --- | --- | --- |
| `routes` | `auto_sync_routes` | sends all nodes their routes. `NOTIFY sync_routes` does the same by hand. |
| `exits` | `auto_sync_exits` | reads the names and ranges again. |
| `flows`, only new rows | `auto_sync_flows` | sends the flow to its two nodes. |
| `group_members` | `sync_group_routes` | computes the routes of the group again. |
| `probe_requests`, only new rows | `probe_requested` | asks the node to measure. |
