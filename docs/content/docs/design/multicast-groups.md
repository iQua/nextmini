---
title: "Multicast Groups"
description: "Architectural overview of Nextmini multicast groups, DAG propagation, and forwarding behavior."
---

Nextmini uses in-band logical groups to let one source node fan one flow toward many receivers.

Each group is treated as an `(S, G)` pair where `S` is a single source node and `G` is a group identity backed by a virtual destination IP. Applications send traffic to that group IP, and the dataplane expands it along pre-installed DAG branches. The controller owns group registration, membership, and group route persistence, while the dataplane keeps a fast forwarding path for both unicast and multicast lookups.

## Design goals and boundaries

The design intentionally targets one-source groups first. In this release, `*, G` style shared-source groups are not part of the contract, and multicast group behavior is not tied to IGMP snooping.

The controller requires explicit DAG guidance for each group. That lets routing and rollout stay deterministic and makes tree behavior predictable under testing and production control.

The [Spring example](/docs/examples/networking/spring) computes several trees for one group, installs them with `set_group_routes_multi` and checks the file at every receiver.

## Group data model

The controller maps each group to two logical artifacts:

- `group_id`: numeric identifier of the group.
- `group_ip`: virtual destination IP used by applications.

The node that creates the group becomes its source and the only node that can set its routes. Each group also has a label, which must be unique in the database. Creating a second group with the same label fails with an error in the controller log, and the requesting node gets no reply.

Group identity is synchronized as directory state across nodes, while actual forwarding state is stored as per-node routes derived from `(src_node_id, group_id)` combinations. That split is what allows membership and topology updates to be localized without changing every node’s policy at once.

## Controller flow

The controller stores multicast state in Postgres tables for durability and change propagation. Route materialization is then driven by notifications, not polling:

- `groups` holds definitions and allocation state.
- `group_members` tracks membership changes.
- `group_routes` stores DAG edges for each `(src, group)` pair.

A database trigger on `group_members` publishes `sync_group_routes`. The controller reloads the stored DAGs, rebuilds per-node route vectors, and pushes updates to nodes participating in each DAG.

On every registration, including an automatic reconnect, the controller sends the current group directory and routes for each group. This includes groups created since the controller started and empty routes that clear stale entries. Updates queued during registration follow the snapshot. Replaying an unchanged directory or group route snapshot leaves lossless admission open and produces no Python event. A missing tree link can still be opened once the next hop's address is known.

On a live connection, each group route update emits `GroupRoutesInstalled`, even if the routes are unchanged. A local member also receives `LocalMemberJoined`. This lets the Python waits complete when the same routes are set twice or a node leaves and rejoins a group.

The node queues Python group calls made while disconnected. If the wait expires first, `group_is_ready(timeout_ms=...)` returns `None`. A call written just before the disconnect may be lost. The node does not retry calls it has already written because a second call could repeat an operation.

In message flow terms, the controller continues to use the same websocket envelope family to deliver directory and route installs:

- directory installs share the current group-to-id mapping across nodes,
- and route installs deliver per-node next-hop vectors for active DAGs.

## Dataplane flow and forwarding behavior

The group directory maps a destination IP to its group ID. The controller sends the path number, tree ID and next hops for each tree. The node indexes these paths by source, group and tree. It also records the path with the lowest tree ID for packets without an explicit tree. A group update replaces both sets of entries for that source and group.

The controller assigns path number `8388608 + group_id * 256 + tree_id`. Groups range from 1 to 32,767 and trees from 0 to 255. The path stays the same when the edges change. Each forwarding node sends a copy to every next hop, including itself when it is a member.

## Control-frame routing in the absence of `tree_id`

When a lossless control frame has no `tree_id`, the source chooses the smallest installed tree ID for that source and group, including zero if available. Without a tree the source drops the packet. Each relay follows the path number in the header and keeps the incoming link scope. A control frame on the main link continues over the main link even when the selected path belongs to a tree.

In the [lossless session protocol](/docs/config/lossless), the sender sends `Manifest` and `SourceDone` to the group without a tree ID. These frames use kind `0x88B5` with the session ID as the label. They follow the selected control tree over the main link even if the data link for that tree is stalled. Receivers send `Ready` and `Need` back to the source by unicast.

## Lifecycle at a glance

A group goes through four phases: create, install, join/leave and deliver. Create generates group identity, install binds DAG state, join/leave updates membership and route materialization, and delivery streams to group endpoints. No message deletes a group. It stays in the database until you reset the database.

The key operational rule is that membership churn and route projection share the same notification loop, so one update path drives both state transitions.

## Integration points

Application APIs and concrete call examples are documented in [`Python API`](/docs/python-api). Implementation notes for the Python embedding path are in [`Python API Design`](/docs/design/python-api-design). This page focuses on control-plane and dataplane mechanics.

## Operational notes

`RUST_LOG=info` is useful for observing group directory sync, route installation, and membership transitions. Multicast counters are accumulated through ordinary flow accounting, so fanned payloads naturally increase hop-level counters as branching occurs.

The default multicast pool remains `239.255.0.0/16`; override controller pool settings (`multicast_pool_base`, `multicast_pool_mask`) only if your environment requires a different namespace.

## Validation focus

Most behavior is covered in controller and route-table tests. The main areas are DAG materialization, per-node route assembly, tree replacement, and control-plane replay correctness when route updates arrive under churn.
