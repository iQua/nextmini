---
title: "2. Describe the network"
description: "Which nodes are linked, which way their packets take and how fast each link is."
---

What should your network look like? You describe it to the controller in one file: which nodes exist, which of them are linked, which way packets take and how fast each link is.

Afterwards you can write this file for a network of your own, and predict what you will measure in it.

1. [Topologies](/docs/network/topologies): your own list of links, or a ready-made shape such as a ring.
2. [Addresses and names](/docs/network/addresses): how a node gets its address, and why the name `node4` leads to the wrong network.
3. [Routes and several paths](/docs/network/routes): the controller finds the way, or you write it, and one pair of nodes can use several.
4. [Link rates and delay](/docs/network/link-rates): slow and long links on one laptop.
5. [Queues and schedulers](/docs/network/queues): how long a packet waits at a slow link, and who goes first.

Each lesson except the first builds its network in a folder of your own and removes it at the end. You can read them in any order.
