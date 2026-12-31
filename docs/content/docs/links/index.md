---
title: "3. Choose the links"
description: "TCP, QUIC or WireGuard between the nodes, and two ways to carry a TCP connection on its own."
---

Two neighbors need a connection before they can exchange packets. Should it be TCP, QUIC or WireGuard? The choice decides who can read the data and which other features you can use.

Afterwards you can choose the links for an experiment and know the limits of your choice.

1. [Transport configuration](/docs/links/transport) describes the three kinds of links, their encryption and their limits.
2. [Max mode](/docs/links/max-mode) gives each flow a TCP connection of its own.
3. [Splice throughput](/docs/links/splice) measures how fast such a connection passes through three nodes.
