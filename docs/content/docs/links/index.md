---
title: "3. Choose the links"
description: "TCP, QUIC or WireGuard between the nodes, and two ways to carry a TCP connection on its own."
---

Two neighbors need a connection before they can exchange packets. Should it be TCP, QUIC or WireGuard? The choice decides who can read the data, what happens when a packet gets lost, and which other features you can use.

Afterwards you can choose the links for an experiment and know the limits of your choice.

1. [Compare the links](/docs/links/compare): one table, and how to choose.
2. [TCP links](/docs/links/tcp): the default. You listen at the cable and lose packets on purpose.
3. [QUIC links](/docs/links/quic): the same experiment, encrypted on each link.
4. [WireGuard links](/docs/links/wireguard): the same again, and this time the relay can't read either.
5. [Max mode](/docs/links/max-mode): a TCP connection for each flow, past everything that a relay does.
6. [Splice throughput](/docs/links/splice): how fast such a connection passes through three nodes.
7. [Split TCP](/docs/links/split-tcp): short connections instead of a long one, for long ways with losses.

If you are in a hurry, read the first page and stay with TCP.
