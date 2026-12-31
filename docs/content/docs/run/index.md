---
title: "5. Run it"
description: "In Docker, as thousands of nodes on one Linux machine, or on several machines."
---

Where should the experiment run? A few nodes run in Docker on your laptop. Thousands run on one Linux machine without containers. For real distances, put the nodes on several machines.

Afterwards you can start, measure and clean up a run in each of these places.

1. [Many nodes on one machine](/docs/run/many-containers) starts 100 nodes in Docker.
2. [Namespace mode](/docs/run/namespace-mode) starts many nodes on one Linux machine without containers.
3. [A ring of namespace nodes](/docs/run/namespace-ring), [many flows](/docs/run/namespace-flows) and [lossless transfers](/docs/run/namespace-lossless) are three finished experiments in this mode.
4. [Three hosts with Docker Compose](/docs/run/several-machines) spreads the nodes over three machines and lets only invited nodes join.
5. [Link probing](/docs/run/measure-a-link) measures the bandwidth between two neighbors.
