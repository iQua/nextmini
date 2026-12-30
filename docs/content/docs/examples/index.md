---
title: "Examples"
description: "Guided scenarios for local, networked, distributed, workload, and deployment testing."
---

Use these examples to run and validate Nextmini in different environments.

Start with [three nodes on one machine](/docs/examples/local/simple). CI runs that one on every pull request.

- **Local:** single-machine examples, including [routes](/docs/examples/local/routes), [controller-managed flows](/docs/examples/local/simple-flow), [max mode](/docs/examples/local/simple-max) and [curl over several hops](/docs/examples/local/curl).
- **Networking:** [namespace nodes](/docs/examples/networking/namespace), [lossless transfers](/docs/examples/networking/ns-lossless) and [multicast](/docs/examples/networking/multicast-docker).
- [Spring](/docs/examples/networking/spring) plans multicast trees and sends one file over all of them with RaptorQ.
- **Workloads:** [PyTorch training](/docs/examples/workloads/pytorch), [multicast tree optimization](/docs/examples/workloads/lp) and [reinforcement learning](/docs/examples/workloads/rl).
- **Distributed:** Docker Swarm and [Compose files for larger topologies](/docs/examples/distributed/multi-nodes).
- **Deployment:** [separate virtual machines](/docs/examples/deployment/public-network), [bare metal](/docs/examples/deployment/bare-metal) and [Fly.io](/docs/examples/deployment/flyio).

Two folders have no page here. `examples/fec` contains scripts for a trainer, workers and relays on cloud hosts. `tools/monitor` shows throughput from the controller's database in a terminal.
