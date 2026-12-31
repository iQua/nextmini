---
title: "Examples"
description: "Networks, transfers and workloads that you can run on one Linux machine or on several."
---

Start with [three nodes on one machine](/docs/examples/local/simple). CI runs it on every pull request.

Most examples publish the controller on TCP port 3000 and PostgreSQL on 5432 of the loopback interface. Run one at a time, and finish with the cleanup on its page.

All examples here were run in December 2026 with this version. Only Spring's part on real machines was left out.

- **One machine:** [flows defined by the controller](/docs/examples/local/simple-flow), [topologies and routes](/docs/examples/local/routes), [max mode](/docs/examples/local/simple-max), [curl over several hops](/docs/examples/local/curl) and [100 nodes](/docs/examples/local/multi-nodes).
- **Networking:** [namespace nodes](/docs/examples/networking/namespace), [lossless transfers](/docs/examples/networking/ns-lossless), [multicast](/docs/examples/networking/multicast-docker) and [three hosts](/docs/examples/networking/public-network). [Spring](/docs/examples/networking/spring) plans multicast trees and sends one file over all of them with RaptorQ.
- **Workloads:** [PyTorch training](/docs/examples/workloads/pytorch) and [multicast tree optimization](/docs/examples/workloads/lp).

`tools/monitor` shows throughput from the controller's database in a terminal.
