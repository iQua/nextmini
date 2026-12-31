---
title: "Examples"
description: "Networks, transfers and workloads that you can run on one Linux machine or on several."
---

Prepare your machine once with the section below. Then start with [three nodes on one machine](/docs/examples/local/simple), which CI runs on every pull request.

- **One machine:** [flows defined by the controller](/docs/examples/local/simple-flow), [topologies and routes](/docs/examples/local/routes), [max mode](/docs/examples/local/simple-max), [weighted flows](/docs/examples/local/smoltcp-test), [curl over several hops](/docs/examples/local/curl), [splice throughput](/docs/examples/local/splice-test) and [100 nodes](/docs/examples/local/multi-nodes).
- **Networking:** [namespace nodes](/docs/examples/networking/namespace), [many flows](/docs/examples/networking/ns-flow) and [lossless transfers](/docs/examples/networking/ns-lossless) between them, [multicast](/docs/examples/networking/multicast-docker), the [steps of a multicast flow](/docs/examples/networking/multicast-flow) and [three hosts](/docs/examples/networking/public-network). [Spring](/docs/examples/networking/spring) plans multicast trees and sends one file over all of them with RaptorQ.
- **Workloads:** [PyTorch training](/docs/examples/workloads/pytorch) with a view of its traffic, and [multicast tree optimization](/docs/examples/workloads/lp).

All examples here were run in December 2026 with this version. Only Spring's part on real machines was left out.

## Before you start

Every example page assumes these steps. You need them only once.

1. **Use a Linux machine.** We ran the examples on Debian 13 with 4 arm64 cores and 9 GB of memory. CI runs the first one on x86-64. Have 30 GB of free disk space.

   ```bash
   uname -sm
   nproc
   free -h
   df -h ~
   ls /dev/net/tun
   ```

   The last command prints `/dev/net/tun`, the device that gives each node its network interface. If it is missing, run `sudo modprobe tun`. On a Mac, use a Linux virtual machine.

2. **Install the programs.** Every example needs `git` and [Docker Engine](https://docs.docker.com/engine/install/) with Compose v2. A page says so if it also needs [`uv`](https://docs.astral.sh/uv/getting-started/installation/), [Rust](https://rustup.rs) or another program.

   ```bash
   git --version
   docker compose version
   docker run --rm hello-world
   ```

   The last command prints `Hello from Docker!`. If it reports `permission denied`, add yourself to the `docker` group with `sudo usermod -aG docker "$USER"`, log out and log in again. Members of this group have the rights of root. The scripts of the examples call `docker` without `sudo`.

   On Ubuntu, use Docker's own packages from the link. With the package `docker.io`, the first build of an example can end with `already exists`. The image is there by then, so run the command again.

3. **Get the code** into your home folder.

   ```bash
   cd ~
   git clone https://github.com/iQua/nextmini.git
   cd ~/nextmini
   git rev-parse HEAD
   ```

   Write down the commit that the last command prints. To repeat a result later, run `git checkout COMMIT` with it before you build.

4. **Check that nothing else uses the ports.** Most examples need TCP ports 3000 and 5432, so only one can run at a time.

   ```bash
   docker ps --format "{{.Names}} {{.Ports}}"
   ss -ltn | grep -E ":(3000|5432|8080) " || echo "The ports are free."
   ```

   The first command prints nothing if no container is running. If an example is still there, use the cleanup on its page. `sudo ss -ltnp` names the programs that listen.

### How to read the pages

- Run one block after the other. Text such as "terminal 2" means a second window on the same machine. A new window opens in your home folder, so its first block starts with `cd`. If your checkout isn't in `~/nextmini`, change that line.
- The first example that you run compiles Nextmini inside Docker. The next ones reuse most of it.
- `docker compose up` keeps running and prints the logs. `Ctrl+C` stops the containers and keeps them with their database. This takes about 10 seconds per container, so wait for the prompt. `docker compose down --volumes` removes them. Always do that before a second run, because the controller keeps old nodes, routes and finished flows in its database.
- Rates and times depend on the machine. Counts, checksums and status codes don't.

### When a run doesn't start

- `port is already allocated` or `Pool overlaps with other one on this address space`: another example or program is still running. See step 4.
- A node restarts or has no `utun` interface: run `docker compose logs node1` in the folder of the example. Check that `/dev/net/tun` exists.

### Remove everything

Each page cleans up its containers, networks and databases, but keeps the images for the next run. When you are done with all examples, remove the images and Docker's build cache. The second command clears the cache of your other projects too. `docker image ls` shows what is left, such as `postgres`, `hello-world` and `namespace-controller`. Remove them with `docker image rm` if nothing else on your machine needs them.

```bash
docker image rm $(docker image ls --quiet "nextmini*")
docker builder prune
```
