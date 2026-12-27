---
title: "Local controller with Fly.io nodes"
description: "Run the controller and PostgreSQL locally and prepare ten remote node images."
---

The local controller listens on TCP port 3000. PostgreSQL is bound to loopback. The ten nodes need IPv4 connectivity both to the controller and to each other on TCP port 8080. The default Fly.io IPv6 private network alone does not meet this requirement.

**Deployment on Fly.io, node connectivity and the ring workload were not tested.** Verify a private IPv4 path, the node interface in `node-config.toml.template` and access to `/dev/net/tun` before creating machines. Restrict access to port 3000 to the lab network. The example uses plain WebSockets.

## Prepare the local services

Run from the repository root. The Docker build context must include the workspace and `examples/localserver-flyio/ring-emu`.

```bash
docker build -f examples/localserver-flyio/Dockerfile.dataplane .
cd examples/localserver-flyio
docker compose up -d --build
docker compose ps
docker compose logs controller | grep 'controller is now listening'
```

## Prepare the nodes

Use authenticated `flyctl` with ten unused app names, `nextmini-node-1` through `nextmini-node-10`. Set `CONTROLLER_IP` in the shell to the reachable IPv4 address of your controller. Use the same number of nodes in the deployment command and `controller-config.toml`. The included overlay ring file also contains ten addresses.

```bash
uv run deploy-flyio.py --public-ip "${CONTROLLER_IP:?Set the controller IPv4 address}" --nodes 10
flyctl status -a nextmini-node-1
docker compose logs controller | grep 'local topology is ready'
```

Once all ten nodes are ready, open a shell with `flyctl ssh console -a nextmini-node-1`. Check the default TUN interface and ping node 2 from that shell.

```bash
ip addr show utun
ping -c 3 10.0.0.2
```

## Stop

From `examples/localserver-flyio`, pass only the exact names this run created to `uv run cleanup.py`, for example `uv run cleanup.py nextmini-node-1 nextmini-node-2` for those two apps. Confirm each removal and repeat for the other apps. Run `docker compose down` to stop the local services. The PostgreSQL volume is retained.
