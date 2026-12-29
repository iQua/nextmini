---
title: "Multi-DC Swarm dataplane"
description: "Run a controller on one host and five dataplane replicas in an existing Docker Swarm."
---

The controller expects five nodes. The Swarm service uses task slots 1 through 5 as node IDs. The configured flow goes from node 1 to node 5. It sends 10 GB at 1 MB/s, which takes almost three hours, and node 1 runs in [max mode](/docs/design/dataplane#max-mode). If you change the replica count, update `full_mesh_config.n_nodes` and the flow endpoints in `controller-config.toml` together.

**Multi-host Swarm deployment and traffic were not run.** Use a dedicated Linux Swarm where the workers can access TUN and have the required network permissions. Place the same checkout at the same absolute path on each Swarm host for the bind mounts. Restrict access to the controller's TCP port 3000 to the lab network.

## Controller host

For [node invites](/docs/config/controller#node-invites), set `require_invite = true` at the top of `controller-config.toml` before starting. Run these commands from the repository root. PostgreSQL is available on the host's loopback interface. Use a disposable database.

```bash
cd examples/multi-dc
docker compose -p nextmini-multi-dc -f controller-standalone.yml up -d --build
docker compose -p nextmini-multi-dc -f controller-standalone.yml logs controller | grep 'controller is now listening'
```

If you enabled invites, run this command in a private terminal on the controller host.

```bash
docker compose -p nextmini-multi-dc -f controller-standalone.yml exec -T controller /var/nextmini/controller invite
```

Set `invite` to the complete line in double quotes in `examples/multi-dc/config.toml` on each eligible worker. Transfer it privately, restrict the file to its owner and keep the change out of Git. The existing `ws://` command uses TLS with the invite. The TCP links between nodes still need a trusted network.

## Swarm hosts

Build the TCP dataplane image from the repository root on every eligible host.

```bash
docker build -t nextmini_datapath -f dataplane/Dockerfile .
```

On the manager, check `docker stack ls` first. Use an unused stack name. The commands below use `nextmini-multi-dc`. In `examples/multi-dc/dataplane-swarm.yml`, replace `REPLACE_WITH_MANAGER_IP` with the **controller** host's reachable IPv4 address. Run from the repository root.

```bash
cd examples/multi-dc
docker stack deploy --resolve-image never -c dataplane-swarm.yml nextmini-multi-dc
docker service ps nextmini-multi-dc_dataplane
```

Back on the controller host in `examples/multi-dc`, check that all five distinct nodes have reported readiness.

```bash
docker compose -p nextmini-multi-dc -f controller-standalone.yml logs controller | grep 'local topology is ready'
```

## Stop

On the manager, remove only the stack created for this run.

```bash
docker stack rm nextmini-multi-dc
```

On the controller host, stop the Compose project from `examples/multi-dc`. The `postgres-data` volume keeps the routes and completed flows. The `state` volume keeps `signer.pem` across rebuilds. Keep both volumes by omitting `-v`.

```bash
docker compose -p nextmini-multi-dc -f controller-standalone.yml down
```

To change the topology or replay the flow, use a new project name with `-p` in all controller Compose commands for the next run. This gives the controller a fresh database and a new signer. With invites enabled, obtain a new line and update every worker before deploying again.
