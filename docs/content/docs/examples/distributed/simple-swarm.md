---
title: "Docker Swarm Quickstart (Simple)"
description: "Deploys controller, Postgres, and three dataplane replicas with Docker Swarm."
---

This example runs a small Nextmini swarm deployment using `examples/simple-swarm/docker-compose.swarm.yml`. The manager hosts `postgres` and `controller`, and dataplane replicas can run on manager or workers.

The multi-host run has not been verified. Use a dedicated test swarm. The controller and nodes use TCP.

## Prerequisites

Prepare at least one Linux host for the swarm manager and one or more worker hosts. On every host:

- Install Docker with permission to run `docker` commands.
- Clone this repository in the same path so image builds use the same source tree.

## Deployment order

### 1. Build images on manager and workers

`docker stack deploy` will not build images for you. Build the images first on each swarm node that may run services.

```bash
cd /path/to/nextmini/examples/simple-swarm
docker build -t nextmini_datapath -f ../../dataplane/Dockerfile ../../
docker build -t nextmini_controller -f ../../controller/Dockerfile ../../
```

### 2. Initialize swarm on the manager

```bash
docker swarm init --advertise-addr <MANAGER_IP>
```

Copy the join command printed by Docker, then run it on each worker:

```bash
docker swarm join --token <WORKER_TOKEN> <MANAGER_IP>:2377
```

Confirm node membership on the manager:

```bash
docker node ls
```

### 3. Deploy the stack from the manager

Check that the stack name `nextmini-simple` is available. PostgreSQL is reachable inside the stack only.

```bash
cd /path/to/nextmini/examples/simple-swarm
docker stack ls
docker stack deploy -c docker-compose.swarm.yml nextmini-simple
```

The stack file sets this startup shape:

- `postgres` (replicas: 1) pinned to manager.
- `controller` (replicas: 1) pinned to manager.
- `dataplane` (replicas: 3) with hostname `node{{.Task.Slot}}`, and each task writes `node_id` into `/var/nextmini/config.toml` before launching.

## Verify

Check that all services are running:

```bash
docker stack services nextmini-simple
docker service ps nextmini-simple_postgres
docker service ps nextmini-simple_controller
docker service ps nextmini-simple_dataplane
```

Check dataplane logs for successful controller connection:

```bash
docker service logs --tail 100 nextmini-simple_dataplane
```

Optional: open one dataplane container and inspect interfaces:

```bash
docker ps --filter label=com.docker.swarm.service.name=nextmini-simple_dataplane
# pick one container ID from the output
docker exec -it <CONTAINER_ID> ifconfig
```

## Tear down

Remove the deployed stack from the manager:

```bash
docker stack rm nextmini-simple
```

The `nextmini-simple_postgres-data` volume keeps the routes and results. The next deployment on the same node loads them instead of the routes in the configuration. To start fresh, remove that volume once the stack is gone.

```bash
docker volume rm nextmini-simple_postgres-data
```
