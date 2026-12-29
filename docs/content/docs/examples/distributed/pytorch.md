---
title: "PyTorch on Docker Swarm"
description: "Run one MPI launcher and three workers with a separate controller."
---

Use a dedicated Linux test swarm with a manager and at least one worker. The controller can run on a separate Linux host. The hosts need Docker, TUN and support for `NET_ADMIN` in swarm services. The manager needs `ssh-keygen`. Build the same revision on each host. This multi-host deployment and the training jobs have not been run here.

## Start the controller

On the controller host, run the following from the repository root.

```bash
cd examples/pytorch
docker compose -f controller-swarm.yml up -d --build
docker compose -f controller-swarm.yml ps
```

Allow TCP port `3000` only from your test hosts. PostgreSQL is available on the controller's loopback interface. The checked-in topology uses TCP and four dataplane nodes.

## Deploy the nodes

Build the trainer image on every machine that will run a node.

```bash
docker build -t nextmini_datapath_pytorch -f examples/pytorch/Dockerfile .
```

On the manager, confirm that the workers are ready and the stack name `nextmini-pytorch` is unused. Replace the documentation address below with your controller's IPv4 address.

```bash
docker node ls
docker stack ls
cd examples/pytorch
export CONTROLLER_HOST=192.0.2.1
./run.sh swarm
docker stack services nextmini-pytorch
```

The manager imports a new SSH key pair as stack secrets for this deployment and removes the temporary files. Node 1 alone receives the private key. Each node generates its own SSH host keys. Remove the old stack before redeploying to replace the secrets. Never reuse the SSH keys from older revisions.

## Verify MPI

On the swarm manager, locate node 1 by its service label and run the MPI test after the controller reports that all nodes are ready.

```bash
node=$(docker ps -q --filter label=com.docker.swarm.service.name=nextmini-pytorch_node1)
docker exec "$node" ping -c 3 10.0.0.4
docker exec "$node" sh run-test.sh
docker exec "$node" sh train_lenet5.sh
```

The [local example](/docs/examples/workloads/pytorch) describes the training scripts.

## Clean up

Remove the example stack and its secrets on the manager.

```bash
docker stack rm nextmini-pytorch
```

On the controller host, stop the two Compose services from `examples/pytorch`.

```bash
docker compose -f controller-swarm.yml down
```

The `postgres-data` volume keeps the database for the next run. Add `--volumes` to remove it.
