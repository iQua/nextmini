---
title: "PyTorch on four local nodes"
description: "Run Open MPI and a distributed PyTorch training job over a Nextmini overlay."
---

This example needs Docker Compose v2 on a Linux engine with TUN and `NET_ADMIN`, an OpenSSH client with `ssh-keygen` on the host and enough space for the Python packages and training data. The Python packages and datasets require Internet access. Each of the four containers downloads PyTorch, so allow several gigabytes of disk space.

## Start the four nodes

From the repository root, run the launcher in the foreground.

```bash
cd examples/pytorch
./run.sh
```

The launcher generates a fresh Ed25519 key in a temporary directory. Only node 1 receives the private key. All four containers authorize its public half for the MPI job and generate their own SSH host keys on first start. SSH has no published host port. The database listens on host loopback for the monitor.

SSH keys shipped in older checkouts are public. Remove any authorization for those keys on systems where you installed them. Recreate old example containers before running this version.

## Verify the overlay and start training

In another terminal, run the following from `examples/pytorch` after all four nodes have registered.

```bash
docker compose exec node1 ping -c 3 10.0.0.4
docker compose exec node1 sh run-test.sh
docker compose exec node1 sh train_lenet5.sh
```

The MPI test should print four greetings. The training script uses four ranks to train LeNet-5 on MNIST for ten epochs. The initial `uv run` downloads the dependencies into each container. After each epoch, rank 0 prints the test accuracy. It should pass 0.9 in the first epochs. The ranks exchange their gradients through the `utun` interface, so this traffic crosses Nextmini.

See the [Python API](/docs/python-api) for sending application data directly through the dataplane.

## Watch the traffic

`tools/monitor` reads the controller's database and shows the data rates of nodes, links and flows. It needs [`uv`](https://docs.astral.sh/uv/). Run it from the repository root on the same machine during the training. `Ctrl+C` ends it.

```bash
cd tools/monitor
uv run dashboard.py
```

It works with every example that publishes PostgreSQL on port 5432 of the host. For another address, set `NEXTMINI_DB_HOST` and `NEXTMINI_DB_PORT`.

## Stop the example

Press `Ctrl+C` in the launcher terminal. It removes the temporary key files. Remove this example's stopped containers and disposable database from `examples/pytorch`.

```bash
docker compose down --volumes
```
