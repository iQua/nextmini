---
title: "PyTorch on four local nodes"
description: "Run Open MPI and a distributed PyTorch training job over a Nextmini overlay."
---

Four containers train LeNet-5 on MNIST together. Each one is a Nextmini node, and the gradients travel over the overlay between them. A monitor in the terminal shows the data rates.

## What you need

- The [steps before you start](/docs/install#before-you-start) and an Internet connection.
- `ssh-keygen`, for the key that MPI uses between the containers. On Debian and Ubuntu: `sudo apt-get install -y openssh-client`.
- [`uv`](https://docs.astral.sh/uv/getting-started/installation/) for the monitor.

The first run takes about 10 minutes: 5 for the build, 1 for the downloads and 2 to 3 for the training. It needs 25 GB of disk space. Each container downloads PyTorch for itself, 1.7 GB with the data, and the cleanup removes these copies.

## Run it

1. In terminal 1, start the launcher and leave it running.

   ```bash
   cd ~/nextmini/examples/pytorch
   ./run.sh
   ```

   It creates a new SSH key, builds the images and starts the controller and the four nodes. Wait until the log shows `Broadcasting topology-ready signal`.

2. In terminal 2, ping node 4 from node 1.

   ```bash
   cd ~/nextmini/examples/pytorch
   docker compose exec node1 ping -c 3 10.0.0.4
   ```

3. Test MPI. The first call downloads PyTorch into each container.

   ```bash
   docker compose exec node1 sh run-test.sh
   ```

   It prints `Hello World!` four times, once per node.

4. In terminal 3, start the monitor.

   ```bash
   cd ~/nextmini/tools/monitor
   uv run dashboard.py
   ```

   Wait until it shows `Network Dashboard`.

5. In terminal 2, start the training. It runs for ten epochs.

   ```bash
   docker compose exec node1 sh train_lenet5.sh
   ```

   Meanwhile, terminal 3 shows the rate of each node, link and flow. Data flows in a ring: 1 → 4 → 3 → 2 → 1.

6. Press `Ctrl+C` in terminal 3 when the training has ended.

## Check the result

Node 1 prints one line per epoch:

```text
Epoch 1/10: test accuracy 0.9208, trained in 11.4 s
...
Epoch 10/10: test accuracy 0.9858, trained in 9.9 s
```

The accuracy passes 0.9 in the first epoch and 0.98 by the tenth. We got the same accuracies in two runs. The times depend on your machine.

To see that the gradients crossed Nextmini, add up the traffic between the nodes. In terminal 2:

```bash
docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT local_node_id AS source, remote_node_id AS destination, round(sum(bytes) / 1e6) AS megabytes FROM metrics GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 4;"
```

```text
 source | destination | megabytes
--------+-------------+-----------
      1 |           4 |       329
      2 |           1 |       329
      3 |           2 |       329
      4 |           3 |       329
(4 rows)
```

## Repeat it or change it

To train again, repeat steps 4 to 6 while the containers are running. The downloads stay in the containers until you clean up. The number of epochs, the batch size and the learning rate are in `lenet5.py`, which is copied into the image. After a change, clean up and begin with step 1.

The monitor reads the controller's database on port 5432 of this machine, so it works with every example that publishes this port. For another address, set `NEXTMINI_DB_HOST` and `NEXTMINI_DB_PORT` before you start it.

To send data of your own program directly through Nextmini, see the [Python API](/docs/reference/python-api).

## Clean up

1. Press `Ctrl+C` in terminal 1. The launcher then deletes the SSH key.
2. In terminal 2, remove the containers with their downloads, the network and the database:

   ```bash
   docker compose down --volumes
   docker compose ps --all
   git status --short .
   ```

   `ps` prints only the header line, and `git status` prints nothing.

SSH is reachable only inside the example's network. Older versions of this example shipped fixed SSH keys, which are public. If you installed one of them on a machine, remove it from `~/.ssh/authorized_keys` there.
