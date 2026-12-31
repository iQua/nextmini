---
title: "Multicast trees from a linear program"
description: "Runs LP-based multicast tree selection and applies the result in a reproducible three-node toy deployment."
---

Node 1 measures the links between three nodes, computes the best multicast tree with a linear program and sends a message over it to nodes 2 and 3. The solver is in `examples/lp`, the three nodes are in `examples/lp/toy`.

## What you need

The [steps before you start](/docs/examples#before-you-start). For the solver alone you also need [`uv`](https://docs.astral.sh/uv/getting-started/installation/). The first build took 6 minutes on our machine, and its image and build cache need 8 GB. The steps after it take 2 minutes.

## Run it

1. In terminal 1, build the images.

   ```bash
   cd ~/nextmini/examples/lp/toy
   docker compose build
   ```

2. Start everything and leave it running.

   ```bash
   docker compose up
   ```

   Wait until the log shows `send done ok=True`. This takes about half a minute, because node 1 measures each link first.

3. In terminal 2, read the source's log.

   ```bash
   cd ~/nextmini/examples/lp/toy
   docker compose logs node1 | grep "\[src\]"
   ```

4. Read the receivers' logs.

   ```bash
   docker compose logs node2 node3 | grep -E "READY|recv ok"
   ```

5. Look at the group and its members in the database.

   ```bash
   docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT id, src_node_id FROM groups;"
   docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT group_id, node_id FROM group_members ORDER BY group_id, node_id;"
   ```

## Check the result

The source reports its tree and the nodes that received the message:

```text
[src] conversion solver=mflow throughput=15037.59398 edges=[(1, 3), (3, 2)]
[src] send done ok=True sid=16413004097079130054 delivered=[2, 3]
```

`ok=True` and `delivered=[2, 3]` must appear, and both receivers print `recv ok=True`. The database has one group with source 1 and members 2 and 3. The tree and the throughput follow the measured rates, so they change from run to run. Other possible trees are `[(1, 2), (1, 3)]` and `[(1, 2), (2, 3)]`.

## Run only the solver

This computes a tree from the capacities in a configuration file, without containers.

1. In terminal 2, create a Python environment in your home folder.

   ```bash
   cd ~/nextmini
   uv venv --python 3.13 ~/nextmini-lp
   source ~/nextmini-lp/bin/activate
   uv pip install numpy cvxopt "psycopg[binary]"
   ```

2. Run the solver.

   ```bash
   python -m examples.lp.main --controller-config examples/lp/toy/controller-config.toml --src 1 --dests 2,3
   ```

   It prints the same tree each time: `edges=[(1, 2), (1, 3)]` and `throughput=1000.0`. The warning about `mosek` is harmless. The program then uses the free solver GLPK.

3. Leave the environment.

   ```bash
   deactivate
   ```

## Repeat it or change it

Clean up first, because the group's label is in use until the database is gone. The topology is in `controller-config.toml`, and the message, the measurement and the solver are options in `toy_demo.py`. The program is copied into the image, so build again after a change.

## Clean up

1. Press `Ctrl+C` in terminal 1.
2. In terminal 2, remove the containers, the network and the database, and the Python environment:

   ```bash
   cd ~/nextmini/examples/lp/toy
   docker compose down --volumes
   docker compose ps --all
   rm -rf ~/nextmini-lp
   ```

   `ps` prints only the header line.
