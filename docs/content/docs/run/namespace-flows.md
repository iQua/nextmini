---
title: "Many flows between two nodes"
description: "One script starts 136 nodes and sends 180 flows over the same link."
---

One flow is easy. What if 180 of them start at the same moment, all from the same source to the same receiver? Does each one still get its share?

This finished experiment in [namespace mode](/docs/run/namespace-mode) tries it. It starts 136 nodes in a ring, each in its own network namespace, and sends 180 flows from node 1 to node 136. In a ring, the first and the last node are neighbors, so all flows share one link. The controller and PostgreSQL run in Docker.

What do you expect? Each flow has 1 MB and may send 500,000 bytes per second.

- One flow takes **1,000,000 / 500,000 = 2 seconds**.
- All together need **180 × 500,000 = 90 MB per second**, or 720 Mbit/s. A link inside one machine carries more than that.

So all 180 should be finished after about two seconds. The flows are [lossless transfers](/docs/how-it-works/lossless), so none can lose a byte.

## What you need

- The [steps before you start](/docs/install#before-you-start), on a Linux machine where you can use `sudo`.
- `ip`, `iptables`, `tmux` and Python 3. On Debian and Ubuntu: `sudo apt-get install -y iproute2 iptables tmux python3`.
- [Rust](https://rustup.rs) 1.100 or newer, a C compiler and the OpenSSL headers, because this example builds on the machine itself. On Debian and Ubuntu: `sudo apt-get install -y build-essential pkg-config libssl-dev`.

Check them:

```bash
rustc --version
tmux -V
ip -V
sudo iptables --version
```

The first build takes about 3 minutes. The flows are finished less than a minute later.

## Run it

1. In terminal 1, start the launcher as your normal user, not with `sudo`.

   ```bash
   cd ~/nextmini
   ./examples/ns-flow/run.sh --n-nodes 136 --n-flows 180 --src 1 --dst 136
   ```

   It writes `controller-config.toml` and `config.toml` in `examples/ns-flow` and opens a `tmux` session with two panes. One runs Docker Compose. The other builds Nextmini, waits for the controller and starts the nodes with `sudo`. Enter your password there if it asks. Wait until the right pane shows `finished (user space)`.

2. In terminal 2, check the generated files. They have `2` routes and `180` flows.

   ```bash
   cd ~/nextmini
   grep -c "^\[\[routes\]\]" examples/ns-flow/controller-config.toml
   grep -c "^\[\[flows\]\]" examples/ns-flow/controller-config.toml
   ```

3. Count the finished flows. Repeat the command until all are finished.

   ```bash
   docker compose -f examples/ns-flow/docker-compose.yml exec postgres psql -U pgusr -d nextmini -c "SELECT COUNT(*) AS total, COUNT(*) FILTER (WHERE is_finished) AS finished FROM flows;"
   ```

## Check the result

All flows are finished:

```text
 total | finished
-------+----------
   180 |      180
(1 row)
```

How long did they take? Ask for the fastest, the mean and the slowest, in milliseconds.

```bash
docker compose -f examples/ns-flow/docker-compose.yml exec postgres psql -U pgusr -d nextmini -c "SELECT min(finish_time - start_time), round(avg(finish_time - start_time)) AS mean, max(finish_time - start_time) FROM flows;"
```

```text
 min  | mean | max
------+------+------
 1902 | 1904 | 1907
(1 row)
```

As calculated, all of them took two seconds, and nobody had to wait for the others: between the fastest and the slowest are 5 milliseconds. They are a tenth of a second faster than calculated, because each flow may send the first tenth of a second's data, 50,000 bytes, without waiting.

## Repeat it or change it

Clean up first. A new run then gets an empty database. Give the launcher other values to change the run, for example 200 nodes and 400 flows:

```text
./examples/ns-flow/run.sh --n-nodes 200 --n-flows 400 --src 1 --dst 200 --flow-bytes 1000000 --flow-rate 500000 --flow-weight 1
```

`--no-build` uses the program from the last run. `--no-generate` keeps the two configuration files. `./examples/ns-flow/run.sh --help` lists all options.

## Clean up

In terminal 2, close the `tmux` session and remove the containers and the database:

```bash
./examples/ns-flow/cleanup.sh
```

The nodes stop with the session and remove their links, bridge and firewall rules. The session in the first window ends too. In terminal 2, wait a few seconds and check that nothing is left:

```bash
sleep 5
docker compose -f examples/ns-flow/docker-compose.yml ps --all
ip -brief link | grep "^nm" || echo "No Nextmini devices are left."
rm -f examples/ns-flow/controller-config.toml examples/ns-flow/config.toml
git status --short
```

`ps` prints only the header line, and `git status` prints nothing.

The nodes leave your machine's socket buffers, queue limits and neighbour tables as they are. The generated configuration turns the nodes' own TUN interfaces off (`enable_local_interface = false`) and lets the bridge forward packets on machines where `bridge-nf-call-iptables` is 1.

## What to remember

- Before a run, compare the sum of all rates with the speed of the link. If the sum is smaller, each flow gets its own rate.
- The results of 180 flows are one query, not 180 logs.
