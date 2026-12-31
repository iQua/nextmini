---
title: "Many flows between namespace nodes"
description: "Generate namespace configs and run many identical flows on one Linux host."
---

This example runs a single-host namespace workload where the controller and Postgres run in Docker, and one local dataplane process spawns many namespace nodes and flow senders.

## Linux prerequisites

- Linux host with `iproute2` (`ip` command), `iptables`, `sudo`, and `tmux`.
- Docker Engine with `docker compose` (or `docker-compose` fallback).
- `python3` (used by `examples/ns-flow/generate.py`).
- Rust toolchain (`cargo`) unless you already have a built `nextmini` binary.

Namespace-specific behavior from this example:

- The launcher leaves host socket buffers, queue limits and neighbour thresholds unchanged.
- `examples/ns-flow/generate.py` writes `examples/ns-flow/controller-config.toml` and `examples/ns-flow/config.toml`.
- Generated dataplane config sets `enable_local_interface = false` for namespace flow runs.
- Generated dataplane config enables host bridge `FORWARD` rules automatically so namespace peers can reach each other on hosts where `bridge-nf-call-iptables=1`.

## 1. Generate config files

For a repeat run, save your results and run `./examples/ns-flow/cleanup.sh` from the repository root first. This removes the previous Compose containers so the next run gets a fresh database. Regenerating the files alone leaves the earlier routes, flow counts and completion state in place.

From the repository root, generate the default 136-node / 180-flow configuration:

```bash
python3 examples/ns-flow/generate.py --n-nodes 136 --n-flows 180 --src 1 --dst 136
```

To customize the workload, pass the same arguments that `run.sh` accepts:

```bash
python3 examples/ns-flow/generate.py \
  --n-nodes 200 \
  --n-flows 400 \
  --src 1 \
  --dst 200 \
  --flow-bytes 1000000 \
  --flow-rate 500000 \
  --flow-weight 1
```

`run.sh` regenerates these files automatically unless you pass `--no-generate`.

## 2. Start the example

Start everything with the orchestration script:

```bash
./examples/ns-flow/run.sh
```

The launcher generates configuration files unless you pass `--no-generate`. In the `nextmini-ns-flow` tmux session, one pane starts Docker Compose. The other builds the dataplane, waits for the controller to seed the configured routes and flows, then uses `sudo` to start the namespace manager. Start the launcher as your regular user so it can find your Rust toolchain.

## 3. Verify startup and flow completion

Check generated counts:

```bash
grep -c '^\[\[routes\]\]' examples/ns-flow/controller-config.toml
grep -c '^\[\[flows\]\]' examples/ns-flow/controller-config.toml
```

Check seeded and finished flows in Postgres:

```bash
docker compose -f examples/ns-flow/docker-compose.yml exec postgres psql -U pgusr -d nextmini -c \
  "SELECT COUNT(*) AS total, COUNT(*) FILTER (WHERE is_finished) AS finished FROM flows;"
```

Optional route sanity check:

```bash
docker compose -f examples/ns-flow/docker-compose.yml exec postgres psql -U pgusr -d nextmini -c "SELECT COUNT(*) AS routes FROM routes;"
```

## 4. Cleanup

Stop tmux/docker and remove created namespace networking artifacts:

```bash
./examples/ns-flow/cleanup.sh
```

The script closes the example's tmux session and stops its Compose project. For a custom session, pass the same `--session NAME` as at launch. The namespace manager stops the child processes and removes its own veth pairs, bridges and firewall rules.
