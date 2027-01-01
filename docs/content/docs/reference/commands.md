---
title: "Commands"
description: "The two programs of Nextmini and the scripts beside them: what each one does, its options and where a lesson uses it."
---

Nextmini has two programs, `controller` and `nextmini`, and a Python module. In the Docker images, they are `/var/nextmini/controller` and `/var/nextmini/nextmini`. After `cargo build --release`, they are in `target/release/`. All other commands on this page start in the folder of the repository.

## controller

`controller` reads `config.toml` in the folder where it starts. It has no option for another file.

| Command | What it does |
| --- | --- |
| `controller` | Starts the controller. It [continues](/docs/run/results#why-the-old-results-are-still-there) the experiment in the database. |
| `controller --reset-db` | Removes all its tables, also those for Tailscale, and starts a new experiment |
| `controller invite` | Prints the [invite](/docs/run/invites) for the nodes and ends. It needs `require_invite = true`, but no database. |
| `controller tailnet-key --user NAME` | Prints a join key for a [Tailscale machine](/docs/tailscale/join) of this user. `--expires 1h` sets how long it is valid, with `s`, `m`, `h` or `d`. `--reusable` lets several machines use it. With `--ephemeral`, a machine is removed when it is gone. |
| `controller tailnet-approve ID --user NAME` | Approves a login that waits |
| `controller tailnet-nodes` | Lists the Tailscale machines. `--remove NAME` removes one, and with `--no-expiry NAME` its key never expires. |

The `tailnet` commands need the database. They work while the controller runs. If no controller is connected to the database, `tailnet-approve`, `--remove` and `--no-expiry` still change it, and print a line that says what waits for a controller.

`Ctrl+C` or `SIGTERM` stops the controller. The nodes go on and connect again later.

## nextmini

`nextmini` starts one node, or many in [namespace mode](/docs/run/namespace-mode).

```bash
nextmini [OPTIONS] [CONTROLLER_ADDR] [-- PROGRAM...]
```

| Part | What it does |
| --- | --- |
| `-c FILE`, `--config-path FILE` | Reads this [node file](/docs/reference/node). Without it, the node reads `config.toml` in the current folder if there is one. |
| `CONTROLLER_ADDR` | Address of the controller, such as `192.168.1.10:3000`. It wins over `--controller-addr`, and both win over the file. |
| `--node-id 3`, `--mtu 1300`, … | Most settings of the node file are options too. The [tables](/docs/reference/node) name them. On/off options need a value, for example `--channel-backpressure true`. |
| `-- PROGRAM...` | Only in namespace mode: [runs your program](/docs/run/own-program) in each namespace. All other settings must then be in the file. |
| `--help`, `--version` | Prints all options, or the version |

`Ctrl+C` or `SIGTERM` stops the node. A mistake in the file or an unknown option ends it with a message and a status other than 0.

## Python

| Command | What it does |
| --- | --- |
| `maturin develop --locked --release -m python-api/Cargo.toml` | Builds the module `nextmini_py` and installs it into the active environment |
| `maturin build --locked --release -m python-api/Cargo.toml` | Builds a wheel in `target/wheels/` |
| `python python-api/tests/smoke.py` | Checks that the installed module works |

[A Python program as a node](/docs/traffic/python-node) begins with an empty folder. The calls are in the [Python API](/docs/reference/python-api).

## Look and measure

| Command | What it does |
| --- | --- |
| `docker compose exec postgres psql -U pgusr -d nextmini -c "SELECT …"` | Asks the [database](/docs/reference/database) of a Docker example |
| `python tools/probe/probe_link.py --from 2 --to 4` | Measures a link. Its [options](/docs/run/measure-a-link#options) set the amount of data and the address of the database. |
| `uv run dashboard.py` in `tools/monitor` | Shows the speed and the flows [in the terminal](/docs/traffic/pytorch). Five [variables](/docs/reference/environment) say where the database is. |
| `uv run insert_flows.py` in `tools/insert-flow-test` | Inserts a random flow every 5 seconds. An example for your own script. |
| `uv run sequential_flows.py` in `tools/insert-flow-test` | Inserts flows one after the other and waits for each end, at most 60 seconds |

The last two expect the database on port 5432 of this machine with the usual user and password. Most Docker examples keep it to themselves, and [two lines](/docs/traffic/pytorch#watch-another-example) open it.

## Scripts of the examples

| Command | What it does |
| --- | --- |
| `./examples/simple/quick-start.sh` | Runs the [first example](/docs/first-run) from start to end |
| `run.sh` in `examples/namespace`, `ns-flow`, `ns-lossless` and `routes` | Starts the example. In namespace mode, it needs root. |
| `cleanup.sh` in the same folders | Removes what a stopped run has left behind |

Use them as their [pages](/docs/examples) show.

## Build and test

| Command | What it does |
| --- | --- |
| `cargo build --locked --release -p controller -p nextmini` | Builds both programs |
| `cargo nextest run --locked --workspace` | Runs all [unit tests](/docs/extend/build-and-test#run-the-checks). Needs [Python 3.13](/docs/extend/build-and-test#prepare-the-toolchain). |
| `./testbed/run e2e` | Runs the [tests with real networks](/docs/extend/testbed) in Docker. `-k NAME` picks some, and all other options go to pytest as well. |
| `./testbed/run bench` | Measures the kinds of links [side by side](/docs/extend/testbed#run-the-matrix) |
| `utils/linux-dev.sh nextest run --locked -p nextmini` | Runs a `cargo` command in a Linux container, [for work on macOS](/docs/extend/build-and-test#check-linux-code-from-macos) |
| `utils/start-database.sh` | Starts a PostgreSQL for development, as `.env` says |
| `python3 utils/test-namespace.py` | Tests start and end of namespace mode. It needs Linux, root and `NEXTMINI_BIN`. |
| `python3 tcp/update.py COMMIT` | Fetches another version of the [TCP core](/docs/extend/node#tcp-inside-a-node). `--check` only compares. |

## Documentation

| Command | What it does |
| --- | --- |
| `bun dev` in `docs` | Shows the pages while you write |
| `bun run types:check`, `bun run build` in `docs` | Checks the types, and builds the site |
| `python3 utils/docs_links.py` | Checks that all links lead somewhere |
| `python3 -m unittest utils.test_examples` | Checks the examples and the commands on the pages |
