---
title: "Build and test"
description: "Set up the tools, build Nextmini from its source, run two nodes without Docker, and run all checks that a pull request needs."
---

The [installation](/docs/install) gives you Docker images. To change the code you want something faster: build on your own machine, test one function in a second, and run all checks before others see your work.

All commands start in the folder of the repository. They work on Linux and macOS.

## Prepare the tools [#prepare-the-toolchain]

You need [Rust](https://rustup.rs) 1.100 or newer, a C compiler, CMake, and [`uv`](https://docs.astral.sh/uv/getting-started/installation/), which brings Python 3.13. Some Linux distributions keep the files for building against Python in a package of their own, such as `python3-dev`. Then add four tools for the checks, and an environment for Python:

```bash
rustup component add rustfmt clippy
cargo install --locked cargo-nextest cargo-deny
uv venv --python 3.13
source .venv/bin/activate
export PYO3_PYTHON="$(command -v python)"
```

Repeat the last two lines in each new terminal. Every command with `--workspace` needs them, because it builds the Python module too.

## Build

While you write, you only want to know whether the code is right. This builds no program and is the fastest way to ask:

```bash
cargo check --locked -p nextmini
```

The node has the package name `nextmini`, the controller `controller`. To build all five crates:

```bash
cargo build --locked --workspace
```

`--locked` says that the versions in `Cargo.lock` must not change. If you add a library, leave it out once and commit the new `Cargo.lock`. The crates share this one file. The examples with code of their own keep theirs out of Git.

For measurements, add `--release`. Rust then optimizes across all crates as one piece, which makes the [way of a packet](/docs/performance/time-budget) faster and the build much slower. Never compare speeds of a build without it.

## Run two nodes without Docker

Is your build alive? Let two nodes send 10 MB to each other, all on your machine. They don't need root if they do without a TUN interface. Only the database comes from Docker.

1. Start the database:

   ```bash
   docker run --rm -d --name nextmini-try -p 127.0.0.1:5433:5432 \
     -e POSTGRES_USER=pgusr -e POSTGRES_PASSWORD=pgpwrd -e POSTGRES_DB=nextmini postgres:17
   ```

2. Write the [file of the controller](/docs/reference/controller) in a folder of its own, and start the controller there. Nodes also read a `config.toml` in the folder where they start, and would refuse this one.

   ```bash
   mkdir try && cd try
   cat > config.toml <<'TOML'
   db = { host = "127.0.0.1", port = 5433 }

   [topology]
   edges = [[1, 2]]

   [routing]
   protocol = "shortest_path"

   [[flows]]
   src_node_id = 1
   dst_node_id = 2
   flow_spec = { flow_len = { Bytes = 10_000_000 } }
   TOML
   cargo run --locked -p controller
   ```

3. In two more terminals, start the nodes in the root of the repository. They share the machine, so each needs ports of its own:

   ```bash
   cargo run --locked -p nextmini -- --node-id 1 --enable-local-interface false \
     --public-network-addr 127.0.0.1 --public-network-port 8091 --private-network-port 8091 \
     127.0.0.1:3000
   ```

   ```bash
   cargo run --locked -p nextmini -- --node-id 2 --enable-local-interface false \
     --public-network-addr 127.0.0.1 --public-network-port 8092 --private-network-port 8092 \
     127.0.0.1:3000
   ```

   Node 1 says `User-space TCP flow has finished`, and node 2 says how much came:

   ```text
   INFO nextmini::node::flow: User-space TCP server received 10000000 bytes node_id=2 …
   ```

   The controller has written it down, with the time in milliseconds:

   ```bash
   docker exec nextmini-try psql -U pgusr -d nextmini \
     -c "SELECT id, is_finished, finish_time - start_time AS ms FROM flows;"
   ```

   ```text
    id | is_finished | ms
   ----+-------------+----
     1 | t           | 73
   (1 row)
   ```

   That is 80 million bits in 0.073 seconds, or 1.1 Gbit/s, with a build that isn't optimized.

4. Stop all three with `Ctrl+C`. Then remove the database and the folder, in the root of the repository:

   ```bash
   docker stop nextmini-try
   rm -r try
   ```

The controller [keeps the experiment](/docs/reference/controller#restarts-and-new-experiments). If you change routes or flows in the file, start it once in `try` with `cargo run --locked -p controller -- --reset-db`. This deletes the results.

**A database for longer.** `./utils/start-database.sh` starts one that stays. It takes port and password from the file `.env`, so change the port there if 5432 is in use. Then `[db]` in the file of the controller needs the same port. The container is called `nextmini-database`, or as you say in `DATABASE_CONTAINER_NAME`. If there is one with this name that the script didn't make, or with another port, it refuses to touch it.

For programs, pings and many nodes, you need TUN interfaces and network namespaces. Use the [examples](/docs/examples) in Docker, or the [testbed](/docs/extend/testbed).

## Run the checks

```bash
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo nextest run --locked --workspace
cargo deny --locked check advisories licenses sources
```

| Check | What it asks |
| --- | --- |
| `fmt` | Is the code written in the usual form? Without `--check`, it repairs it. |
| `clippy` | Is there something that often goes wrong? A warning counts as a mistake. |
| `nextest` | Do all unit tests pass? |
| `deny` | Does a library have a known hole, a license that doesn't fit, or a strange source? |

There are about 1300 tests. On a laptop with 18 cores, they run for 19 seconds after a minute of compiling. To run a single one, give a part of its name:

```bash
cargo nextest run --locked -p nextmini a_stalled_link
```

For each pull request that changes code, CI runs the same four. The tests run on macOS and on Ubuntu, there with the database. Once a week, it also looks for new holes in libraries.

Two things CI doesn't do, so do them yourself: run the [tests with real nodes](/docs/extend/testbed), and if you have changed a `Dockerfile`, the [first example](/docs/first-run).

### Include the database [#include-postgresql-tests]

The controller has tests that need PostgreSQL: for times, groups and joining. They are off at first. Each makes a database of its own and removes it, so use a server that you can lose:

```bash
db=$(docker run --rm -d -p 127.0.0.1::5432 \
  -e POSTGRES_HOST_AUTH_METHOD=trust -e TZ=UTC postgres:17)
until docker exec "$db" pg_isready -h 127.0.0.1 -U postgres; do sleep 1; done
port=$(docker port "$db" 5432/tcp | cut -d: -f2)
DATABASE_URL="postgres://postgres@127.0.0.1:$port/postgres" \
  cargo nextest run --locked --workspace --features controller/postgres-tests
docker stop "$db"
```

That makes 87 tests more, about 1400 in all. With them, the run took 25 seconds on the same laptop.

Any other server works too, if its user may create databases. Set `DATABASE_URL` to its address.

### Check Linux code on a Mac [#check-linux-code-from-macos]

Much of a node exists only on Linux: `splice`, packets in bundles, namespaces. On a Mac, the compiler never sees this code. With Docker running, put `utils/linux-dev.sh` in place of `cargo`:

```bash
utils/linux-dev.sh clippy --locked --workspace --all-targets --all-features -- -D warnings
utils/linux-dev.sh nextest run --locked --workspace -E 'not test(kernel_wireguard)'
```

The test left out needs `ip` and `wg`, which this container doesn't have. It checks our WireGuard against the one in the Linux kernel. The container of the [testbed](/docs/extend/testbed) has both programs.

The first run takes longer, because a volume for this branch has to be filled. The container is privileged, so use it only with code that you trust. `DATABASE_URL` is passed on. For the database above, write `host.docker.internal` in place of `127.0.0.1`.

### Check how namespace mode ends

`utils/test-namespace.py` starts and kills [nodes in namespaces](/docs/run/namespace-mode) and looks for anything left behind. It changes network settings, so run it in a privileged Linux container that you throw away. It needs Python 3.13, `iproute2`, `iptables` and `ping`, but no controller and no database:

```bash
cargo build --locked -p nextmini
NEXTMINI_BIN="${CARGO_TARGET_DIR:-target}/debug/nextmini" python3 utils/test-namespace.py
```

The testbed runs it too, with `./testbed/run e2e -k namespace_manager`. This is the easiest way.

## Build and test the Python module [#build-and-test-the-python-wheel]

```bash
uv pip install maturin
maturin build --locked --release -m python-api/Cargo.toml
uv pip install --reinstall target/wheels/nextmini_py-*.whl
python python-api/tests/smoke.py
```

The last line loads the module, writes a packet and checks that nobody can change it. While you work on the module, `maturin develop --locked --release -m python-api/Cargo.toml` builds and installs in one step.

## Check the documentation

These pages are part of the repository, in `docs/`. If you change them, read `docs/README.md` first. You need [Bun](https://bun.sh).

```bash
cd docs
bun install --frozen-lockfile
bun run types:check
bun run build
cd ..
python3 utils/docs_links.py
python3 -m unittest utils.test_examples
```

`bun dev` shows the pages while you write, and `bun run lint` checks the code of the site. CI runs the types and the examples.

## What to remember

- `cargo check` while you write, one unit test when it compiles, all four checks before you share it.
- Measure only builds with `--release`.
- CI doesn't run the tests with real nodes, so you must.
