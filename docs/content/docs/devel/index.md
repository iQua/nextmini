---
title: "Build and test guide"
description: "Build the Rust workspace, run the CI checks, and test the Python wheel."
---

Run commands from the repository root. The five Rust crates share `Cargo.lock`. Commit that file when dependencies change. Standalone examples keep their own lockfiles locally.

## Prepare the toolchain

Use Rust 1.100 or newer, a C compiler, CMake and CPython 3.13. The workspace tests link to Python, so Linux distributions that split out development headers also need the Python development package.

```bash
rustup component add rustfmt clippy
cargo install --locked cargo-nextest cargo-deny
uv venv --python 3.13
source .venv/bin/activate
export PYO3_PYTHON="$(command -v python)"
```

Use the package name `nextmini` for the dataplane. To check it quickly or build the whole workspace, run one of the following commands.

```bash
cargo check --locked -p nextmini
cargo build --locked --workspace
```

Release builds use full link-time optimization and one code generation unit per crate. This lets the compiler optimize the packet path across crates and increases build time.

## Run the checks

```bash
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo nextest run --locked --workspace
cargo deny --locked check advisories licenses sources
```

The default suite runs without PostgreSQL. For every pull request that changes code, CI runs these checks. It runs the suite on macOS, and on Ubuntu with the database tests. A weekly run finds new advisories.

Every night, CI runs the [end-to-end tests](/docs/devel/testbed) in network namespaces. CI doesn't build the Docker images, so run the [first example](/docs/examples/local/simple) after you change a `Dockerfile`. Run the end-to-end tests yourself before you change links, transfers or the controller. A maintainer can also start them for a branch with `gh workflow run e2e.yml --ref <branch>`.

### Include PostgreSQL tests

The controller's `postgres-tests` feature enables tests for metric timestamps and group membership. SQLx creates a separate database for each test. Use a disposable PostgreSQL server and a role with permission to create databases.

For a local Docker run, bind PostgreSQL to an ephemeral loopback port.

```bash
db=$(docker run --rm -d -p 127.0.0.1::5432 \
  -e POSTGRES_HOST_AUTH_METHOD=trust -e TZ=UTC postgres:17)
docker exec "$db" pg_isready -h 127.0.0.1 -U postgres
```

Once `pg_isready` reports that PostgreSQL accepts connections, run the suite and stop the container.

```bash
port=$(docker port "$db" 5432/tcp | cut -d: -f2)
DATABASE_URL="postgres://postgres@127.0.0.1:$port/postgres" \
  cargo nextest run --locked --workspace --features controller/postgres-tests
docker stop "$db"
```

For an existing development database, set `DATABASE_URL` in your shell before running the same test command. The repository's development helper, `./utils/start-database.sh`, reads `.env`, binds to loopback and waits for PostgreSQL to accept TCP connections. It refuses to start an existing container unless the helper created it and its port binding matches.

### Check Linux code from macOS

With Docker running, use `utils/linux-dev.sh` in place of `cargo`. It mounts the checkout in a privileged Linux container and caches the Linux target directory and Cargo downloads in a branch-specific Docker volume. Only use it with a trusted checkout.

```bash
utils/linux-dev.sh build --locked --workspace
utils/linux-dev.sh fmt --all --check
utils/linux-dev.sh clippy --locked --workspace --all-targets --all-features -- -D warnings
utils/linux-dev.sh nextest run --locked -p nextmini
utils/linux-dev.sh nextest run --locked --workspace
```

The script forwards `DATABASE_URL` when set. For the database above, use `host.docker.internal` in place of `127.0.0.1` before stopping the database container.

### Check namespace shutdown on Linux

In a disposable privileged Linux container with Python 3.13 or later, iproute2, iptables and ping, build the binary and run the lifecycle tests. Each case unshares its network before creating links. These tests require no controller or database.

```bash
cargo build --locked -p nextmini
NEXTMINI_BIN="${CARGO_TARGET_DIR:-target}/debug/nextmini" python3 utils/test-namespace.py
```

## Build and test the Python wheel

In the activated Python 3.13 environment, build the wheel and test the installed module.

```bash
uv pip install maturin
maturin build --locked --release -m python-api/Cargo.toml
uv pip install --reinstall target/wheels/nextmini_py-*.whl
python python-api/tests/smoke.py
```

The smoke test imports `nextmini_py`, writes and freezes a packet, and checks the read-only buffer. For local iteration, use `maturin develop --locked --release -m python-api/Cargo.toml`. See the [Python API](/docs/python-api) for usage.

## Run the controller and dataplane

Prepare a [controller configuration](/docs/config/controller) named `config.toml` in the working directory. Point `[db]` at a disposable PostgreSQL database. The development helper `./utils/start-database.sh` starts one that matches the default user, password and database name. The controller keeps the experiment across restarts.

```bash
cargo run --locked -p controller
```

To apply a different set of routes or flows, use a new database or stop the controller and run `cargo run --locked -p controller -- --reset-db` once. This drops and recreates the controller tables and erases the previous results.

In a separate terminal, use a [dataplane configuration](/docs/config/dataplane) with the controller address and network interfaces for your environment. Run TUN and namespace workloads inside a privileged Linux container.

```bash
cargo run --locked -p nextmini -- --config-path dataplane/config.toml --node-id 1 127.0.0.1:3000
```

See [Testing multicast](/docs/devel/multicast) for an end-to-end Docker scenario.

## Check documentation

```bash
cd docs
bun install --frozen-lockfile
bun run types:check
bun run build
```

CI runs the first two commands. Use `bun dev` to preview changes. The separate `bun run lint` command runs Biome.
