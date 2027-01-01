# Repository Guidelines

## Project Structure & Module Organization

- The workspace includes `messages/`, `dataplane/`, `controller/`, `python-api/`, and `tcp/`. Run commands from the root. Declare shared dependencies in the root `Cargo.toml` and commit updates to the root `Cargo.lock`.
- Control-plane logic and database integration live under `controller/src`, while dataplane actors and flow handling live in `dataplane/src`. The user-space TCP endpoint and the imported Netstack3 core live in `tcp/`. See `tcp/README.md` before updating upstream files.
- Shared message formats sit in `messages/src`.
- The `python-api/` crate builds the `nextmini_py` PyO3 extension that embeds the dataplane; Python drivers in `examples/**` and `tools/**` assume the bindings are installed before they run.
- Operational helpers (Terraform plans, routing calculators, monitoring UIs) live under `tools/`; most are Python-based wrappers over the bindings above.
- Supplemental material is kept in `docs/` (design notes) and `examples/` (scenario templates); reference these before introducing new configuration knobs or demos.

## Build, Test, and Development Commands

- Use Rust 1.100 or newer and CPython 3.13. See `docs/content/docs/extend/build-and-test.md` for setup.
- Use `cargo check --locked -p nextmini` while iterating and `cargo build --locked --workspace` for all five crates.
- Before pushing, run `cargo fmt --all --check`, `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings`, `cargo nextest run --locked --workspace` and `cargo deny --locked check advisories licenses sources`. Before a pull request that changes code, also run `./testbed/run e2e`, because CI doesn't run the end-to-end tests.
- On macOS, use `utils/linux-dev.sh` in place of `cargo` to check Linux code in a privileged Docker container. For example, run `utils/linux-dev.sh nextest run --locked -p nextmini`.
- The development database helper is `./utils/start-database.sh`. The controller reads `[db]` from `config.toml` and keeps its tables by default. Use a disposable database.
- Start the controller with `RUST_LOG=info cargo run --locked -p controller`. The dataplane package is `nextmini`. Run it in Linux for TUN or network namespaces.

## Coding Style & Naming Conventions

- Follow `rustfmt` defaults (4-space indentation, trailing commas, alphabetical imports); never hand-edit formatting that the formatter will revert.
- Modules, files, and functions use `snake_case`; types and traits use `UpperCamelCase`. Constants stay `SCREAMING_SNAKE_CASE`.
- Add tracing via `tracing::{debug, info, warn, error}` instead of `println!`, and keep messages actionable (flow IDs, node IDs, controller IDs).
- Actors own their state and communicate only over channels. Don't share state between tasks with locks or atomics. `clippy.toml` forbids these types, and a test that needs one allows `clippy::disallowed_types` at its module or item.

## Testing Guidelines

- Co-locate tests in the owning module with `#[cfg(test)] mod tests` and use `#[tokio::test]` for async paths such as controller I/O.
- Name tests after the behavior under test (e.g., `reports_flow_finished_for_user_space`) and mirror the crate path when adding files in `tests/`.
- Keep fast-running unit tests in-tree; integration tests that require Postgres or network setup should document prerequisites in comments or the `docs/` tree.
- The default suite needs no database. To include SQLx integration tests, point `DATABASE_URL` at disposable PostgreSQL with permission to create databases and run `cargo nextest run --locked --workspace --features controller/postgres-tests`.

## Python Bindings & Tooling

- In `examples/` and `tools/`, create Python environments with `uv venv` and install dependencies with `uv pip install`. Use `uv venv --python 3.13` where `pyproject.toml` pins CPython 3.13.
- The `python-api/` crate exposes `nextmini_py.Dataplane`, `PacketReceiver`, and frozen buffer helpers. See `docs/content/docs/reference/python-api.md`.
- With CPython 3.13 active, use `uv pip install maturin` and `maturin build --locked --release -m python-api/Cargo.toml`. Install the resulting `abi3-py313` wheel and run `python python-api/tests/smoke.py`. Use `maturin develop --locked --release -m python-api/Cargo.toml` for local iteration.
- Most automation (`examples/pytorch`, `examples/multicast-*`, `tools/monitor`, routing utilities) dynamically imports the module and expects a valid node config path; keep those hooks intact when extending the scripts.
- When writing new Python helpers, reuse the buffer adapters in `python-api/src/buffer.rs` and register flows via `Dataplane::register_receiver_*` instead of rolling bespoke socket glue—this keeps behavior aligned with the Rust dataplane.

## Documentation Tooling

- `docs/` hosts the Fuma docs app. Run `bun install --frozen-lockfile` from `docs/` before editing.
- Run `cd docs && bun dev` for a live docs preview; run `bun run types:check` before publishing documentation updates.

## Commit & Pull Request Guidelines

- Commits follow short, descriptive titles in sentence-style messages with initial capitals and closing periods (e.g., “Fixed user-space flow finished reporting.”); summarize scope, not the workflow.
