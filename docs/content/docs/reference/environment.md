---
title: "Config environment variables"
description: "Lists environment variables for database resets, logging, tests and helper scripts."
---

| Variable | Description |
|----------|-------------|
| `CONTROLLER_RESET_DB` | The controller keeps existing data by default. Only the exact values `1`, `true` and `yes` request a reset. The `--reset-db` flag always resets the controller tables, even if this variable is unset or set to `false`. |
| `RUST_LOG` | Sets the dataplane log filter, for example `RUST_LOG=debug`. The controller uses its own fixed filter and ignores this variable. The dataplane image sets `info`. See below for the default. |
| `PYO3_PYTHON` | Path to Python 3.13 interpreter for `nextmini_py` Rust tests. |
| `DATABASE_URL` | PostgreSQL connection string for the controller's SQLx tests, which `utils/linux-dev.sh` forwards to its container. `utils/start-database.sh` reads it from the repository's `.env` to choose the port and password. The controller itself uses the `[db]` fields. |
| `DATABASE_CONTAINER_NAME` | Container name for `utils/start-database.sh`. The default is `nextmini-database`. |
| `TESTBED_NAME`, `TESTBED_OUTPUT` | Name and benchmark output directory for the [testbed](/docs/extend/testbed). |

Set `RUST_LOG=info` when you run a dataplane binary that you built yourself. Without it, the default depends on the build. `cargo run -p nextmini` and `cargo build -p nextmini` produce a binary that logs at `INFO`. After `cargo build --workspace` the same binary logs only errors, because the Python bindings enable another log filter for the whole build. In Python the default is `debug`.
