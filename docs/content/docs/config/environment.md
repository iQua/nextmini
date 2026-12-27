---
title: "Config Environment Variables"
description: "Lists environment variables that control controller startup, resets, and runtime behavior."
---

| Variable | Description |
|----------|-------------|
| `CONTROLLER_RESET_DB` | The controller keeps existing data by default. Only the exact values `1`, `true` and `yes` request a reset. The `--reset-db` flag always resets the controller tables, even if this variable is unset or set to `false`. |
| `RUST_LOG` | Sets the dataplane log filter, for example `RUST_LOG=debug`. The controller uses its own fixed filter and ignores this variable. |
| `PYO3_PYTHON` | Path to Python 3.13 interpreter for `nextmini_py` Rust tests. |
| `DATABASE_URL` | PostgreSQL connection string used by helper scripts such as `utils/start-database.sh` (controller runtime uses `[db]` config fields). |
