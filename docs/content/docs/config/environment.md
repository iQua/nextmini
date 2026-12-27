---
title: "Config Environment Variables"
description: "Lists environment variables that control controller startup, resets, and runtime behavior."
---

| Variable | Description |
|----------|-------------|
| `CONTROLLER_RESET_DB` | Controller DB bootstrap behavior. If unset, reset is enabled (`true`). If set, only exact values `1`, `true`, or `yes` enable reset; any other value disables reset and applies schema without dropping existing data. |
| `RUST_LOG` | Sets the dataplane log filter, for example `RUST_LOG=debug`. The controller uses its own fixed filter and ignores this variable. |
| `PYO3_PYTHON` | Path to Python 3.13 interpreter for `nextmini_py` Rust tests. |
| `DATABASE_URL` | PostgreSQL connection string used by helper scripts such as `utils/start-database.sh` (controller runtime uses `[db]` config fields). |
