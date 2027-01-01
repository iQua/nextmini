---
title: "Environment variables"
description: "The variables that the programs, the tests and the scripts read, with their defaults."
---

Almost everything is set in files. These variables are the exceptions.

## The programs

| Variable | Default | Meaning |
| --- | --- | --- |
| `RUST_LOG` | `info`, in Python `debug` | How much a node writes into its log: `error`, `warn`, `info`, `debug` or `trace`. `nextmini=debug` changes only the lines of Nextmini. If a node can't read the value, it says so and writes no log. The controller ignores the variable and always uses `info`. |
| `CONTROLLER_RESET_DB` | off | `1`, `true` or `yes` [deletes the experiment](/docs/reference/controller#restarts-and-new-experiments) at the start of the controller. Nothing else does. `--reset-db` works regardless of this variable. |

Don't use `RUST_LOG=trace` with an [invite](/docs/run/invites), because the log then contains it.

**Set for your program.** In [namespace mode](/docs/run/own-program), each copy of the program after `--` gets two variables:

| Variable | Meaning |
| --- | --- |
| `NEXTMINI_NODE_ID` | The number of its node |
| `NEXTMINI_CONFIG` | Path of the node file |

## The tools

| Variable | Default | Meaning |
| --- | --- | --- |
| `NEXTMINI_DB_HOST`, `NEXTMINI_DB_PORT` | `localhost`, `5432` | Where the [monitor](/docs/traffic/pytorch) finds the database |
| `NEXTMINI_DB_NAME`, `NEXTMINI_DB_USER`, `NEXTMINI_DB_PASSWORD` | `nextmini`, `pgusr`, `pgpwrd` | Its name, user and password |
| `DATABASE_CONTAINER_NAME` | `nextmini-database` | Name of the container of `utils/start-database.sh` |

## Build and test

| Variable | Default | Meaning |
| --- | --- | --- |
| `DATABASE_URL` | none | PostgreSQL for the [tests of the controller](/docs/extend/build-and-test#include-postgresql-tests). `utils/linux-dev.sh` passes it on. `utils/start-database.sh` reads it from the file `.env` to choose port and password. The controller itself uses [`[db]`](/docs/reference/controller#database-configuration). |
| `PYO3_PYTHON` | the active one | The Python 3.13 with which the module is built |
| `TESTBED_NAME` | `nextmini-testbed-` and a number for the folder | Name of the image, the volume and the containers of the [testbed](/docs/extend/testbed) |
| `TESTBED_OUTPUT` | `testbed/artifacts` | Folder for the results of `./testbed/run bench` |
| `TESTBED_TAILSCALE_VERSION` | the pinned one | Another version of Tailscale for the testbed |
| `NEXTMINI_BIN` | none | The `nextmini` that `utils/test-namespace.py` tests |
| `WG_KERNEL_REQUIRED` | none | If set, the unit tests of WireGuard links fail on a kernel that lacks what they need. Otherwise they test less there. |
