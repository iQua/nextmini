# Spring

Spring sends one file to every worker over several multicast trees. The workers
combine RaptorQ symbols from all trees, so a slow tree can contribute less without
holding up a fixed part of the file.

From this folder, use `uv` with Python 3.13. Planning uses SciPy's HiGHS solver.
The transfer needs Linux, Docker Compose and permission to use `NET_ADMIN` in
containers. The first run builds Nextmini's images.

```sh
uv run plan.py network.json
uv run demo.py network.json plan.json
```

The example packs two trees at 5 and 3 Mbps. The demo sends 8 MiB four ways
and checks every worker's SHA-256. To plan your own network, change the nodes
and directed links in a copy of `network.json`.

Read the [Spring guide](../../docs/content/docs/examples/networking/spring.md)
for the paper by Xindan Zhang and Baochun Li, the measurements in `data/`,
instructions for `replay.py` and `plot.py`, and the wide-area setup. Xindan
Zhang wrote the planner.
