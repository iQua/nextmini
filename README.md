# Nextmini

[![CI](https://github.com/iQua/nextmini/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/iQua/nextmini/actions/workflows/ci.yml)

Nextmini is a network emulator for experiments with real applications. A Rust controller distributes routes and collects results in PostgreSQL. Dataplane nodes give applications a virtual IP interface and carry traffic between nodes over TCP, UDP, WireGuard or QUIC. You can change the topology, routing and scheduling, or drive the dataplane from [Python](docs/content/docs/python-api.md).

## Quick start

Use a Linux Docker engine with Compose v2 and access to `/dev/net/tun`. On macOS, use a Docker VM that provides TUN. From a fresh checkout, run the same command as CI.

```sh
./examples/simple/quick-start.sh
```

The first run compiles the controller and dataplane. It starts a disposable database and three nodes on an internal Docker network. Node 1 pings `10.0.0.2` and `10.0.0.3` through its `utun` interface. Look for replies from both addresses. The script tears down its own Compose project on exit. It publishes no host ports.

To keep the nodes running and try an application, follow the [interactive example](docs/content/docs/examples/local/simple.md).

## Platforms

| Environment | What you can run |
| --- | --- |
| Linux or macOS | Build and test the Rust workspace, run the controller with PostgreSQL, and use the Python bindings with the local interface disabled. |
| Docker on Linux or macOS | Run the quick start. Only the node containers need TUN and `NET_ADMIN`. The [end-to-end testbed](docs/content/docs/devel/testbed.md) uses a privileged Linux container. |
| Linux hosts | Run [network namespace experiments](docs/content/docs/examples/networking/namespace.md), traffic control and host-network deployments. Linux supports zero-copy splice. Other platforms copy data. |

Use an isolated lab network. The default TCP and UDP links carry application data in clear text.

The controller keeps the experiment across restarts. To apply new routes or flows, use a fresh database or run `controller --reset-db` once against a disposable database. A reset erases the controller tables, including results.

See the [documentation](docs/content/docs/index.mdx), [configuration reference](docs/content/docs/config/index.md) and [build and test guide](docs/content/docs/devel/index.md).

## Licence

Nextmini is licensed under the [GNU Affero General Public License, version 3 only](LICENSE) (`AGPL-3.0-only`).

## Citation

Please cite the [Nextmini paper](https://iqua.ece.toronto.edu/papers/nextmini.pdf):

```bibtex
@inproceedings{zhang2026nextmini,
  author    = {Xindan Zhang and Shengwen Chang and Baochun Li},
  title     = {{Nextmini: A New Research Testbed for Network Emulation and Experimentation}},
  booktitle = {Proceedings of the IEEE International Conference on Computer Communications (INFOCOM)},
  address   = {Tokyo, Japan},
  month     = may,
  year      = {2026}
}
```

To make an experiment repeatable, also cite the software revision you used. Get the commit with `git rev-parse HEAD` and replace `COMMIT` below.

```bibtex
@software{nextmini,
  author  = {{Nextmini contributors}},
  title   = {Nextmini},
  url     = {https://github.com/iQua/nextmini},
  version = {COMMIT}
}
```
