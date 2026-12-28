---
title: "Bare-metal deployment"
description: "Run the controller and four QUIC nodes on dedicated Linux hosts."
---

The controller runs on a Linux host with Docker for PostgreSQL. Each node runs the same Linux release binary on a separate host with TUN support. Use a trusted, isolated lab network. Deployment over SSH, QUIC connectivity and the optional ring workload were not run on physical hosts.

## Prepare the hosts

Run these commands from the repository root on the controller host. Use the [development toolchain](/docs/devel). Keep `examples/bare-metal/controller/` across deployments because it holds `signer.pem`. Only the controller needs that file. Build for the architecture of the target hosts.

```bash
umask 077
cargo build --locked --release -p controller -p nextmini
```

Configure SSH access to your own machines and verify their host keys first. The scripts use your SSH configuration. Nodes need permission to run the dataplane with `sudo`. Use `-i` on both node scripts if `sudo` needs a terminal.

1. In `examples/bare-metal/dataplane/hosts.txt`, replace all the documentation addresses. Each row is `node_id|user@host|IPv4`. Use node IDs 1 through 4. The last field is the address the other nodes can reach on UDP port 8080.
2. In `examples/bare-metal/controller/config.toml`, set `require_invite = true` before the first table. Keep `n_nodes` equal to the number of hosts. Match `[db]` to the disposable local database in the repository's `.env`. The default host is `127.0.0.1`.
3. Generate the invite from the controller directory in a private terminal. The command prints the signer path separately. Keep `signer.pem` on this host.

   ```bash
   chmod 600 examples/bare-metal/dataplane/node.toml
   (cd examples/bare-metal/controller && ../../../target/release/controller invite)
   ```

4. In `examples/bare-metal/dataplane/node.toml`, set `controller_addr` to the reachable address, for example `wss://192.0.2.9:3000`. Set `invite` to the complete output line in double quotes. Keep these local edits out of Git. The deployment script copies this one file to all four hosts over SSH.

The nodes must reach TCP port 3000. The [invite](/docs/config/controller#node-invites) protects their controller connection. All four nodes trust one another and can claim any free number. If you lose the signer or the line leaks, issue a new line with a new signer, update `node.toml` and redeploy every node.

## Start and verify

The controller script invokes `utils/start-database.sh` and waits for PostgreSQL before launching `target/release/controller`. The helper can reuse the development database. For a different topology or route set, point `[db]` at a fresh database before starting the controller. Check the listener before starting nodes.

```bash
examples/bare-metal/controller/deploy.sh
grep 'controller is now listening' examples/bare-metal/controller/controller.log
```

When the listener is ready, deploy the nodes. Each node runs in `~/nextmini-node` on its host. Check for a readiness message from each node, then ping `10.0.0.2` from node 1.

```bash
examples/bare-metal/dataplane/deploy.sh
grep 'local topology is ready' examples/bare-metal/controller/controller.log
```

## Stop

Use the same checkout and host list. Each stop script checks the recorded process ID, executable, working directory and start time before sending a signal. Keep the binaries in place until shutdown.

```bash
examples/bare-metal/dataplane/stop.sh
examples/bare-metal/controller/stop.sh
```

The database stays available to other development runs. If this run started the default database and it is no longer needed, stop it by its labeled container ID.

```bash
db=$(docker ps -q --filter 'name=^/nextmini-database$' --filter 'label=org.nextmini.database=development')
if [ -n "$db" ]; then docker stop "$db"; fi
```
