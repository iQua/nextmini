---
title: "Fly.io deployment"
description: "Build the controller and node images and check the IPv4 requirements for a two-node deployment."
---

The controller listens on IPv4 `0.0.0.0:3000`. The TCP nodes also listen on IPv4 and advertise an IPv4 address from `eth0`. There is no controller setting for an IPv6 listener. The default Fly.io private IPv6 network alone cannot connect these services.

**Cloud deployment was not run.** The templates require a private IPv4 path to the controller and between nodes, plus access to `/dev/net/tun` on both nodes. Verify these prerequisites before creating billable resources. Use the [local example](/docs/examples/local/simple) if you only have an IPv6 private network.

## Check the image builds

From the repository root, use the complete Rust workspace as the Docker build context.

```bash
docker build -f examples/flyio/Dockerfile.controller .
docker build -f examples/flyio/Dockerfile.dataplane .
```

## Deployment template

`examples/flyio/controller-config.toml` has two nodes and explicit routes in both directions. Adapt `examples/flyio/node-config.toml` to your reachable IPv4 controller endpoint and node interface. A name that resolves only to an IPv6 address will fail. Keep the database private and use disposable data. Check the database configuration and the provisioning commands together before deployment.

With an authenticated `flyctl` and a suitable network, `bash examples/flyio/deploy.sh` creates a database app, a controller app and two node apps. Choose unused names. The node names append `-node-1` and `-node-2` to the controller name. The script creates temporary configuration files and stops if app creation fails. Check each app with `flyctl status -a APP_NAME` and confirm both nodes report their local topology as ready.

For QUIC, mount a persistent volume at `/app` on the controller and make `/app/config.toml` available there. Keep `/app/signer.pem` on that volume across restarts and replacements. The TCP template does not provision this volume.

## Remove only this deployment

Keep the names of the apps that were actually created, including after a partial deployment. Pass those exact names to `bash examples/flyio/cleanup.sh APP_NAME ...` in node, controller, database order. Confirm each removal separately. Removing the database can destroy data.
