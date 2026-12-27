---
title: "Register Tailscale clients"
description: "Configure an optional controller listener, issue join keys, and check registration in PostgreSQL."
---

The controller accepts registrations from standard Tailscale clients using
capability 148 or later. The testbed uses Tailscale 1.104.7. The controller
does not serve network maps yet. **Peers cannot see or reach one another.**

## Configure the controller

Add this section to the controller's `config.toml`. Leave it out to keep the
listener off. Use a separate port from the controller's WebSocket port.

```toml
[tailnet]
listen = "0.0.0.0:8443"
server_url = "https://control.example.com:8443"
key_file = "/var/lib/nextmini/tailnet.key"
tls_cert = "/etc/nextmini/cert.pem"
tls_key = "/etc/nextmini/key.pem"
```

Set `server_url` to the address clients use. Provide a PEM certificate chain
for that host and the matching PEM private key. Clients must trust the
issuer. Run `chmod 600` on the private key and keep the controller's data
directory writable only by the controller account.

The first start creates `key_file`, which holds the controller's Noise
identity. Back it up separately from PostgreSQL. Keep the same file across
restarts. If the file is empty, restore it from backup or delete it if no
client has joined yet. Restore any other damaged file from a trusted backup.
If startup reports unsafe permissions, restrict access to the owner.

For an isolated, trusted network, you can omit both TLS settings and use
an HTTP URL with a private IP address, a loopback address or `localhost`.
A DNS name that resolves to a private address does not qualify. After an
outage, the client can switch to HTTPS on port 443 for other hosts. On
plain HTTP, anyone who can alter the initial key lookup can impersonate
the server and read join keys.

The listener limits HTTP/2 bodies to 64 KiB, pings idle clients every 30
seconds and allows 600 connections, at most 200 unregistered. At either
limit it displaces the oldest unregistered connection from the IPv4 address
or IPv6 /64 with the most unregistered connections (the displaced client
simply reconnects), or closes the newcomer if all 600 are registered.

## Issue a key and join

Run the command from the directory containing the controller's
`config.toml`. The controller can stay running. Store the output in a new,
private file and transfer it securely to the intended client.

```sh
umask 077
controller tailnet-key --user alice > alice.join
```

The command writes the key once to standard output. PostgreSQL holds only
its hash. By default the key admits one node and expires in one hour.
`--expires` takes a positive integer followed by `s`, `m`, `h` or `d`.
`--reusable` allows multiple registrations until expiry. `--ephemeral`
marks new nodes for removal after they go offline. Automatic removal is
not implemented yet. Once enabled, an ephemeral node away longer than the
limit needs a reusable key to return automatically.

Choose a separate user for each owner. Anyone holding a key for a user can
join as that user. A known machine keeps its original user when it presents
the same node identity with another user's key. Run `tailscale logout` on
that machine before joining as another user.

On a dedicated test client running `tailscaled`, pass the path to its copy
of the key file.

```sh
tailscale up --login-server=https://control.example.com:8443 --auth-key=file:/path/to/alice.join
```

## Check registration

Query the database named in `[db]` to verify the node.

```sql
SELECT id, name, user_name, ephemeral, created_at
FROM tailnet_nodes ORDER BY id;
```

After registration, `tailscaled` logs `machineAuthorized=true`. The following
map request returns HTTP 501, so `tailscale up` can keep waiting even when
the database shows the registration.

A client with a saved machine and node identity can reconnect with its
spent join key. A fresh Tailscale 1.104.7 client needs its first map to save
the node identity. Restarting it before that map arrives generates a new
node key. The same thing can happen if the connection breaks after the
database commit but before the reply. **Issue a new join key** in either
case. The original registration remains in the database.

A logout request deletes the node. Restarting the controller retains both
nodes and join keys. Running `controller --reset-db` clears both tables
along with the experiment. All clients must then join again.
