---
title: "Connect Tailscale clients"
description: "Join standard Tailscale clients to Nextmini, configure a private relay and check connectivity."
---

The controller lets standard Tailscale clients find and reach one another.
It accepts capability 148 or later. The [testbed](/docs/devel/testbed) uses
Tailscale 1.104.7.

**Every member can see every other member and reach all ports.** Join only
machines you trust. Use a separate test host if you already run Tailscale
on this machine. Two clients with network interfaces can install conflicting
routes for the same addresses.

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
relays = "relays.json"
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

The listener allows 600 connections, including at most 200 unregistered
ones. **At most 600 machines can be online at once.** At either limit a
new connection displaces the oldest unregistered connection from the IPv4
address or IPv6 /64 with the most unregistered connections. If all 600
connections are registered, the listener closes the newcomer.

Each machine can hold one registered connection. When a new connection
registers, the controller closes the previous one for that machine. A
returning client counts as registered from its first valid map request.

The listener allows 10 seconds through the handshake, 8 KiB of headers,
64 KiB per request body and 16 simultaneous HTTP/2 streams per connection.
It pings idle connections every 30 seconds. Failed or cancelled registrations
and map requests with an unknown or mismatched node key incur a one-second
delay. A busy registry returns HTTP 503 with `Retry-After: 1`.

## Configure a private relay

Run your own `derper` and set `relays = "relays.json"` under `[tailnet]`.
Paths are relative to the controller's working directory.

Without `relays`, clients get **no relay and no STUN**. Nextmini never
adds Tailscale's public regions. Even on the same LAN, Tailscale 1.104.7
clients can stay in `Starting` after receiving their addresses and peer
lists. Configure a relay even if you expect a direct path.

Here is a Tailscale DERP map for a relay with a trusted certificate.
Replace the example host name. Allow TCP to the DERP port and UDP to the
STUN port.

```json
{
  "Regions": {
    "999": {
      "RegionID": 999,
      "RegionCode": "lab",
      "RegionName": "Lab",
      "Nodes": [{
        "Name": "999a",
        "RegionID": 999,
        "HostName": "relay.example.com",
        "DERPPort": 443,
        "STUNPort": 3478
      }]
    }
  }
}
```

The controller validates the whole file at startup. Keep it within 1 MiB.
Use unique region IDs from 1 to 65535, matching node region IDs and unique
node names. It also accepts `IPv4`, `IPv6`, `CertName` and `STUNOnly` on
nodes. Set `STUNPort` to `-1` to disable STUN on a relay. For a self-signed
relay certificate, set `CertName` to `sha256-raw:` followed by the 64 lowercase
hex digits of the SHA-256 hash of its DER bytes. Update the pin and restart
the controller when the certificate changes. Unknown fields stop startup.

Set both admission flags on the relay. Use the controller's HTTPS origin
and make sure the relay trusts its certificate.

```sh
derper -hostname relay.example.com \
  -verify-client-url https://control.example.com:8443/verify \
  -verify-client-url-fail-open=false
```

For each new connection `derper` asks the controller whether it knows the
node key. The reply contains only `Allow`. The second flag makes the relay
refuse new connections while the controller is unreachable. Existing relay
connections can continue.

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
`--reusable` allows multiple registrations until expiry. With `--ephemeral`
or an ephemeral client, the controller deletes the node after 30 minutes
without an open map stream. Reconnecting before then cancels removal.
Restarting the controller starts a fresh 30-minute interval for offline
nodes. After removal the client needs a fresh key or a still-valid reusable
key.

Choose a separate user for each owner. Anyone holding a key for a user can
join as that user. A known machine keeps its original user when it presents
the same node identity with another user's key. Run `tailscale logout` on
that machine before joining as another user.

On a dedicated test client running `tailscaled`, pass the path to its copy
of the key file.

```sh
tailscale up --login-server=https://control.example.com:8443 --auth-key=file:/path/to/alice.join
```

## Check connectivity

Issue a second key and join a second client. Run `tailscale ip -4` on
the second client. On the first, check `tailscale status` and run
`tailscale ping` with the second client's address. A direct path shows
an IP address and port. A relayed path shows `via DERP(lab)` for the
example above.

Clients get names such as `laptop.tailnet.internal.` in their maps.
The controller adds a numeric suffix for duplicate names. It does not
configure DNS or serve MagicDNS. Use the assigned addresses for connections.

Query the database named in `[db]` to verify the node.

```sql
SELECT id, name, user_name, ephemeral, created_at
FROM tailnet_nodes ORDER BY id;
```

The controller stores each node's last reported endpoints, discovery key
and home relay. After a restart the first returning client receives its
peers with this information, even before those peers reconnect. The map
shows a node online only while it has an open stream.

If PostgreSQL goes offline, the running controller keeps serving peer maps
and checking relay admission from its in-memory list. Known clients can
reconnect by requesting a map. Clients that need to register must wait for
PostgreSQL. If a commit fails, the controller returns HTTP 503 for new
writes and pauses ephemeral node removal until it can reload the list.

A client with a saved machine and node identity can reconnect with its
spent join key. A fresh Tailscale 1.104.7 client needs its first map to save
the node identity. Restarting it before that map arrives generates a new
node key. The same thing can happen if the connection breaks after the
database commit but before the reply. **Issue a new join key** in either
case. The original registration remains in the database.

A logout request deletes the node. Restarting the controller retains both
nodes and join keys. Running `controller --reset-db` clears both tables
along with the experiment. All clients must then join again.
