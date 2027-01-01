---
title: "Connect Tailscale clients"
description: "Join Tailscale clients to Nextmini, reach machines by name, use Rex and manage membership."
---

The controller lets standard Tailscale clients find and reach one another.
It accepts capability 148 or later. The [testbed](/docs/extend/testbed) uses
Tailscale 1.104.7 on pull requests and checks the latest stable clients weekly.

**By default, machines joined under the same `--user` can reach each other
on all ports.** Other users' machines are invisible. You can
[set access rules](#set-access-rules) to restrict ports or connect users.

Use a separate test host if you already run Tailscale on this machine.
Two clients with network interfaces can install conflicting routes for
the same addresses.

## What does not work

- Tailscale clients reach Nextmini's own nodes only through
  [one entry node](#reach-nextmini-nodes).
- There is no sign-in with an outside account. A new machine needs a join
  key or [approval from the operator](#join-with-a-login-link).
- A client can use only its own IPv4 and IPv6 addresses. The controller
  offers no subnet routers or exit nodes.
- Access rules cannot select groups, tags or individual machines of users.
  Nextmini does not support Tailscale's legacy `acls`, SSH rules or policy tests.
- A machine cannot renew its key early, and nothing warns its user before
  [the key expires](#let-machine-keys-expire).
- Client requests for other features receive HTTP 501.

## Reach Nextmini nodes

One Nextmini node, the entry, can let the machines of one user reach every
node of the network. For several users, or only some ports,
[write rules for nodes](#write-rules-for-nodes). The machines run the standard
Tailscale client and need no other settings. This example starts with two empty Debian 13 machines on
a trusted network and ends with a `ping` from a Tailscale client.

- `192.168.1.10` runs PostgreSQL, the controller, the relay and node 1, the entry.
- `192.168.1.11` runs node 2. Clients never contact it directly.

Replace both addresses with your own. Without a trusted network, use
[HTTPS](#configure-the-controller) for the controller and
[invites](/docs/reference/controller#node-invites) for the nodes.

1. On `192.168.1.10`, install the tools and build the programs.

   ```sh
   sudo apt-get update
   sudo apt-get install -y build-essential curl git iproute2 iptables openssl postgresql
   curl -fsSL https://sh.rustup.rs | sh -s -- -y
   . "$HOME/.cargo/env"
   git clone https://github.com/iQua/nextmini.git
   cd nextmini
   cargo build --release --locked -p controller -p nextmini
   sudo install target/release/controller target/release/nextmini /usr/local/bin/
   ```

   For the relay, install [Go](https://go.dev/doc/install) 1.27 or later and
   build `derper` in the version of your clients.

   ```sh
   go install tailscale.com/cmd/derper@v1.104.7
   sudo install "$(go env GOPATH)/bin/derper" /usr/local/bin/
   ```

2. Create the database.

   ```sh
   sudo -u postgres psql -c "CREATE USER pgusr PASSWORD 'change-me'"
   sudo -u postgres createdb -O pgusr nextmini
   ```

3. Start the relay in a new directory and leave it running. It writes its own
   certificate there.

   ```sh
   mkdir ~/tailnet && cd ~/tailnet
   derper -a 192.168.1.10:8444 -http-port -1 -stun-port 3478 -c derper.json \
     -hostname 192.168.1.10 -certmode manual -certdir . \
     -verify-client-url http://192.168.1.10:8443/verify -verify-client-url-fail-open=false
   ```

4. In a second terminal, write `relays.json` with the pin of that certificate.

   ```sh
   cd ~/tailnet
   pin=$(openssl x509 -in 192.168.1.10.crt -outform der | sha256sum | cut -d' ' -f1)
   cat > relays.json <<END
   {"Regions": {"999": {"RegionID": 999, "RegionCode": "lab", "RegionName": "Lab", "Nodes": [{
     "Name": "999a", "RegionID": 999, "HostName": "192.168.1.10", "IPv4": "192.168.1.10",
     "DERPPort": 8444, "STUNPort": 3478, "CertName": "sha256-raw:$pin"}]}}}
   END
   ```

5. Save this as `config.toml` in the same directory.

   ```toml
   protocol = "wireguard"
   base_addr = "100.96.0.0"

   [topology]
   n_nodes = 2
   edges = [[1, 2]]

   [routing]
   protocol = "shortest_path"

   [db]
   host = "127.0.0.1"
   port = "5432"
   database = "nextmini"
   user = "pgusr"
   password = "change-me"

   [tailnet]
   listen = "192.168.1.10:8443"
   server_url = "http://192.168.1.10:8443"
   key_file = "tailnet.key"
   relays = "relays.json"
   entry = 1
   entry_user = "alice"
   ```

   The nodes get the addresses `100.96.0.1` and `100.96.0.2`. The Tailscale
   client shows an address and prints it with `tailscale ip` only if it lies
   in `100.64.0.0/10`. The default `10.0.0.0` also works, but these places stay
   empty. The machines' own addresses start at `100.64.0.1`, so use `100.96.0.0`.
   With the default, also in an existing network that only adds `entry`, clients
   send all of `10.0.0.0/17` to the entry, which can hide a home or office network.

6. Issue a join key for `alice`, and start the controller. It warns at the start
   if nobody has a key for `entry_user`, for example after `--reset-db`. You can
   issue the key while it runs.

   ```sh
   (umask 077; controller tailnet-key --user alice --expires 1d > alice.join)
   controller
   ```

7. In a third terminal, save this as `node1.toml` in `~/tailnet` and start node 1.

   ```toml
   controller_addr = "ws://192.168.1.10:3000"
   node_id = 1
   private_network_addr = "192.168.1.10"
   private_network_name = "lab"
   private_network_port = "51820"
   public_network_port = "51820"
   enable_local_interface = true
   ```

   ```sh
   cd ~/tailnet
   sudo nextmini --config-path node1.toml
   ```

8. Copy `/usr/local/bin/nextmini` to the same place on `192.168.1.11`. Save
   the file above there as `node2.toml` with `node_id = 2` and
   `private_network_addr = "192.168.1.11"`. Start it.

   ```sh
   sudo nextmini --config-path node2.toml
   ```

9. [Install Tailscale](https://tailscale.com/download) on a third machine, copy
   `alice.join` to it and join. This also signs the machine out of any other tailnet.

   ```sh
   sudo tailscale up --login-server=http://192.168.1.10:8443 --auth-key=file:alice.join
   ping -c 3 100.96.0.1
   ping -c 3 nextmini-2
   ```

**The entry can read all packets between clients and nodes.** It decrypts them
and encrypts them again. Nodes behind it see each machine under its own address,
from `100.96.128.1` on. They can also open connections to it.

- Only machines of `entry_user` see the entry. They cannot reach each other
  through it, nor other addresses on its network. All ports of all nodes are open to them,
  unless you [write rules](#write-rules-for-nodes).
- Without `relays` in `[tailnet]`, `tailscale ping` to the entry needs `--icmp`.
- The names are `nextmini-N` and `nextmini-N.tailnet.internal`. Do not give a
  machine of the same user such a name.
- Nodes use the numbers from 1 to 32767. The upper half of the subnet belongs to
  the machines of all users, 32766 at once. When all are taken, `tailscale up` prints
  an error until you [remove a machine](#list-and-remove-machines).
- After a restart of a machine that sends nothing itself, nodes can need about
  six seconds to reach it again.
- A removed or expired machine loses access within seconds. If the entry has lost
  the controller, this happens when it reconnects. Until then, its connections continue.
- After a restart of the controller, clients can lose the entry for a few
  seconds, until it has reconnected.
- Machines without a direct way to the entry [use the relay](#reach-the-entry-over-the-relay).

Only Linux clients with version 1.104.7 were tested.

### Reach the entry over the relay

Your entry is behind the router of your home, and no port is open there. Or the
network of a hotel lets no UDP through. Machines still reach the entry if
`relays` is set, as in the example above: the entry connects to the relay by
itself, and both sides meet there. You need no other setting. The controller and
the relay must have addresses that the entry and all machines can reach.

To see which way a machine uses, ping the entry with the Tailscale client.

```sh
tailscale ping --until-direct=false 100.96.0.1
```

```text
pong from nextmini-1 (100.96.0.1) via DERP(lab) in 2ms
```

An address instead of `DERP(lab)` means that the packets go directly over UDP.
A machine tries that all the time and changes by itself, without an interruption
of its connections. The entry also takes the relay if a machine has sent it nothing
directly for 15 seconds, because a NAT may have closed the way.

**The relay sees which machine talks to the entry and how much, but no content.**
[Access rules](#write-rules-for-nodes) count over the relay too.

- The entry uses only the relay region with the lowest number. Give all machines
  one region. A machine at home in another region can't be reached from a node
  until it sends something itself.
- The links between Nextmini nodes don't use the relay. If the entry is behind a
  NAT and its neighbors are not, use WireGuard links.
- Without `relays`, a machine needs an IPv4 path to the UDP port of the entry. If a
  NAT is between them, the machine must send first.
- If you add `relays` later, restart the entry, so that all machines learn of it.
- The entry checks the certificate of the relay against its pin in `relays.json`.
  Without a pin, it accepts only certificates of public authorities such as Let's Encrypt.

**Update and restart the entry before the controller.** An entry from before this
function can't read the message about the relay and loses the controller.

### Use other links

The entry works with every kind of links between the nodes. A client's own link
to the entry is always encrypted WireGuard. Clients dial this UDP port of the entry:

| Links | Port for clients |
| --- | --- |
| WireGuard, also with `wireguard_encryption = false` | The port of the links. The controller refuses `entry_port`. |
| TCP | The number of the link port, but over UDP. Set `entry_port` in `[tailnet]` for another one. |
| QUIC | `entry_port`, which you must set. |

- With QUIC, `entry_port` must differ from the entry's `private_network_port` and
  `public_network_port`, and from `max_server_port` if a node uses split TCP.
  Otherwise the entry or the controller stops at the start and names both settings.
- Relays between the nodes can also read the clients' packets, except on encrypted
  WireGuard links.
- With TCP links or `wireguard_encryption = false`, anyone on the way between two nodes
  can read the clients' packets.
- With TCP links, anyone who can reach the port of a node can take the place of another
  node. They can then read the clients' packets and send packets in the name of nodes
  and clients. With `wireguard_encryption = false`, someone who forges the address of a
  node can send such packets. Use these links only in a network that you trust.
- A node's [split TCP](/docs/extend/node#split-tcp) proxy reaches the nodes, but not the clients.
- The entry cannot have `operating_mode = "max"`, and the controller refuses that. Other
  nodes can. They then use a TCP connection for each connection of a client, without a
  limit on their number, and close it [after some silence](/docs/extend/node#max-mode).
- `entry_port` works only together with `entry`. Otherwise the controller refuses it.
- In [namespace mode](/docs/run/namespace-mode), the address of the entry exists only on
  that machine. Clients on other machines reach it [over the relay](#reach-the-entry-over-the-relay).
  For that, set `auto_enable_ip_forward = true` and `auto_add_nat = true`, and on a machine with
  Docker also `auto_add_forward_rules = true`.

## Configure the controller

In the controller's `config.toml`, check the [PostgreSQL settings](/docs/reference/controller#database-configuration)
under `[db]` (`host`, `port`, `database`, `user` and `password`). Add the
following section with a port separate from the controller's WebSocket
port. Without `[tailnet]` the listener stays off and `controller tailnet-key`
refuses to issue keys.

```toml
[tailnet]
listen = "0.0.0.0:8443"
server_url = "https://control.example.com:8443"
key_file = "/var/lib/nextmini/tailnet.key"
tls_cert = "/etc/nextmini/cert.pem"
tls_key = "/etc/nextmini/key.pem"
relays = "relays.json"
login = "off"
```

Keep the controller and relay names outside `tailnet.internal`, which
clients reserve for MagicDNS. Provide a PEM certificate chain for the
host in `server_url` and run `chmod 600` on the matching PEM private key.

If a private CA signed the controller certificate, install the CA certificate
in the system trust store on clients and the relay. On Linux you can also
set `SSL_CERT_FILE` to the path of the PEM bundle in the environment of
both `tailscaled` and `derper`. Without that trust, `tailscale up` can hang
silently. Check the `tailscaled` log for the certificate error. A relay
that cannot verify the controller refuses all new connections with the
admission flags below.

Create the directory for `key_file` before startup and allow only the
controller account to write there. The first start creates the file,
which holds the controller's Noise identity. Back it up separately from
PostgreSQL and keep it across restarts. Restrict access with `chmod 600`.
Restore a damaged file from a trusted backup. Delete an empty file only
if no client has joined yet.

With `login = "off"` on an isolated, trusted network, you can omit both TLS
settings and use HTTP with a private IP address, loopback or `localhost`.
A DNS name that resolves to a private address does not qualify. After an
outage, the client can switch to HTTPS on port 443 for other hosts. On
plain HTTP, anyone who can alter the initial key lookup can impersonate
the server and read join keys.

## Configure a private relay

Without `relays`, clients get **no relay and no STUN**. Even on the same
LAN, Tailscale 1.104.7 clients can stay in `Starting` after receiving their
addresses and peer lists. Configure a relay even if you expect a direct path.

Nextmini never adds Tailscale's public relay regions. The stock client
still contacts `log.tailscale.com` at startup and can ask Tailscale's
public servers to resolve the controller's name if the initial HTTP
connection fails. For the HTTPS setup above, set `TS_FORCE_NOISE_443=1`
in the daemon's environment to skip that HTTP attempt and start
`tailscaled --no-logs-no-support` to disable log uploads. Even with both
settings, clients still ask Tailscale's public servers for the controller's
name when the controller is unreachable or its name fails to resolve.

Choose one of the following `derper` commands. Replace the host names
and allow TCP port 443 for DERP and UDP port 3478 for STUN. With a public
name, this command uses Let's Encrypt and also listens on TCP port 80.

```sh
derper -hostname relay.example.com \
  -verify-client-url https://control.example.com:8443/verify \
  -verify-client-url-fail-open=false
```

For a self-signed relay, first put `relay.example.com.crt` and
`relay.example.com.key` in `DIR`. From that directory, compute the
certificate pin before writing `relays.json`.

```sh
openssl x509 -in relay.example.com.crt -outform der | sha256sum
```

Start the relay with the path to that directory in place of `DIR`.

```sh
derper -hostname relay.example.com -certmode manual -certdir DIR -http-port -1 \
  -verify-client-url https://control.example.com:8443/verify \
  -verify-client-url-fail-open=false
```

For each new connection `derper` asks the controller whether it knows the
node key. The reply contains only `Allow`. Keep both admission flags so
the relay refuses new connections while the controller is unreachable.
Existing relay connections can continue. The relay admits every registered
machine. The destination client's packet filter decides which connections
to accept, whether packets arrive directly or through the relay.

Save the DERP map as `relays.json` in the controller's working directory.
For a self-signed relay, add `"CertName": "sha256-raw:HEX"` to the node,
replacing `HEX` with the 64 lowercase hex digits from `sha256sum`.
Update the pin and restart the controller when the certificate changes.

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
nodes. Set `STUNPort` to `-1` to disable STUN on a relay. Unknown fields
stop startup.

## Issue a key and join

Start `controller` in the directory containing `config.toml`. From the
same directory, issue a key while the controller runs. Store the output
in a new, private file and transfer it securely to the intended client.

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
nodes. After [removal](#list-and-remove-machines), join again with a valid
key or a new login link.

Choose a separate user for each owner. Anyone holding a key for a user can
join as that user. A known machine keeps its original user when it presents
the same node identity with another user's key. Run `tailscale logout` on
that machine before joining as another user.

On a dedicated test client running `tailscaled`, pass the path to its copy
of the key file.

```sh
tailscale up --login-server=https://control.example.com:8443 --auth-key=file:/path/to/alice.join
```

## Join with a login link

Set `login = "operator"` under `[tailnet]` and restart `controller`. Links
require HTTPS. Join keys work in both modes and are required by default
(`"off"`). Invalid keys never produce a link. On the new machine, start
`tailscaled` and leave this command running.

```sh
tailscale up --login-server=https://control.example.com:8443
```

**Opening the link grants no access.** Use a browser that trusts the
controller certificate. Anyone can claim the displayed machine name.
As the operator, verify the requester and the ID over a trusted channel.
In the directory containing `config.toml`, run the command on the page
with the full hexadecimal ID and the owner's name, such as `alice`.

```sh
controller tailnet-approve ID --user NAME
```

The command prints the reported name. The client joins automatically.
Keep client logs private as they can contain the link.

Links work once and expire in five minutes. Verify any replacement link.
At most one login per machine and 200 in total can wait. At capacity
the oldest request from the busiest [network](#listener-limits) goes first.

## Let machine keys expire

Each machine holds a node key that proves its identity. By default it is
valid until you [remove the machine](#list-and-remove-machines). To require a
new approval after 90 days, add this line to the existing `[tailnet]` section
of `config.toml` and restart `controller`.

```toml
node_key_days = 90
```

Use a whole number from 1 to 3650. The time starts when a machine joins or
is approved again. Reconnecting does not extend it. Machines that joined
without this setting stay without a limit. If you change or remove the
setting, dates that are already set still apply.

**At the deadline the machine loses access.** Its peers drop it at once,
even if PostgreSQL is offline. The relay refuses new connections from it, but
[an existing relay connection](#list-and-remove-machines) can stay open. The
machine keeps its name, addresses and owner for its return.

Tailscale gives no warning, but `tailscale status --json` contains the date
as `KeyExpiry`. After the deadline `tailscale status` on the machine changes
to `Logged out.`, with version 1.104.7 about ten seconds later. Version 1.106.6
changes at once and also says that the device "has been removed from the tailnet".
Clients check the date with their own clock too, so keep it correct.

To bring the machine back, wait for `Logged out.` Before that, `tailscale up`
can exit without doing anything. Then [issue a join key](#issue-a-key-and-join)
for the same `--user` and run this command on the machine.

```sh
tailscale up --login-server=https://control.example.com:8443 --auth-key=file:/path/to/alice.join
```

If you set `login = "operator"`, you can omit `--auth-key` and approve
[the link](#join-with-a-login-link) for the same user instead.

Only the original owner counts. A key of another user is refused with
`Invalid or expired auth key` and stays usable. If you approve the link for
another user, the machine shows a new link. To change the owner, run
`tailscale logout` on the machine and join again.

For a server that should stay reachable, remove the limit. Use its short
name from `controller tailnet-nodes`.

```sh
controller tailnet-nodes --no-expiry laptop
```

The running controller applies this at once. **If the key has already expired,
the machine gets its access back** without a new approval, usually within
30 seconds. An offline [ephemeral machine](#issue-a-key-and-join) is still
deleted after 30 minutes, also with an expired key.

## Set access rules

**A policy file replaces the default same-user rule.** Only the connections
you grant are allowed, even between two machines you own.

For example, to let Alice connect to Bob on TCP port 443 and let each user
reach their own machines on all ports, add this line to the existing
`[tailnet]` section of `config.toml`.

```toml
policy = "policy.json"
```

Save this JSON as `policy.json` in the directory where you start the controller.

```json
{
  "grants": [
    {"src": ["alice"], "dst": ["bob"], "ip": ["tcp:443"]},
    {"src": ["autogroup:member"], "dst": ["autogroup:self"], "ip": ["*"]}
  ]
}
```

Alice can start a connection to Bob on TCP 443. Bob can reply. To let Bob
start a connection to Alice, add a grant in the other direction.

- `src` lists who can start a connection. Use exact, case-sensitive user
  names as given to `tailnet-key --user` or `tailnet-approve --user`, `"*"` for all machines, or
  `"autogroup:member"` for all user-owned machines. In Nextmini every
  machine belongs to a user. You can name a user before they join.
- `dst` lists the destinations. Use exact user names, `"*"` for all machines
  or `"autogroup:self"` for machines owned by the connecting user.
  With `"autogroup:self"`, use names or `"autogroup:member"` in `src`.
  The controller rejects `"*"` as a source in that grant.
- `ip` lists the allowed protocols and destination ports. Use `"tcp:443"`
  or `"udp:53"` for one port, `"tcp:80-90"` or `"udp:5000-5010"` for an
  inclusive range, or `"*"` for all TCP and UDP ports and ICMP.
  Port numbers must be between 1 and 65535.

To name a user in a rule, choose a user name without `:`, `/` or `*`.
An IP address cannot serve as a user name in a rule.

Grants add up. If either direction is allowed, both machines receive each
other's public key, name, addresses and user profile. Other machines stay
out of the peer list and MagicDNS.

Allowing even one TCP or UDP port also lets ordinary `ping` through in
that direction. A successful ping does not tell you which ports are open.

Restart the controller after each edit. It checks the entire file at startup.
Missing files, empty lists, unknown fields and unsupported selectors stop
startup. To restore the default, remove the `policy` setting and restart.
Clients apply the new rules when they reconnect to the controller. If the
machines remain peers, an established TCP connection can stay open after
you remove its port. Test the change with a new connection.

### Write rules for nodes

Alice runs a web server on node 2, and both Alice and Bob want to open it from
their laptops. Only Alice may log in there over SSH. Node 2 also sends its logs to
port 514 of Alice's laptop. How do you write that?

With an [entry node](#reach-nextmini-nodes), a rule names a node by its address.
In the `[tailnet]` section of the example there, replace the line `entry_user = "alice"`.

```toml
policy = "policy.json"
```

Save this as `policy.json` in the same directory.

```json
{
  "grants": [
    {"src": ["alice", "bob"], "dst": ["100.96.0.2"], "ip": ["tcp:443"]},
    {"src": ["alice"], "dst": ["100.96.0.2"], "ip": ["tcp:22"]},
    {"src": ["100.96.0.2"], "dst": ["alice"], "ip": ["udp:514"]}
  ]
}
```

**With a policy, the grants alone decide who may use the entry.** The controller
refuses `entry_user` beside `policy`, and it refuses `entry` without one of the two.
Alice's own machines now need the grant with `"autogroup:self"` from above to reach each other.

- An address or a prefix in `src` or `dst` names nodes. `"100.96.0.0/17"` names all
  nodes of this network. The controller refuses addresses outside this range.
- `"*"` also includes all nodes. `"autogroup:member"` and `"autogroup:self"` do not.
- Each grant needs a user on one side. Nodes always reach each other.
- A user without a grant to or from a node does not see the entry. The others see
  it as `nextmini-1`, and get the names of only those nodes that their grants name.
- Without a grant to open connections, a machine can still answer a node that opens one.

**Update and restart the entry before you set `policy`.** An entry from before these
rules cannot read them. It loses the controller, and the clients that it already knows
keep access to all nodes until it restarts.

After you edit the file, restart the controller. The entry uses the new rules as
soon as it has reconnected, and keeps the old ones until then.

| What you removed | Open TCP connections | New connections |
| --- | --- | --- |
| One port of a node | continue | fail |
| The last grant between a user and a node | stop | fail |

UDP stops in both cases. A machine can still answer UDP packets that a node sends by a grant.

A refused connection gets no answer and ends with a timeout. To find the reason,
look for `not allowed by the access rules` in the log of the entry. The line names
the machine, the node and the port. Here Bob's laptop tried SSH. It has the address
`100.64.0.2` and is `100.96.128.2` for the nodes:

```text
WARN nextmini::node::network::wireguard::filter: Dropped packet drops=1 reason="not allowed by the access rules" source=100.96.128.2 destination=100.96.0.2 port=22
```

The entry writes at most two such lines per second, and `drops` counts all packets
that it has dropped. What a node may not open towards a machine is refused by that machine
itself. The entry can then show a line without a port, from the machine to the node.

## Reach a machine by name

Join a second client under the same `--user` or grant access between the two users.
Run `tailscale ip -4` on the second client. On the first, check
`tailscale status` and run `tailscale ping` with the second client's
address. A direct path shows an IP address and port. A relayed path
shows `via DERP(lab)` for the example above.

MagicDNS resolves names from your peer list. A peer can take a local
machine's short name, such as `laptop`. Use `laptop.tailnet.internal` to
select the tailnet machine.
Other names use the existing resolvers.
To keep system DNS unchanged, pass `--accept-dns=false` to `tailscale up`
when joining or run `tailscale set --accept-dns=false` after joining.

To change the name, run `tailscale set --hostname=laptop` on the machine
you want to rename. Names are unique across all users. If another user
already has `laptop`, your machine can receive `laptop-1`. The machine
and its peers learn the assigned name. The old name stops resolving to
that machine.

## Use Rex between machines

Join both machines under the same `--user`. If you set a policy, allow
TCP port 7297 between them for the example below.
Rex accepts that owner's machines by default. **Anyone who can join as
that user can run commands on the user's Rex servers.**

Once `tailscaled` is running and connected on the first machine, start
Rex alongside it and check the listener.

```sh
rex server start --extra-listen tailnet://:7297
rex server status
```

On the second machine, use the first machine's address or MagicDNS name.

```sh
rex -S 100.64.0.1:7297 whoami --json
rex -S laptop:7297 whoami --json
```

Avoid `rex server start --tailscale`. Its built-in node needs an HTTPS
certificate that Nextmini does not issue. It consumes a single-use key
and leaves a machine in the list. Check the assigned name with
`controller tailnet-nodes`. If it is `rex`, run
`controller tailnet-nodes --remove rex` and issue a fresh key for the
standard Tailscale client.

## List and remove machines

Run `controller tailnet-nodes` in the directory containing `config.toml`.
It reads PostgreSQL directly and lists machines for **all users**. Each
row shows the name, IPv4 and IPv6 addresses, user, ephemeral flag, join
time and last known home relay. It does not show when a key expires.
The database has no online status. Check `tailscale status` on a client
to see which peers are online.

To remove a machine, use its short name from the list.

```sh
controller tailnet-nodes --remove laptop
```

The command deletes the registration and notifies the running controller.
The controller closes the machine's map stream and tells peers to forget
it. New map requests with the old node key receive HTTP 404. The relay
refuses new connections from that machine. **An existing relay connection
stays open until the client or relay disconnects.** Removal leaves reusable
join keys valid until expiry. Joining again creates a new registration
with new addresses. If the client still has its old registration, request
a new [login link](#join-with-a-login-link) with this command.

```sh
tailscale up --login-server=https://control.example.com:8443 --force-reauth
```

## Restarts and outages

The controller stores each node's last reported endpoints, discovery key
and home relay. After a restart the first returning client receives its
peers with this information, even before those peers reconnect. The map
shows a node online only while it has an open stream.

If PostgreSQL goes offline, the running controller keeps serving peer maps
and checking relay admission from memory. A restarted `tailscaled`
registers before requesting a map. It can reconnect during the outage if
its machine key, node key and host name all match the controller's list
and its key has not expired.
New machines, changed identities, renames and logouts need PostgreSQL.
For an unchanged machine, the controller shares new endpoints and
discovery keys from memory. It returns HTTP 503 for these reports so the
client retries until PostgreSQL can save them. If a commit fails, the
controller pauses writes and ephemeral removal until it can reload.

After 60 seconds without a notification, the controller checks the
listening connection for up to 10 seconds. It reloads the list after a
successful check or after reconnecting. A silent disconnect can delay
removal by up to 70 seconds plus the time to reconnect and reload.

If the controller itself is down, a restarted client must wait for it.
Nextmini omits `cache-network-maps` so a client cannot restart with a
saved peer list that still trusts a removed machine.

A pending login retries after either service restarts. If the approval
reply is lost, the client reconnects to the same registration.

A client with a saved machine and node identity can reconnect with its
spent join key. A fresh Tailscale 1.104.7 client saves that identity on
its first map. **Issue a new join key** if it restarts before that map
or loses the initial key-based registration reply. The original row remains.

A logout request deletes the node. Restarting the controller retains
nodes, join keys and pending logins. Running `controller --reset-db` clears
all three tables along with the experiment. All clients must then join again.

## Listener limits

The listener allows 600 connections, of which at most 200 can be
unregistered. Clients waiting for approval count as unregistered.
**At most 600 machines can be online at once.** At either limit a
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
delay. A busy registry returns HTTP 503. It omits `Retry-After: 1` for
registrations, with a join key or a link, so that `tailscale up` keeps trying.
