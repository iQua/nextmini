---
title: "On your own machines"
description: "The same network without containers: first in a network that you trust, then with a name and a certificate from anywhere."
---

In the containers, everything worked. Now you have a real server and a real laptop. What is different? The steps are the same. But the programs have to be built, the addresses are your own, and somebody outside might listen.

Choose by the place of the control server:

| The control server stands | Address for the machines | Certificate |
| --- | --- | --- |
| in a network that you trust, such as your laboratory, and is used only there | `http://` with a private address, such as `http://192.168.1.10:8443` | none |
| anywhere else | `https://` with a name | one for the name |

Begin with the first one, even if you want the second in the end. Then you only change a few lines.

**Does the laptop use Tailscale already?** To join the new network signs it out of the other one. Two Tailscale programs on one machine also don't go together, because both want to have the same addresses. So take a machine for the first try that doesn't use Tailscale.

## In a network that you trust

You need two machines: a server with Debian 13, here with the address `192.168.1.10`, and the laptop. Replace the address with that of your server wherever it appears. On the server, TCP port 8443 for the control server, TCP port 8444 and UDP port 3478 for the relay must be open for your machines.

1. On the server, install the tools and build the controller. The program `nextmini` is a node. You need it only [for the nodes](#add-nodes).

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

   The relay is Tailscale's own program `derper`. Install [Go](https://go.dev/doc/install) 1.27 or later, and build it in the version of your apps.

   ```sh
   go install tailscale.com/cmd/derper@v1.104.7
   sudo install "$(go env GOPATH)/bin/derper" /usr/local/bin/
   ```

2. Create the database. Choose a password of your own in place of `change-me`, here and in step 5.

   ```sh
   sudo -u postgres psql -c "CREATE USER pgusr PASSWORD 'change-me'"
   sudo -u postgres createdb -O pgusr nextmini
   ```

3. Start the relay in a new folder and leave it running. Its name is an address here, so it makes a certificate for itself and writes it into this folder.

   ```sh
   mkdir ~/tailnet && cd ~/tailnet
   derper -a 192.168.1.10:8444 -http-port -1 -stun-port 3478 -c derper.json \
     -hostname 192.168.1.10 -certmode manual -certdir . \
     -verify-client-url http://192.168.1.10:8443/verify -verify-client-url-fail-open=false
   ```

4. In a second terminal, write the list of relays with [the pin](/docs/tailscale/names#what-the-relay-learns) of this certificate.

   ```sh
   cd ~/tailnet
   pin=$(openssl x509 -in 192.168.1.10.crt -outform der | sha256sum | cut -d' ' -f1)
   cat > relays.json <<END
   {"Regions": {"999": {"RegionID": 999, "RegionCode": "lab", "RegionName": "Lab", "Nodes": [{
     "Name": "999a", "RegionID": 999, "HostName": "192.168.1.10", "IPv4": "192.168.1.10",
     "DERPPort": 8444, "STUNPort": 3478, "CertName": "sha256-raw:$pin"}]}}}
   END
   ```

5. Save this as `config.toml` in the same folder.

   ```toml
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
   ```

6. Make a join key for the laptop, and start the controller. It stays in this terminal.

   ```sh
   (umask 077; controller tailnet-key --user alice --expires 1d > alice.join)
   controller
   ```

7. [Install Tailscale](https://tailscale.com/download) on the laptop, and copy `alice.join` to it in a way that nobody else can read. Then join.

   ```sh
   sudo tailscale up --login-server=http://192.168.1.10:8443 --auth-key=file:alice.join
   tailscale status
   ```

   ```text
   100.64.0.1  laptop  alice  linux  -
   ```

For each further machine, make a new key and repeat step 7. For all commands of the controller, such as `controller tailnet-nodes`, open a terminal on the server and go to `~/tailnet` first, because they read `config.toml` there. What the other pages write behind `docker compose exec controller` works here as it is.

**Why only in a network that you trust?** Without a certificate, the laptop can't check whom it talks to when it comes for the first time. Somebody who can change the traffic can pretend to be your control server, and read the join key. For the same reason, the controller accepts `http://` only for a private address, a loopback address or `localhost`. A name that leads to a private address doesn't count. And with [links in place of keys](/docs/tailscale/join#a-link-in-place-of-a-key), it insists on `https://`.

## Add nodes

The machines can also reach [the nodes of an experiment](/docs/tailscale/reach-nodes). Here, node 1 runs on the server and is the entry. Node 2 runs on another Linux machine, `192.168.1.11`. The laptop never talks to it directly. UDP port 51820 must be open between the two, and TCP port 3000 on the server for node 2. Open UDP port 51820 on the server for the laptop too if you can. If not, for example because a router is in between, the laptop reaches node 1 over the relay. It then needs only the ports of the control server and of the relay.

**Node 1 can read everything between your machines and the nodes, and every node can open every port of Alice's machines.** [Rules](/docs/tailscale/node-rules) can limit the second.

**Whoever reaches port 3000 can join as a node.** In a network that you don't trust, [let only invited nodes join](/docs/run/invites) before you start the first one.

1. On the server, stop the controller with `Ctrl+C`. Put these lines at the beginning of `config.toml`.

   ```toml
   protocol = "wireguard"
   base_addr = "100.96.0.0"

   [topology]
   n_nodes = 2
   edges = [[1, 2]]

   [routing]
   protocol = "shortest_path"
   ```

   Add these two at its end, and start `controller` again.

   ```toml
   entry = 1
   entry_user = "alice"
   ```

2. In a third terminal on the server, save this as `node1.toml` in `~/tailnet`.

   ```toml
   controller_addr = "ws://192.168.1.10:3000"
   node_id = 1
   private_network_addr = "192.168.1.10"
   private_network_name = "lab"
   private_network_port = "51820"
   public_network_port = "51820"
   enable_local_interface = true
   ```

   Start node 1.

   ```sh
   cd ~/tailnet
   sudo nextmini --config-path node1.toml
   ```

3. Copy `/usr/local/bin/nextmini` to the same place on `192.168.1.11`. Save the file above there as `node2.toml`, with `node_id = 2` and `private_network_addr = "192.168.1.11"`. Start it.

   ```sh
   sudo nextmini --config-path node2.toml
   ```

4. On the laptop, call both nodes.

   ```sh
   ping -c 3 100.96.0.1
   ping -c 3 nextmini-2
   ```

## From anywhere

Now the control server gets a name, `control.example.com`, and the relay gets `relay.example.com`. Both names can lead to the same computer. Don't choose names that end with `tailnet.internal`, because the apps use those [for the machines](/docs/tailscale/names).

**Keep TCP port 3000 closed to the Internet.** The controller opens it for nodes on all addresses, even if you have none. Without [invites](/docs/run/invites), whoever reaches it can take the number of a node that is away. If that is the entry, they read everything between your machines and the nodes. If nodes come from outside, set `require_invite = true` before you open the port.

Only these ports must be open for everybody:

| Port | For |
| --- | --- |
| TCP 8443 | the control server |
| TCP 443, UDP 3478 | the relay |
| TCP 80 | the relay, if it gets its certificate from Let's Encrypt |
| UDP 51820 | the entry, if you have added nodes. If this port stays closed, the machines use the relay. |

If node 1 is the entry, write the public IPv4 address of the server as `public_network_addr` into `node1.toml`, and restart node 1. The machines use this address. If node 1 runs elsewhere, behind a router and without an open port, it needs no such line: it meets the machines at the relay, and [often finds a direct way from there](/docs/tailscale/reach-nodes#what-you-should-know).

**The certificate of the control server.** You need a certificate for its name that the machines trust, with the whole chain, and the secret key for it, both as PEM files. Let only the account of the controller read the key: `chmod 600`. Then change the section `[tailnet]`:

```toml
[tailnet]
listen = "0.0.0.0:8443"
server_url = "https://control.example.com:8443"
key_file = "/var/lib/nextmini/tailnet.key"
tls_cert = "/etc/nextmini/cert.pem"
tls_key = "/etc/nextmini/key.pem"
relays = "relays.json"
```

Make the folder for `key_file` before the first start, and let only the account of the controller write into it.

**The relay.** With a public name, `derper` gets a certificate from Let's Encrypt by itself. Ports below 1024 need `sudo`.

```sh
sudo derper -hostname relay.example.com \
  -verify-client-url https://control.example.com:8443/verify \
  -verify-client-url-fail-open=false
```

The list `relays.json` then needs no pin:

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

**A relay with your own certificate** is the other way. Put `relay.example.com.crt` and `relay.example.com.key` into one folder, and write its path in place of `DIR`:

```sh
sudo derper -hostname relay.example.com -certmode manual -certdir DIR -http-port -1 \
  -verify-client-url https://control.example.com:8443/verify \
  -verify-client-url-fail-open=false
```

In this folder, compute the pin. Then add `"CertName": "sha256-raw:HEX"` to the relay in `relays.json`, with the 64 digits and letters in place of `HEX`. Repeat this with every new certificate.

```sh
openssl x509 -in relay.example.com.crt -outform der | sha256sum
```

The controller reads `relays.json` when it starts, and stops if something in it is wrong. The file can have up to 1 MiB and several regions, with numbers from 1 to 65535. Each relay carries the number of its region, and its `Name` exists only once. `IPv4`, `IPv6`, `CertName` and `STUNOnly` are possible too. `"STUNPort": -1` switches STUN off for a relay. Nextmini's entry ignores this number and always asks on UDP port 3478. All other names are refused.

**With [nodes](#add-nodes), use one region.** The entry connects only to the one with the lowest number. A machine at home in another region can't be reached by a node until it sends something itself. The entry also checks the certificate of the relay. Without a pin, it accepts only one from a public authority, such as Let's Encrypt.

Restart the controller. New machines join with `--login-server=https://control.example.com:8443`. A machine that joined with the old address needs a new key of the same user, and `--force-reauth` in the same command. It keeps its name and its address.

**If you signed the certificate of the control server yourself**, each machine and also the relay must trust it. Install the certificate of your authority among those of the system. On Linux, you can also set `SSL_CERT_FILE` to its path, in the environment of `tailscaled` and of `derper`. For the relay, write it behind `sudo`: `sudo SSL_CERT_FILE=/path/ca.pem derper ...`. If you forget it, `tailscale up` can wait forever without a word. Look for the reason in the log of `tailscaled`. A relay that doesn't trust the controller refuses all new connections.

## What the app still asks Tailscale

Your data and your list of machines stay with you. But the unchanged app is made for Tailscale's own servers, and talks to some of them:

| What it does | How to prevent it |
| --- | --- |
| It sends its own log to `log.tailscale.com`. | Start `tailscaled` with `--no-logs-no-support`. |
| It first tries the control server with `http://`. If this fails, it can ask public servers of Tailscale for the address of your control server. | Set `TS_FORCE_NOISE_443=1` in the environment of `tailscaled`. This works only with `https://`. |
| If the control server can't be reached, or its name can't be found, it asks these public servers all the same. | You can't prevent it with these settings. |

In a network with `http://` and a public name or address, the app can also change to `https://` on port 443 by itself after an outage. That is another reason why the controller allows `http://` only for private addresses.

## Keep these files

- **`key_file` is the identity of your control server.** The machines recognize it by this key. Store a copy in a safe place, apart from the database. Only the account of the controller may read it: `chmod 600`. If the file is damaged, take the copy. Delete an empty one only if no machine has joined yet.
- **The database** holds the list of machines. Without it, all machines have to join again.

## Clean up

This removes the network from a trusted network again. On each machine with the app, log out:

```sh
sudo tailscale logout
```

Stop the nodes with `Ctrl+C`, then the controller, then the relay. On the server, remove the database and the files. The folder contains secret keys.

```sh
sudo -u postgres dropdb nextmini
sudo -u postgres dropuser pgusr
rm -rf ~/tailnet
sudo rm /usr/local/bin/controller /usr/local/bin/nextmini /usr/local/bin/derper
```

On `192.168.1.11`, remove `node2.toml` and `/usr/local/bin/nextmini`. Rust, Go, PostgreSQL and the folder `nextmini` with the source code stay on the server.

## What to remember

- `http://` is only for a private address in a network that you trust. Everywhere else, the control server needs a name and a certificate.
- Port 3000 stays closed to the Internet, unless you require invites.
- Keep a copy of `key_file`. It is the identity of the control server.
- The app still asks some servers of Tailscale, but never for your data.
