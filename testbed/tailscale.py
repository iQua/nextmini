"""Stock Tailscale clients with one private relay and no Internet access."""

import hashlib
import json
import shutil
import socket
import ssl
from pathlib import Path

from .adapters import Direct
from .control import Endpoint, Headscale


def local_dns(host):
    # ip netns exec bind-mounts these files only for processes in this host.
    etc = Path("/etc/netns") / host.ns
    etc.mkdir(parents=True)
    host.lab.callback(shutil.rmtree, etc)
    (etc / "hosts").write_text("127.0.0.1 localhost\n")
    (etc / "resolv.conf").write_text("nameserver 127.0.0.1\n")
    # A starting tailscaled can remove another client's backup unless both paths are private.
    backup = Path("/etc/resolv.pre-tailscale-backup.conf")
    backup.touch()
    (etc / backup.name).touch()


class Relay:
    ip = "192.0.2.253"

    def __init__(self, lab, lan, endpoint):
        host = lab.host("relay")
        host.connect(lan, f"{self.ip}/24")
        local_dns(host)
        self.port = host.port()
        self.stun = 3478  # Nextmini's entry asks only there.
        self.host, self.endpoint = host, endpoint
        self.start()
        pem = (lab.path / f"{self.ip}.crt").read_text()
        self.cert_name = "sha256-raw:" + hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem)).hexdigest()

    def start(self):
        host = self.host
        path = host.lab.path
        self.daemon = host.start(
            "derper", "derper",
            "-a", f"{self.ip}:{self.port}",
            "-http-port", "-1",
            "-stun-port", str(self.stun),
            "-hostname", self.ip,
            "-certmode", "manual",
            "-certdir", path,
            "-c", path / "derper.json",
            "-verify-client-url", self.endpoint.admission_url,
            "-verify-client-url-fail-open=false",
            SSL_CERT_FILE=str(self.endpoint.cert),
        )
        # In manual mode with an IP hostname, derper makes its own certificate.
        self.daemon.wait_for(
            lambda: host.run("ss", "-Hlnt", "sport", "=", f":{self.port}"), "DERP listener"
        )


class Tailnet:
    def __init__(self, lab, lan, *, server=Headscale):
        self.lab = lab
        self.lan = lan
        self.endpoint = Endpoint(lab, lan)
        self.relay = Relay(lab, lan, self.endpoint)
        self.control = server(self.endpoint)
        self.control.start(self.relay)
        self.user = self.control.create_user("testbed")

    def client(self, host, name, *, key=None, locked=True):
        return Client(self, host, name, key or self.control.join_key(self.user), locked)


class Client:
    def __init__(self, net, host, name, key, locked):
        self.net = net
        self.host = host
        self.name = name
        self.key = key
        local_dns(host)
        self.state = net.lab.path / name
        self.state.mkdir(mode=0o700)
        self.sock = self.state / "tailscaled.sock"
        self.config = self.state / "config.json"
        self.config.write_text(
            json.dumps(
                {
                    "Version": "alpha0",
                    "ServerURL": net.endpoint.url,
                    **({"AuthKey": f"file:{key}"} if key else {"Enabled": False}),
                    "Hostname": name,
                    "Locked": locked,
                    "acceptDNS": False,
                    "AutoUpdate": {"Check": False, "Apply": False},
                }
            )
        )
        self.net.lab.callback(self.check_dns)
        self.start()

    def start(self):
        self.sock.unlink(missing_ok=True)
        self.daemon = self.host.start(
            f"tailscaled{self.name.removeprefix('node')}",
            "tailscaled",
            f"--statedir={self.state}",
            f"--socket={self.sock}",
            f"--config={self.config}",
            "--port=0",
            "--no-logs-no-support",
            SSL_CERT_FILE=str(self.net.endpoint.cert),
            TS_NO_LOGS_NO_SUPPORT="1",
            TS_PANIC_IF_HIT_MAIN_CONTROL="1",
            TS_DISABLE_PORTMAPPER="1",
            # The default HTTP-first dial triggers public bootstrap DNS on refusal.
            TS_FORCE_NOISE_443="1",
        )

    def stop(self):
        self.daemon.stop()
        self.check_dns()

    def restart(self):
        self.stop()
        self.start()
        self.wait_ready()

    def cli(self, *args):
        return self.host.run("tailscale", f"--socket={self.sock}", *args)

    def up(self, *args):
        self.daemon.wait_for(self.sock.is_socket, "tailscaled socket")
        return self.host.start(
            f"up-{self.name}", "tailscale", f"--socket={self.sock}", "up",
            f"--login-server={self.net.endpoint.url}", f"--hostname={self.name}", "--accept-dns=false", *args,
        )

    def status(self):
        return json.loads(self.cli("status", "--json"))

    def check_dns(self):
        if "trying bootstrapDNS" in self.daemon.log.read_text():
            raise RuntimeError(f"{self.name} attempted public bootstrap DNS")

    def wait_ready(self):
        uses_relay = self.net.control.uses_relay
        # Without a relay the client works, but never says so.
        states = ["Running"] if uses_relay else ["Running", "Starting"]

        def online():
            if self.sock.is_socket():
                status = self.status()
                if status["BackendState"] in states:
                    return next(ip for ip in status["TailscaleIPs"] if ":" not in ip)

        self.ip = self.daemon.wait_for(online, "logged in")
        regions = json.loads(self.cli("debug", "derp-map"))["Regions"]
        if set(regions) != ({"999"} if uses_relay else set()):
            raise RuntimeError("Unexpected DERP regions")
        if not uses_relay:
            return
        (node,) = regions["999"]["Nodes"]
        relay = self.net.relay
        if (
            node["HostName"] != relay.ip
            or node["IPv4"] != relay.ip
            or node["CertName"] != relay.cert_name
            or node["DERPPort"] != relay.port
            or node["STUNPort"] != relay.stun
        ):
            raise RuntimeError("Unexpected DERP node")

    def peer(self, other):
        status = self.status()
        if status["BackendState"] != "Running":
            raise RuntimeError(f"{self.name} is not running")
        for peer in (status.get("Peer") or {}).values():
            if other.ip in peer["TailscaleIPs"]:
                return peer

    def direct(self, other, underlay):
        peer = self.peer(other)
        return peer and peer.get("CurAddr", "").startswith(underlay + ":")

    def wait_direct(self, other, underlay):
        self.daemon.wait_for(lambda: self.peer(other), f"peer {other.name}")
        self.cli("ping", "--until-direct", "--timeout=1s", "-c", "12", other.ip)
        # A discovery pong can precede the first usable encrypted IP path.
        self.daemon.wait_for(
            lambda: self.host.ping(other.ip) and self.direct(other, underlay),
            f"kernel ICMP over tailscale0 via {underlay}",
        )

    def wait_relay(self, other):
        def ping():
            if not self.host.ping(other.ip):
                return None
            try:
                return self.cli("ping", "--until-direct=false", "--timeout=5s", "-c", "1", other.ip)
            except RuntimeError as error:
                if not str(error).endswith("no reply"):
                    raise
                return None

        result = self.daemon.wait_for(ping, "kernel ICMP and Tailscale ping over DERP")
        assert "via DERP(lab)" in result, result


def block_udp(host, peer):
    # Leave STUN and control access up.
    host.run("iptables", "-I", "OUTPUT", "-p", "udp", "-d", peer, "-j", "DROP")


class Tailscale(Direct):
    def __init__(self, *, server=Headscale):
        self.server = server

    def start(self):
        super().start()
        self.net = Tailnet(self.lab, self.lan, server=self.server)
        self.clients = [self.net.client(host, f"node{i + 1}") for i, host in enumerate(self.hosts)]

    def wait_ready(self):
        for client in self.clients:
            client.wait_ready()
        for i, client in enumerate(self.clients):
            client.wait_direct(self.clients[1 - i], self.underlay[1 - i])
        self.check_direct()

    def check_direct(self):
        for i, client in enumerate(self.clients):
            if not client.direct(self.clients[1 - i], self.underlay[1 - i]):
                raise RuntimeError("No direct Tailscale path")
            client.check_dns()

    def address(self, i):
        return self.clients[i].ip

    def check_derp(self):
        for i, host in enumerate(self.hosts):
            block_udp(host, self.underlay[1 - i])
        self.clients[0].wait_relay(self.clients[1])
