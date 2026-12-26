"""Local Headscale, including its own HTTPS DERP and STUN server."""

import json
import shutil
import socket
from pathlib import Path

from .adapters import Direct
from .lab import run


class Tailscale(Direct):
    def start(self):
        super().start()
        path = self.lab.path
        control = self.lab.host("control")
        control.connect(self.lan, "192.0.2.254/24")
        port = control.port()
        url = f"https://control.test:{port}"
        run(
            "openssl",
            "req",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-x509",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=control.test",
            "-addext",
            "subjectAltName=DNS:control.test",
            "-keyout",
            "tls.key",
            "-out",
            "tls.crt",
            cwd=path,
        )
        config = path / "headscale.yaml"
        config.write_text(f"""server_url: {url}
listen_addr: 192.0.2.254:{port}
metrics_listen_addr: 127.0.0.1:0
grpc_listen_addr: 127.0.0.1:0
unix_socket: {path}/headscale.sock
tls_cert_path: {path}/tls.crt
tls_key_path: {path}/tls.key
noise:
  private_key_path: {path}/noise.key
database:
  type: sqlite
  sqlite:
    path: {path}/headscale.db
prefixes:
  v4: 100.64.0.0/10
  v6: fd7a:115c:a1e0::/48
dns:
  magic_dns: false
  override_local_dns: false
disable_check_updates: true
auto_update:
  enabled: false
logtail:
  enabled: false
derp:
  urls: []
  paths: []
  auto_update_enabled: false
  server:
    enabled: true
    region_id: 999
    region_code: lab
    region_name: Testbed
    verify_clients: true
    automatically_add_embedded_derp_region: true
    ipv4: 192.0.2.254
    stun_listen_addr: 192.0.2.254:{control.port(socket.SOCK_DGRAM)}
    private_key_path: {path}/derp.key
""")
        hs = ("headscale", "-c", config)
        server = control.start("headscale", *hs, "serve")
        server.wait_for(lambda: (path / "headscale.sock").is_socket(), "Headscale socket")
        user = json.loads(control.run(*hs, "users", "create", "testbed", "-o", "json"))
        self.sockets = []
        self.nodes = []
        for i, host in enumerate(self.hosts):
            # ip netns exec bind-mounts these files only for processes in this host.
            etc = Path("/etc/netns") / host.ns
            etc.mkdir(parents=True)
            self.lab.callback(shutil.rmtree, etc)
            (etc / "hosts").write_text("127.0.0.1 localhost\n192.0.2.254 control.test\n")
            (etc / "resolv.conf").write_text("nameserver 127.0.0.1\n")
            state = path / f"ts{i}"
            state.mkdir(mode=0o700)
            auth = control.run(
                *hs, "preauthkeys", "create", "--user", str(user["id"]), "-o", "json"
            )
            (state / "auth").write_text(json.loads(auth)["key"])
            (state / "config.json").write_text(
                json.dumps(
                    {
                        "Version": "alpha0",
                        "ServerURL": url,
                        "AuthKey": f"file:{state}/auth",
                        "Hostname": f"node{i + 1}",
                        "acceptDNS": False,
                        "AutoUpdate": {"Check": False, "Apply": False},
                    }
                )
            )
            sock = state / "tailscaled.sock"
            self.sockets.append(sock)
            self.nodes.append(
                host.start(
                    f"tailscaled{i + 1}",
                    "tailscaled",
                    f"--statedir={state}",
                    f"--socket={sock}",
                    f"--config={state}/config.json",
                    "--port=0",
                    "--no-logs-no-support",
                    SSL_CERT_FILE=str(path / "tls.crt"),
                    TS_NO_LOGS_NO_SUPPORT="1",
                    TS_PANIC_IF_HIT_MAIN_CONTROL="1",
                    TS_DISABLE_PORTMAPPER="1",
                    # The default HTTP-first dial triggers public bootstrap DNS on refusal.
                    TS_FORCE_NOISE_443="1",
                )
            )

    def cli(self, i, *args):
        return self.hosts[i].run("tailscale", f"--socket={self.sockets[i]}", *args)

    def _online(self, i):
        if self.sockets[i].is_socket():
            status = json.loads(self.cli(i, "status", "--json"))
            if status["BackendState"] == "Running" and status.get("Peer"):
                return next(ip for ip in status["TailscaleIPs"] if ":" not in ip)

    def wait_ready(self):
        self.ips = []
        for i, node in enumerate(self.nodes):
            self.ips.append(node.wait_for(lambda i=i: self._online(i), "logged in with a peer"))
            regions = json.loads(self.cli(i, "debug", "derp-map"))["Regions"]
            if set(regions) != {"999"} or regions["999"]["Nodes"][0]["HostName"] != "control.test":
                raise RuntimeError("Unexpected DERP map")
        self.cli(0, "ping", "--until-direct", "--timeout=1s", "-c", "6", self.address(1))
        # A discovery pong can precede the first usable encrypted IP path.
        for i, node in enumerate(self.nodes):
            node.wait_for(
                lambda i=i: self.hosts[i].ping(self.address(1 - i)), "kernel ICMP over tailscale0"
            )
        self.check_direct()

    def check_direct(self):
        for i, node in enumerate(self.nodes):
            status = json.loads(self.cli(i, "status", "--json"))
            (peer,) = status["Peer"].values()
            if not peer.get("CurAddr", "").startswith(self.underlay[1 - i] + ":"):
                raise RuntimeError("No direct Tailscale path")
            if "trying bootstrapDNS" in node.log.read_text():
                raise RuntimeError("tailscaled attempted public bootstrap DNS")

    def address(self, i):
        return self.ips[i]

    def check_derp(self):
        # Block only the peer path. STUN and control access stay up.
        for i, host in enumerate(self.hosts):
            host.run(
                "iptables", "-I", "OUTPUT", "-p", "udp", "-d", self.underlay[1 - i], "-j", "DROP"
            )
        result = self.cli(
            0, "ping", "--until-direct=false", "--timeout=1s", "-c", "12", self.ips[1]
        )
        assert "via DERP(lab)" in result, result
