"""Headscale control service for the isolated tailnet."""

import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from .lab import run


class Headscale:
    ip = "192.0.2.254"
    used_key_error = "authkey already used"

    def __init__(self, lab, lan):
        self.host = lab.host("control")
        self.host.connect(lan, f"{self.ip}/24")
        with self.host.bind() as listener:
            self.port = listener.getsockname()[1]
        # A failed dial by name can trigger Tailscale's public bootstrap DNS.
        self.url = f"https://{self.ip}:{self.port}"
        self.admission_url = f"{self.url}/verify"
        self.cert = lab.path / "tls.crt"
        self.config = lab.path / "headscale.yaml"
        run(
            "openssl", "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
            "-x509", "-nodes", "-days", "1", "-subj", "/CN=control.test",
            "-addext", f"subjectAltName=IP:{self.ip}",
            "-keyout", "tls.key", "-out", self.cert, cwd=lab.path,
        )

    def start(self, relay):
        path = self.host.lab.path
        (path / "derp.yaml").write_text(f"""regions:
  999:
    regionid: 999
    regioncode: lab
    regionname: Testbed
    nodes:
      - name: 999a
        regionid: 999
        hostname: {relay.ip}
        ipv4: {relay.ip}
        certname: {relay.cert_name}
        derpport: {relay.port}
        stunport: {relay.stun}
""")
        self.config.write_text(f"""server_url: {self.url}
listen_addr: {self.ip}:{self.port}
metrics_listen_addr: 127.0.0.1:0
grpc_listen_addr: 127.0.0.1:0
unix_socket: {path}/headscale.sock
tls_cert_path: {self.cert}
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
node:
  ephemeral:
    inactivity_timeout: 66s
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
  paths: [{path}/derp.yaml]
  auto_update_enabled: false
  server:
    enabled: false
""")
        sock = path / "headscale.sock"
        sock.unlink(missing_ok=True)
        self.server = self.host.start("headscale", "headscale", "-c", self.config, "serve")
        self.server.wait_for(sock.is_socket, "Headscale socket")

    def stop(self):
        self.server.stop()

    def _create(self, resource, *args):
        return json.loads(
            self.host.run("headscale", "-c", self.config, resource, "create", *args, "-o", "json")
        )

    def create_user(self, name):
        return self._create("users", name)["id"]

    def join_key(self, user, *, ephemeral=False, reusable=False):
        args = ["--user", str(user)]
        if ephemeral:
            args.append("--ephemeral")
        if reusable:
            args.append("--reusable")
        # Only a path reaches the test, the command line and the client config.
        with NamedTemporaryFile(mode="w", dir=self.host.lab.path, delete=False) as key:
            key.write(self._create("preauthkeys", *args)["key"])
            return Path(key.name)
