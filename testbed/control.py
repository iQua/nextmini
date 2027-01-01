"""Control services for the isolated tailnet."""

import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from .lab import run
from .postgres import Postgres


class Endpoint:
    ip = "192.0.2.254"

    def __init__(self, lab, lan):
        self.host = lab.host("control")
        self.host.connect(lan, f"{self.ip}/24")
        self.port = self.host.port()
        # A failed dial by name can trigger Tailscale's public bootstrap DNS.
        self.url = f"https://{self.ip}:{self.port}"
        self.admission_url = f"{self.url}/verify"
        self.cert = lab.path / "tls.crt"
        run(
            "openssl", "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
            "-x509", "-nodes", "-days", "1", "-subj", "/CN=control.test",
            "-addext", f"subjectAltName=IP:{self.ip}",
            "-keyout", "tls.key", "-out", self.cert, cwd=lab.path,
        )


class Control:
    uses_relay = True

    def __init__(self, endpoint):
        self.endpoint = endpoint
        self.host = endpoint.host

    def stop(self):
        self.server.stop()

    def join_key(self, user, *, ephemeral=False, reusable=False):
        args = ["--user", str(user)]
        if ephemeral:
            args.append("--ephemeral")
        if reusable:
            args.append("--reusable")
        # Only a path reaches the test, the command line and the client config.
        with NamedTemporaryFile(mode="w", dir=self.host.lab.path, delete=False) as key:
            key.write(self._issue(args))
            return Path(key.name)


class Headscale(Control):
    used_key_error = "authkey already used"

    def _issue(self, args):
        return self._create("preauthkeys", *args)["key"]

    def start(self, relay):
        path = self.host.lab.path
        self.config = path / "headscale.yaml"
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
        self.config.write_text(f"""server_url: {self.endpoint.url}
listen_addr: {self.endpoint.ip}:{self.endpoint.port}
metrics_listen_addr: 127.0.0.1:0
grpc_listen_addr: 127.0.0.1:0
unix_socket: {path}/headscale.sock
tls_cert_path: {self.endpoint.cert}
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
  magic_dns: true
  base_domain: tailnet.internal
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

    def _create(self, resource, *args):
        return json.loads(
            self.host.run("headscale", "-c", self.config, resource, "create", *args, "-o", "json")
        )

    def create_user(self, name):
        return self._create("users", name)["id"]


class Nextmini(Control):
    used_key_error = "Invalid or expired auth key"
    db = None
    tailnet_settings = ""
    port = 0
    network_settings = ""
    arguments = ()

    def configure(self, relay):
        if self.db is None:
            self.db = Postgres(self.host)
        path = self.host.lab.path
        node = {
            "Name": "999a", "RegionID": 999, "HostName": relay.ip, "IPv4": relay.ip,
            "CertName": relay.cert_name, "DERPPort": relay.port, "STUNPort": relay.stun,
        }
        region = {"RegionID": 999, "RegionCode": "lab", "RegionName": "Testbed", "Nodes": [node]}
        (path / "relays.json").write_text(json.dumps({"Regions": {"999": region}}))
        (path / "config.toml").write_text(f"""port = {self.port}
{self.network_settings}
{self.db.config}
[tailnet]
listen = "{self.endpoint.ip}:{self.endpoint.port}"
server_url = "{self.endpoint.url}"
key_file = "tailnet.key"
tls_cert = "{self.endpoint.cert}"
tls_key = "tls.key"
{'relays = "relays.json"' if self.uses_relay else ""}
{self.tailnet_settings}
""")

    def start(self, relay):
        self.configure(relay)
        self.server = self.host.start("controller", "controller", *self.arguments, NEXTMINI_TEST_SHORT_EPHEMERAL="1")
        self.server.wait_for(
            lambda: "Listening for Tailscale clients" in self.server.logs(), "tailnet listener"
        )

    def create_user(self, name):
        return name

    def _issue(self, args):
        return self.host.run("controller", "tailnet-key", *args, cwd=self.host.lab.path)

    def query(self, sql):
        return self.db.query(sql)

    def nodes(self, *args):
        return self.host.run("controller", "tailnet-nodes", *args, cwd=self.host.lab.path)

    def approve(self, login_id, user):
        try:
            return self.host.run(
                "controller", "tailnet-approve", login_id, "--user", user, cwd=self.host.lab.path
            )
        except RuntimeError as error:
            raise RuntimeError(str(error).replace(login_id, "[redacted]")) from None
