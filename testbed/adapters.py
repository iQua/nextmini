import shutil
import socket
from concurrent.futures import ThreadPoolExecutor
from itertools import combinations

from .lab import Lab, run


class Direct:
    """A pair on one switch. Overlays use the same physical network."""

    size = 2
    delay_ms = 0
    lab = None

    def __enter__(self):
        try:
            self.start()
            self.wait_ready()
            return self
        except BaseException:
            self.stop()
            raise

    def __exit__(self, *exc):
        self.stop()

    def start(self):
        self.lab = Lab()
        self.lan = self.lab.segment("lan")
        self.hosts = [self.lab.host(f"node{i + 1}") for i in range(self.size)]
        self.underlay = [f"192.0.2.{i + 1}" for i in range(self.size)]
        for host, ip in zip(self.hosts, self.underlay):
            host.connect(self.lan, f"{ip}/24", delay_ms=self.delay_ms)

    def wait_ready(self):
        if not self.hosts[0].ping(self.address(-1)):
            raise RuntimeError("Peer unreachable")

    def address(self, i):
        return self.underlay[i]

    def stop(self):
        if self.lab is not None:
            self.lab.close()

    def logs(self):
        return {child.name: child.logs() for child in self.lab.children}


class WireGuardUnavailable(Exception):
    pass


class WireGuard(Direct):
    def start(self):
        super().start()
        peers = []
        for host in self.hosts:
            try:
                host.run("ip", "link", "add", "wg0", "type", "wireguard")
            except RuntimeError as e:
                if "not supported" in str(e) or "Unknown device type" in str(e):
                    raise WireGuardUnavailable("Kernel lacks WireGuard support") from e
                raise
            host.run(
                "wg",
                "set",
                "wg0",
                "private-key",
                "/dev/stdin",
                "listen-port",
                "0",
                input=run("wg", "genkey") + "\n",
            )
            host.run("ip", "link", "set", "wg0", "mtu", "1420", "up")
            peers.append(
                (
                    host.run("wg", "show", "wg0", "public-key"),
                    host.run("wg", "show", "wg0", "listen-port"),
                )
            )
        for i, host in enumerate(self.hosts):
            peer = 1 - i
            public, port = peers[peer]
            host.run(
                "wg",
                "addconf",
                "wg0",
                "/dev/stdin",
                input=f"""[Peer]
PublicKey = {public}
AllowedIPs = {self.address(peer)}/32
Endpoint = {self.underlay[peer]}:{port}
""",
            )
            host.run("ip", "addr", "add", f"{self.address(i)}/24", "dev", "wg0")

    def address(self, i):
        return ["10.0.0.1", "10.0.0.2"][i]


MAX_PORT = 8081


class Nextmini(Direct):
    """A chain of nodes that start in order, or a full mesh of nodes that start together.

    The protocol "max" stands for TCP with every node in max mode.
    """

    def __init__(self, protocol, size=2, *, mesh=False, delay_ms=0, flow_transport="tcp"):
        self.flow_transport = flow_transport
        self.max_mode = protocol == "max"
        self.protocol = "tcp" if self.max_mode else protocol
        self.size = size
        self.mesh = mesh
        self.delay_ms = delay_ms

    def start(self):
        super().start()
        self.control = self.lab.host("control")
        self.control.connect(self.lan, "192.0.2.254/24")
        if self.size == 3 and not self.mesh:
            # Enforce transit through node 2 even if the controller installs a shortcut.
            for i in (0, 2):
                self.hosts[i].run(
                    "iptables", "-A", "OUTPUT", "-d", self.underlay[2 - i], "-j", "DROP"
                )

        self._postgres()
        self.port = self.control.port()
        ids = range(1, self.size + 1)
        edges = [list(edge) for edge in (combinations(ids, 2) if self.mesh else zip(ids, ids[1:]))]
        modes = "".join(
            f'[[nodes]]\nnode_id = {i}\noperating_mode = "max"\n' for i in ids if self.max_mode
        )
        (self.lab.path / "config.toml").write_text(f"""port = {self.port}
max_server_port = {MAX_PORT}
protocol = "{self.protocol}"
flow_transport = "{self.flow_transport}"
[topology]
n_nodes = {self.size}
edges = {edges}
[routing]
protocol = "shortest_path"
[db]
host = "127.0.0.1"
port = "{self.db_port}"
database = "postgres"
user = "postgres"
password = ""
{modes}""")
        if self.protocol == "quic":
            run("cert-gen", cwd=self.lab.path)
        self.start_controller()
        self._start_nodes([None] * self.size)

    def _postgres(self):
        # Only this namespace can reach the temporary trust-authenticated cluster.
        self.lab.path.chmod(0o711)
        data = self.lab.path / "db"
        data.mkdir(mode=0o700)
        shutil.chown(data, "postgres", "postgres")
        as_pg = ("setpriv", "--reuid=postgres", "--regid=postgres", "--init-groups")
        self.control.run(*as_pg, "initdb", "-D", data, "-N", "-A", "trust", "--no-locale")
        self.db_port = self.control.port()
        db = self.control.start(
            "postgres",
            *as_pg,
            "postgres",
            "-D",
            data,
            "-k",
            data,
            "-h",
            "127.0.0.1",
            "-p",
            str(self.db_port),
            "-c",
            "timezone=UTC",
        )
        db.wait_for(lambda: "ready to accept connections" in db.logs(), "Postgres")

    def start_controller(self):
        self.controller = self.control.start("controller", "controller")
        # Replayed reports can push the startup line out of the log tail before the first poll.
        self.controller.wait_for(
            lambda: self.control.run("ss", "-Hlnt", "sport", "=", f":{self.port}"),
            "controller listener",
        )

    def _start_nodes(self, ports):
        if self.mesh:
            with ThreadPoolExecutor(self.size) as pool:
                self.nodes = list(pool.map(self._node, range(self.size), ports))
        else:
            self.nodes = [self._node(i, port) for i, port in enumerate(ports)]

    def _node(self, i, port=None):
        host = self.hosts[i]
        tcp = self.protocol == "tcp"
        if port is None:
            port = host.port(socket.SOCK_STREAM if tcp else socket.SOCK_DGRAM)
        cfg = self.lab.path / f"node{i + 1}.toml"
        cfg.write_text(f"""controller_addr = "ws://192.0.2.254:{self.port}"
node_id = {i + 1}
private_network_name = "testbed"
private_network_port = "{port}"
public_network_port = "{port}"
enable_local_interface = true
tun_interface_name = "nm0"
""")
        child = host.start(f"node{i + 1}", "nextmini", "--config-path", cfg)
        # A UDP handshake sent before the previous node binds its socket is lost.
        child.wait_for(
            lambda: host.run("ss", "-Hlnt" if tcp else "-Hlnu", "sport", "=", f":{port}"),
            f"{self.protocol} listener",
        )
        return child

    def wait_ready(self):
        for i, node in enumerate(self.nodes):
            node.wait_for(lambda node=node: "topology state is ready" in node.logs(), "topology")
            addr = self.hosts[i].run("ip", "-4", "-o", "address", "show", "dev", "nm0")
            if f" {self.address(i)}/" not in addr:
                raise RuntimeError(f"Wrong TUN address: {addr}")

    def address(self, i):
        return f"10.0.0.{i % self.size + 1}"

    def registrations(self):
        self.controller.running()
        sessions = self.control.run(
            "ss", "-Htn", "state", "established", "sport", "=", f":{self.port}"
        )
        return len(sessions.splitlines())

    def query(self, sql):
        return self.control.run(
            "psql",
            "-h",
            "127.0.0.1",
            "-p",
            str(self.db_port),
            "-U",
            "postgres",
            "-qAtc",
            sql,
        )

    def registered_ids(self):
        rows = self.query("SELECT id FROM nodes ORDER BY id")
        return [int(row) for row in rows.splitlines()]

    def restart_node(self, i):
        self.nodes[i].stop(kill=True)
        self.controller.wait_for(
            lambda: f"Connection closed for node {i + 1}." in self.controller.logs(), "disconnect"
        )
        node = self.nodes[i] = self._node(i)
        node.wait_for(lambda: "Local topology ready" in node.logs(), "local topology")

    def restart_controller(self):
        self.controller.stop(kill=True)
        self.start_controller()

    def restart_with_new_node_ports(self):
        # Pick new ports while the previous listeners still hold the old ones.
        kind = socket.SOCK_STREAM if self.protocol == "tcp" else socket.SOCK_DGRAM
        ports = [host.port(kind) for host in self.hosts]
        for node in self.nodes:
            node.stop(kill=True)
        self.restart_controller()
        self._start_nodes(ports)


def adapter(name):
    if name.startswith("nextmini-"):
        return Nextmini(name.removeprefix("nextmini-"))
    if name == "tailscale":
        from .tailscale import Tailscale

        return Tailscale()
    return {"direct": Direct, "wireguard": WireGuard}[name]()
