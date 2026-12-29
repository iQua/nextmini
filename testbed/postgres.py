"""Disposable PostgreSQL for the controller's network namespace."""

import shutil

AS_POSTGRES = ("setpriv", "--reuid=postgres", "--regid=postgres", "--init-groups")


class Postgres:
    def __init__(self, host):
        self.host = host
        # Only this namespace can reach the temporary trust-authenticated cluster.
        host.lab.path.chmod(0o711)
        self.data = host.lab.path / "db"
        self.data.mkdir(mode=0o700)
        shutil.chown(self.data, "postgres", "postgres")
        self.host.run(*AS_POSTGRES, "initdb", "-D", self.data, "-N", "-A", "trust", "--no-locale")
        self.port = self.host.port()
        self.config = f"""[db]
host = "127.0.0.1"
port = "{self.port}"
database = "postgres"
user = "postgres"
password = ""
"""
        self.start()

    def start(self):
        db = self.host.start(
            "postgres",
            *AS_POSTGRES,
            "postgres",
            "-D",
            self.data,
            "-k",
            self.data,
            "-h",
            "127.0.0.1",
            "-p",
            str(self.port),
            "-c",
            "timezone=UTC",
        )
        db.wait_for(lambda: "ready to accept connections" in db.logs(), "Postgres")

    def stop(self):
        self.host.run(*AS_POSTGRES, "pg_ctl", "stop", "-D", self.data, "-m", "fast")

    def query(self, sql):
        return self.host.run(
            "psql",
            "-h",
            "127.0.0.1",
            "-p",
            str(self.port),
            "-U",
            "postgres",
            "-qAtc",
            sql,
        )
