"""Disposable PostgreSQL for the controller's network namespace."""

import shutil


class Postgres:
    def __init__(self, host):
        self.host = host
        # Only this namespace can reach the temporary trust-authenticated cluster.
        host.lab.path.chmod(0o711)
        data = host.lab.path / "db"
        data.mkdir(mode=0o700)
        shutil.chown(data, "postgres", "postgres")
        as_pg = ("setpriv", "--reuid=postgres", "--regid=postgres", "--init-groups")
        self.host.run(*as_pg, "initdb", "-D", data, "-N", "-A", "trust", "--no-locale")
        self.port = self.host.port()
        db = self.host.start(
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
            str(self.port),
            "-c",
            "timezone=UTC",
        )
        db.wait_for(lambda: "ready to accept connections" in db.logs(), "Postgres")

        self.config = f"""[db]
host = "127.0.0.1"
port = "{self.port}"
database = "postgres"
user = "postgres"
password = ""
"""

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
