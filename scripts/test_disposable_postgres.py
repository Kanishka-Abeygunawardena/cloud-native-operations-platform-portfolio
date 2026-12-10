"""Provision, verify, migrate, test, and remove a run-owned PostgreSQL cluster."""

import argparse
import json
import os
import re
import secrets
import signal
import subprocess
import sys
from contextlib import contextmanager, chdir
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from unittest.mock import patch

import pytest
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from psycopg.pq import TransactionStatus
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import URL
from sqlalchemy.pool import NullPool


ROOT = Path(__file__).resolve().parents[1]
IMAGE = "postgres@sha256:0115267ab5a509022df9319c77be365cef335adb71556c75f60f5360ee247e71"
PG_MAJOR = 18
DATABASE = "operations_test"
ROLE = "disposable_test"
LOOPBACK = "127.0.0.1"
PERSISTENT_PORT = 5432
DATA_DIR = "/var/lib/postgresql"
LABEL = "io.prometheus.postgres-test-run"
IDENTIFIER_SQL = "SELECT system_identifier FROM pg_catalog.pg_control_system()"
IDENTITY_SQL = (
    "SELECT pg_catalog.current_database(), current_user, system_identifier, "
    "pg_catalog.current_setting('server_version_num')::int / 10000 "
    "FROM pg_catalog.pg_control_system()"
)
TLS_ENTRYPOINT = r"""
install -o postgres -g postgres -m 600 /tmp/test-server.key /tmp/pg-server.key
install -o postgres -g postgres -m 644 /tmp/test-server.crt /tmp/pg-server.crt
printf '%s\n' 'local all all trust' 'hostssl all all all scram-sha-256' >/tmp/pg-tls-hba.conf
exec docker-entrypoint.sh postgres -c ssl=on -c ssl_key_file=/tmp/pg-server.key \
  -c ssl_cert_file=/tmp/pg-server.crt -c hba_file=/tmp/pg-tls-hba.conf \
  -c password_encryption=scram-sha-256
"""


class SafetyError(RuntimeError):
    """A disposable resource or database failed verification."""


def docker_command(*args, env=None, allow_failure=False):
    operation = " ".join(args[2:4] if args[0] == "--context" else args[:2])
    try:
        result = subprocess.run(
            ["docker", *args], env=env, capture_output=True, text=True, timeout=120
        )
    except (OSError, subprocess.TimeoutExpired):
        raise SafetyError(f"Docker {operation} could not complete.") from None
    if result.returncode:
        if allow_failure:
            return None
        raise SafetyError(f"Docker {operation} failed. Check the local daemon and resource availability.")
    return result.stdout.strip()


def verified_port(ports, requested_port):
    if set(ports or {}) != {"5432/tcp"}:
        raise SafetyError("Unexpected PostgreSQL port mapping.")
    bindings = ports["5432/tcp"]
    if not bindings or len(bindings) != 1 or bindings[0]["HostIp"] != LOOPBACK:
        raise SafetyError("PostgreSQL must be bound to exactly one IPv4 loopback port.")
    value = bindings[0]["HostPort"]
    if not value.isdecimal() or not 0 < int(value) < 65536:
        raise SafetyError("Docker did not publish a usable port.")
    port = int(value)
    port_is_allowed = port == requested_port if requested_port is not None else port != PERSISTENT_PORT
    if not port_is_allowed:
        raise SafetyError("The disposable PostgreSQL port conflicts with its approved profile.")
    return port


def verify_live_identity(dbapi_connection, system_id, role=ROLE):
    with dbapi_connection.cursor() as cursor:
        cursor.execute(IDENTITY_SQL)
        identity = cursor.fetchone()
    if identity != (DATABASE, role, system_id, PG_MAJOR):
        raise SafetyError("PostgreSQL did not match the owned disposable cluster.")


class DisposablePostgres:
    def __init__(self, requested_port):
        self.context = docker_command("context", "show")
        endpoint = docker_command(
            "context", "inspect", "--format", "{{.Endpoints.docker.Host}}", self.context
        )
        if not endpoint.startswith("unix:///"):
            raise SafetyError("The disposable runner requires a local Unix-socket Docker context.")
        self.run_id = secrets.token_hex(12)
        self.name = f"prometheus-pg-test-{self.run_id}"
        self.password = secrets.token_hex(24)
        self.requested_port = requested_port
        self.port = None
        self.system_id = None
        self.volume = None
        self.network = None
        self.container = None
        self.tls_certificate = None

    def docker(self, *args, **kwargs):
        return docker_command("--context", self.context, *args, **kwargs)

    def inspect(self, kind, identifier, template):
        return json.loads(self.docker(kind, "inspect", "--format", template, identifier))

    def owned_metadata(self, kind, identifier):
        templates = {
            "container": '{"id":{{json .Id}},"labels":{{json .Config.Labels}},'
            '"image":{{json .Config.Image}},"mounts":{{json .Mounts}},'
            '"network":{{json .HostConfig.NetworkMode}},'
            '"networks":{{json .NetworkSettings.Networks}},'
            '"bindings":{{json .HostConfig.PortBindings}},'
            '"ports":{{json .NetworkSettings.Ports}}}',
            "network": '{"id":{{json .Id}},"labels":{{json .Labels}},"driver":{{json .Driver}}}',
            "volume": '{"id":{{json .Name}},"labels":{{json .Labels}},"driver":{{json .Driver}}}',
        }
        metadata = self.inspect(kind, identifier, templates[kind])
        if metadata["id"] != identifier or (metadata["labels"] or {}).get(LABEL) != self.run_id:
            raise SafetyError(f"Docker {kind} ownership could not be verified.")
        return metadata

    def verify_resources(self):
        network = self.owned_metadata("network", self.network)
        volume = self.owned_metadata("volume", self.volume)
        container = self.owned_metadata("container", self.container)
        mounts = [(m["Type"], m.get("Name"), m["Destination"], m["RW"]) for m in container["mounts"]]
        bindings = container["bindings"] or {}
        published = bindings.get("5432/tcp") or []
        expected_ports = {str(self.requested_port)} if self.requested_port else {"", "0"}
        if (
            network["driver"] != "bridge"
            or volume["driver"] != "local"
            or container["image"] != IMAGE
            or container["network"] != self.name
            or mounts != [("volume", self.volume, DATA_DIR, True)]
            or set(bindings) != {"5432/tcp"}
            or len(published) != 1
            or published[0]["HostIp"] != LOOPBACK
            or published[0]["HostPort"] not in expected_ports
        ):
            raise SafetyError("The disposable PostgreSQL resources have an unexpected configuration.")
        if self.port is not None:
            networks = container["networks"] or {}
            if set(networks) != {self.name} or networks[self.name]["NetworkID"] != self.network:
                raise SafetyError("PostgreSQL is not on the owned disposable network.")
            if verified_port(container["ports"], self.requested_port) != self.port:
                raise SafetyError("The published PostgreSQL endpoint changed.")
        return container

    def start(self, *, tls=None):
        if tls and self.requested_port is not None:
            raise SafetyError("The TLS suite requires a dynamic loopback port.")
        label = f"{LABEL}={self.run_id}"
        if self.name in self.docker("volume", "ls", "--format", "{{.Name}}").splitlines():
            raise SafetyError("The disposable volume name already exists.")
        self.network = self.docker("network", "create", "--driver", "bridge", "--label", label, self.name)
        self.volume = self.docker("volume", "create", "--driver", "local", "--label", label, self.name)
        env = {**os.environ, "POSTGRES_PASSWORD": self.password}
        publish = f"{LOOPBACK}:{self.requested_port or ''}:5432"
        entrypoint = ("--entrypoint", "/bin/sh") if tls else ()
        command = ("-ec", TLS_ENTRYPOINT) if tls else ()
        self.container = self.docker(
            "container", "create", "--name", self.name, "--label", label, "--network", self.name,
            "--mount", f"type=volume,source={self.volume},target={DATA_DIR}",
            "--publish", publish, "--env", f"POSTGRES_DB={DATABASE}",
            "--env", f"POSTGRES_USER={ROLE}", "--env", "POSTGRES_PASSWORD", *entrypoint, IMAGE, *command, env=env,
        )
        # PostgreSQL initialization can write as soon as the container starts.
        self.verify_resources()
        if tls:
            self.tls_certificate, key = tls
            self.docker("cp", str(self.tls_certificate), f"{self.container}:/tmp/test-server.crt")
            self.docker("cp", str(key), f"{self.container}:/tmp/test-server.key")
            self.verify_resources()
        self.docker("container", "start", self.container)
        ports = self.inspect("container", self.container, "{{json .NetworkSettings.Ports}}")
        self.port = verified_port(ports, self.requested_port)
        self.verify_resources()
        deadline = monotonic() + 45
        while self.docker(
            "exec", self.container, "pg_isready", "-h", LOOPBACK, "-U", ROLE, "-d", DATABASE,
            allow_failure=True,
        ) is None:
            if monotonic() >= deadline:
                raise SafetyError("Disposable PostgreSQL did not become ready.")
            sleep(0.5)
        identifier = self.docker(
            "exec", self.container, "psql", "-XAtwq", "-v", "ON_ERROR_STOP=1",
            "-U", ROLE, "-d", DATABASE, "-c", IDENTIFIER_SQL,
        )
        if not identifier.isdecimal():
            raise SafetyError("Could not obtain the disposable PostgreSQL cluster identifier.")
        self.system_id = int(identifier)

    def url(self):
        return URL.create(
            "postgresql+psycopg", username=ROLE, password=self.password,
            host=LOOPBACK, port=self.port, database=DATABASE,
        )

    def tls_url(self, role, password):
        if self.tls_certificate is None or self.system_id is None or not self.port or self.port == PERSISTENT_PORT:
            raise SafetyError("The TLS endpoint must be a verified disposable cluster.")
        return self.url().set(
            username=role, password=password, host="localhost",
            query={
                "hostaddr": LOOPBACK, "sslmode": "verify-full", "sslrootcert": str(self.tls_certificate),
                "connect_timeout": "5", "options": "-c search_path=public,pg_catalog",
            },
        )

    def close(self):
        not_removed = []
        for kind, identifier in (
            ("container", self.container), ("network", self.network), ("volume", self.volume)
        ):
            if not identifier:
                continue
            try:
                self.owned_metadata(kind, identifier)
                self.docker(kind, "rm", *(["-f"] if kind == "container" else []), identifier)
            except (SafetyError, ValueError, KeyError):
                not_removed.append(kind)
        if not_removed:
            raise SafetyError(f"Review disposable resources for run {self.name}: {', '.join(not_removed)}.")


@contextmanager
def guarded_engine(target, server, *, tls_url=None):
    if tls_url is not None and tls_url != server.tls_url(tls_url.username, tls_url.password):
        raise SafetyError("Unexpected URL for the disposable TLS profile.")
    role = tls_url.username if tls_url is not None else ROLE

    def verify(connection):
        verify_live_identity(connection.connection.driver_connection, server.system_id, role)

    def on_connect(connection):
        try:
            if connection.engine.url != (tls_url if tls_url is not None else server.url()):
                raise SafetyError("SQLAlchemy connected through an unexpected database URL.")
            server.verify_resources()
            raw = connection.connection.driver_connection
            try:
                verify(connection)
            finally:
                raw.rollback()
        except Exception:
            connection.close()
            raise

    def before_sql(connection, _cursor, statement, *_args):
        # A failed subtransaction cannot answer the identity probe until it is rolled back.
        # Only SQLAlchemy's rollback command can bypass this probe. Writes and commits still verify.
        if (re.fullmatch(r"ROLLBACK TO SAVEPOINT sa_savepoint_[0-9]+", statement)
                and connection.connection.driver_connection.info.transaction_status == TransactionStatus.INERROR):
            return
        verify(connection)

    # Recheck the live identity on the physical connection before SQL and before commits.
    listeners = [("engine_connect", on_connect), ("before_cursor_execute", before_sql), ("commit", verify)]
    for name, listener in listeners:
        event.listen(target, name, listener)
    try:
        yield
    finally:
        for name, listener in listeners:
            event.remove(target, name, listener)


def build_engine(server):
    return create_engine(
        server.url(), poolclass=NullPool, hide_parameters=True,
        connect_args={"hostaddr": LOOPBACK, "connect_timeout": 5, "options": "-c search_path=public,pg_catalog"},
    )


def migrate(engine, revision="head"):
    config = Config(str(ROOT / "alembic.ini"))
    scripts = ScriptDirectory.from_config(config)
    expected = set(scripts.get_heads()) if revision == "head" else {scripts.get_revision(revision).revision}
    # The package reads settings at import time. The supplied connection handles all SQL.
    with TemporaryDirectory() as empty_dir, chdir(empty_dir), patch.dict(
        os.environ, {"DATABASE_URL": "postgresql+psycopg://127.0.0.1:1/unused"}
    ):
        with engine.begin() as connection:
            config.attributes["connection"] = connection
            command.upgrade(config, revision)
    with engine.connect() as observer:
        heads = set(observer.scalars(text("SELECT version_num FROM public.alembic_version")))
        table = observer.scalar(text("SELECT pg_catalog.to_regclass('public.jobs') IS NOT NULL"))
    if not expected or heads != expected or not table:
        raise SafetyError("A fresh connection could not see the committed Alembic migration.")
    print(f"Verified committed Alembic head: {', '.join(sorted(heads))}", flush=True)


class DurableFixtures:
    def __init__(self, engine, server):
        self.engine = engine
        self.server = server

    @pytest.fixture(scope="session")
    def durable_engine(self):
        return self.engine

    @pytest.fixture(scope="session")
    def disposable_server(self):
        return self.server


def run_suite(server, suite):
    args = ["-p", "no:cacheprovider", "-q", "-W", "error"]
    if suite == "aws-demo":
        return pytest.main([*args, "tests/test_aws_demo_postgres.py"], plugins=[DurableFixtures(None, server)])
    engine = build_engine(server)
    test_files = {
        "rollback": "tests/test_jobs_api.py",
        "durable": "tests/test_jobs_durable.py",
        "worker": "tests/test_worker.py",
        "job-lifecycle": "tests/test_job_lifecycle.py",
    }
    try:
        with guarded_engine(engine, server):
            migrate(engine)
            if suite in test_files:
                return pytest.main(
                    [*args, test_files[suite]],
                    plugins=[DurableFixtures(engine, server)],
                )

        # Apply the same guard to the existing suite's own isolated engine in this process.
        with guarded_engine(type(engine), server), patch.dict(
            os.environ, {"TEST_DATABASE_URL": server.url().render_as_string(hide_password=False)}
        ):
            return pytest.main([*args, "tests/test_jobs_api.py"])
    finally:
        engine.dispose()


@contextmanager
def tls_files(suite):
    if suite != "aws-demo":
        yield None
        return
    with TemporaryDirectory(prefix="operations-disposable-tls-") as directory:
        certificate = Path(directory) / "server.crt"
        key = Path(directory) / "server.key"
        try:
            subprocess.run(
                ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                 "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
                 "-out", str(certificate), "-keyout", str(key)],
                capture_output=True, check=True, timeout=15,
            )
        except (OSError, subprocess.SubprocessError):
            raise SafetyError("OpenSSL could not generate the disposable TLS certificate.") from None
        yield certificate, key


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", required=True,
                        choices=["rollback", "durable", "worker", "aws-demo", "existing-ci", "job-lifecycle"])
    suite = parser.parse_args().suite
    try:
        if suite == "existing-ci" and (
            os.environ.get("GITHUB_ACTIONS") != "true"
            or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted"
            or sys.platform != "linux"
        ):
            raise SafetyError("The existing-ci profile requires a GitHub-hosted Linux runner.")
        server = DisposablePostgres(PERSISTENT_PORT if suite == "existing-ci" else None)
        print(f"Provisioning disposable run {server.name}", flush=True)
        with chdir(ROOT), tls_files(suite) as tls:
            try:
                server.start(tls=tls)
                print(f"Verified disposable PostgreSQL 18 at {LOOPBACK}:{server.port}", flush=True)
                return run_suite(server, suite)
            finally:
                server.close()
    except SafetyError as error:
        print(error, file=sys.stderr)
        return 1
    except Exception:
        # Configuration/driver exceptions may contain sensitive DSN details.
        print("Disposable PostgreSQL verification failed. Check Docker and the migration configuration.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    def interrupt(_signal, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    raise SystemExit(main())
