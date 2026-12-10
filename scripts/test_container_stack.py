"""Build and verify the application image using only run-owned Docker resources."""

import argparse
import json
import os
import re
import secrets
import shutil
import signal
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep

import psycopg
import pytest


ROOT = Path(__file__).resolve().parents[1]
LABEL = "io.prometheus.container-test-run"
BUILD_LABEL = "io.prometheus.container-test-build"
POSTGRES_IMAGE = (
    "docker.io/library/postgres:18.7-alpine@sha256:"
    "0115267ab5a509022df9319c77be365cef335adb71556c75f60f5360ee247e71"
)
COLLECTOR_IMAGE = (
    "docker.io/prom/prometheus:v3.13.5@sha256:"
    "aafa9d694e6a883c02db516d9f6e5b84e14195f49a2a6456a4cca815edda72b9"
)
COLLECTOR_TMPFS = "uid=65534,gid=65534,mode=0700,size=268435456"
SERVICE_PORTS = {"db": 5432, "api": 8000, "collector": 9090}
SERVICES = {"db", "api", "worker", "migrate"}
MONITOR_SERVICES = {"queue-metrics", "collector"}
DATABASE = "operations_test"
APP_ROLE = "integration_app"
MIGRATOR_ROLE = "integration_migrator"
IDENTITY_SQL = (
    "SELECT pg_catalog.current_database(), current_user, system_identifier "
    "FROM pg_catalog.pg_control_system()"
)


class StackError(RuntimeError):
    """A safe diagnostic, without Docker stderr, environment, or connection details."""


def docker_command(*args, env=None, input_text=None, allow_failure=False, timeout=60):
    try:
        result = subprocess.run(
            ["docker", *args], input=input_text, env=env, cwd=ROOT,
            capture_output=True, text=True, timeout=timeout,
        )
    except (OSError, subprocess.TimeoutExpired):
        raise StackError("Docker command could not complete within its limit.") from None
    if result.returncode and not allow_failure:
        operation = " ".join(args[2:4] if args[0] == "--context" else args[:2])
        raise StackError(f"Docker {operation} failed. Check the local Docker service and build inputs.")
    return result


def context_socket(context):
    socket = docker_command(
        "context", "inspect", "--format", "{{.Endpoints.docker.Host}}", context
    ).stdout.strip()
    if not socket.startswith("unix:///"):
        raise StackError("Container verification requires a local Unix-socket Docker context.")
    return socket


def local_context():
    context = docker_command("context", "show").stdout.strip()
    context_socket(context)
    return context


def local_builder(context, platform):
    socket = context_socket(context)
    report = docker_command("--context", context, "buildx", "inspect", context).stdout
    header, separator, nodes = report.partition("Nodes:")

    def fields(section, name):
        return re.findall(rf"(?m)^{name}:[ \t]*([^\r\n]+)", section)

    endpoints = fields(nodes, "Endpoint")
    platforms = fields(nodes, "Platforms")
    if (
        not separator or fields(header, "Name") != [context] or fields(header, "Driver") != ["docker"]
        or len(fields(nodes, "Name")) != 1 or len(endpoints) != 1
        or endpoints[0] not in {context, socket} or fields(nodes, "Status") != ["running"]
        or len(platforms) != 1
        or platform not in {value.strip().rstrip("*") for value in platforms[0].split(",")}
    ):
        raise StackError("Buildx must use the running local context builder with one Docker node.")
    return context


def assert_loopback(bindings, service, *, started, service_ports=SERVICE_PORTS):
    port = service_ports.get(service)
    if port is None:
        if any((bindings or {}).values()):
            raise StackError("A private service unexpectedly published a port.")
        return None
    key = f"{port}/tcp"
    if set(bindings or {}) != {key}:
        raise StackError("Unexpected Compose port mapping.")
    entries = bindings[key]
    if not entries or len(entries) != 1 or entries[0]["HostIp"] != "127.0.0.1":
        raise StackError("A Compose port was not bound to IPv4 loopback.")
    assigned = entries[0]["HostPort"]
    if started:
        if not assigned.isdecimal() or not 0 < int(assigned) < 65536 or int(assigned) == 5432:
            raise StackError("The disposable service did not get a safe assigned host port.")
        return int(assigned)
    if assigned not in {"", "0"}:
        raise StackError("Compose must dynamically assign the host ports.")
    return None


def inspect_image(context, tag):
    result = docker_command(
        "--context", context, "image", "inspect", "--format",
        '{"id":{{json .Id}},"labels":{{json .Config.Labels}},"size":{{.Size}},'
        '"os":{{json .Os}},"arch":{{json .Architecture}},"user":{{json .Config.User}},"layers":{{json .RootFS.Layers}}}',
        tag,
    )
    return json.loads(result.stdout)


def write_build_context(directory):
    for name in ("Dockerfile", ".dockerignore", ".python-version", "pyproject.toml", "uv.lock", "README.md", "alembic.ini"):
        shutil.copyfile(ROOT / name, directory / name)
    for name in ("src/cloud_native_operations_platform", "migrations", "migrations/versions"):
        (directory / name).mkdir(parents=True, exist_ok=True)
        for path in (ROOT / name).glob("*.py"):
            shutil.copyfile(path, directory / name / path.name)
    shutil.copyfile(ROOT / "migrations/script.py.mako", directory / "migrations/script.py.mako")


@contextmanager
def built_image(context, builder, platform, *, sqs=False):
    run_id = secrets.token_hex(12)
    tag = f"prometheus-container-test:{run_id}"
    image_lookup = ("--context", context, "image", "ls", "-q", tag)
    if docker_command(*image_lookup).stdout.strip():
        raise StackError("The disposable image tag already exists.")
    digest = None
    try:
        with TemporaryDirectory(prefix="prometheus-container-build-") as workspace:
            directory = Path(workspace)
            write_build_context(directory)
            build_args = (
                "--context", context, "buildx", "build", "--builder", builder, "--load", "--platform", platform,
                *(("--build-arg", "OPERATIONS_SQS=1") if sqs else ()),
                "--label", f"{BUILD_LABEL}={run_id}", "--tag", tag, str(directory),
            )
            start = monotonic()
            docker_command(*build_args, timeout=240)
            first_elapsed = monotonic() - start
            first = inspect_image(context, tag)
            canary = f"synthetic-ignored-{secrets.token_hex(12)}"
            for name in (".env", ".git/config", ".venv/canary", "src/cloud_native_operations_platform/.env"):
                path = directory / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(canary)
            start = monotonic()
            build = docker_command(*build_args, timeout=180)
            repeat_elapsed = monotonic() - start
            repeated = inspect_image(context, tag)
            history = docker_command("--context", context, "image", "history", "--no-trunc", tag)
            if first["layers"] != repeated["layers"]:
                raise StackError("The repeat build changed the runtime filesystem layers.")
            if (
                any(canary in output for output in (build.stdout, build.stderr, history.stdout))
                or any(
                    f'{image["os"]}/{image["arch"]}' != platform
                    or image["user"] != "10001:10001"
                    or (image["labels"] or {}).get(BUILD_LABEL) != run_id
                    for image in (first, repeated)
                )
            ):
                raise StackError("The image failed platform, user, or build-context verification.")
            digest = repeated["id"]
            print(
                f"Image {platform}, {first['size']:,} bytes; build/load {first_elapsed:.2f}s; "
                f"cached repeat {repeat_elapsed:.2f}s, identical filesystem layers.", flush=True,
            )
        yield tag, digest
    finally:
        candidate = docker_command(*image_lookup)
        if candidate.stdout.strip():
            image = inspect_image(context, tag)
            if (image["labels"] or {}).get(BUILD_LABEL) != run_id or (digest and image["id"] != digest):
                raise StackError("The test image is no longer attributable to this run.")
            docker_command("--context", context, "image", "rm", tag)


class ContainerStack:
    service_ports = SERVICE_PORTS
    replicated_services = frozenset({"worker"})
    extra_files = ()
    extra_services = frozenset()

    def __init__(self, context, image, image_id, platform, *, observability=False):
        self.context = context
        self.image_id = image_id
        self.observability = observability
        self.name = f"prometheus-stack-{secrets.token_hex(12)}"
        self.bootstrap_password = secrets.token_hex(24)
        self.password = secrets.token_hex(24)
        self.migration_password = secrets.token_hex(24)
        self.rejected_password = secrets.token_hex(24)
        self.system_id = None
        self.db_port = None
        self.cleanup_enabled = False
        self.environment = {
            **{name: value for name, value in os.environ.items()
               if not name.startswith(("COMPOSE_", "STACK_")) and name != "DATABASE_URL"},
            "STACK_RUN_ID": self.name,
            "STACK_PLATFORM": platform,
            "STACK_IMAGE": image,
            "STACK_BOOTSTRAP_PASSWORD": self.bootstrap_password,
        }

    def docker(self, *args, **options):
        return docker_command("--context", self.context, *args, **options)

    def compose(self, *args, allow_failure=False, **options):
        files = ["-f", str(ROOT / "compose.integration.yaml")]
        if self.observability:
            files.extend(("-f", str(ROOT / "compose.observability.yaml")))
        for path in self.extra_files:
            files.extend(("-f", str(ROOT / path)))
        result = self.docker(
            "compose", "--env-file", "/dev/null", "--project-name", self.name,
            *files, *args, env=self.environment, allow_failure=True, **options,
        )
        if result.returncode and not allow_failure:
            raise StackError(f"Docker Compose {args[0]} failed.")
        return result

    def owned(self, kind, identifier, *, timeout=60):
        templates = {
            "container": '{"id":{{json .Id}},"name":{{json .Name}},"labels":{{json .Config.Labels}},'
            '"image":{{json .Image}},"image_name":{{json .Config.Image}},'
            '"user":{{json .Config.User}},"mounts":{{json .Mounts}},'
            '"network":{{json .HostConfig.NetworkMode}},"networks":{{json .NetworkSettings.Networks}},'
            '"bindings":{{json .HostConfig.PortBindings}},"ports":{{json .NetworkSettings.Ports}},'
            '"state":{{json .State}}}',
            "network": '{"id":{{json .Id}},"labels":{{json .Labels}},"driver":{{json .Driver}}}',
            "volume": '{"id":{{json .Name}},"labels":{{json .Labels}},"driver":{{json .Driver}}}',
        }
        result = self.docker(kind, "inspect", "--format", templates[kind], identifier, timeout=timeout)
        resource = json.loads(result.stdout)
        labels = resource["labels"] or {}
        if (
            resource["id"] != identifier
            or labels.get(LABEL) != self.name
            or labels.get("com.docker.compose.project") != self.name
        ):
            raise StackError(f"Could not verify ownership of the Compose {kind}.")
        return resource

    def resources(self, kind):
        return self.docker(
            kind, "ls", "--quiet",
            *([] if kind == "volume" else ["--no-trunc"]),
            *(["--all"] if kind == "container" else []),
            "--filter", f"label=com.docker.compose.project={self.name}",
        ).stdout.splitlines()

    def service(self, name, *, started=False):
        return self.replicas(name, count=1, started=started)[0]

    def replicas(self, name, *, count, started=False):
        allowed = SERVICES | self.extra_services
        if self.observability:
            allowed |= MONITOR_SERVICES
        if name not in allowed:
            raise StackError("Unknown Compose service.")
        if type(count) is not int or count < 1 or (count != 1 and name not in self.replicated_services):
            raise StackError("Only the worker may have multiple verified replicas.")
        identifiers = self.compose("ps", "--all", "--quiet", name).stdout.splitlines()
        if len(set(identifiers)) != count or len(identifiers) != count:
            raise StackError("Unexpected number of owned Compose containers.")
        networks = self.resources("network")
        if len(networks) != 1 or self.owned("network", networks[0])["driver"] != "bridge":
            raise StackError("Expected one owned bridge network.")
        return [self.verify_replica(name, identifier, networks[0], started=started)
                for identifier in identifiers]

    def verify_replica(self, name, identifier, network_id, *, started):
        resource = self.owned("container", identifier)
        if (
            resource["labels"].get("com.docker.compose.service") != name
            or resource["network"] != f"{self.name}_default"
        ):
            raise StackError("The container is outside the expected Compose network.")
        mounts = resource["mounts"] or []
        if name == "db":
            if resource["image_name"] != POSTGRES_IMAGE or len(mounts) != 1:
                raise StackError("The database image or mounts do not match the disposable stack.")
            mount = mounts[0]
            if (mount["Type"], mount["Destination"], mount.get("Name"), mount["RW"]) != (
                "volume", "/var/lib/postgresql", f"{self.name}_pgdata", True,
            ):
                raise StackError("PostgreSQL must use the run-owned writable volume only.")
            if self.owned("volume", mount["Name"])["driver"] != "local":
                raise StackError("The database volume is not local.")
        elif name == "collector":
            binds = [mount for mount in mounts if mount["Type"] != "tmpfs"]
            limits = self.docker(
                "container", "inspect", "--format",
                '{"cpus":{{.HostConfig.NanoCpus}},"memory":{{.HostConfig.Memory}},'
                '"swap":{{.HostConfig.MemorySwap}},"pids":{{json .HostConfig.PidsLimit}},'
                '"tmpfs":{{json (index .HostConfig "Tmpfs")}},"read_only":{{.HostConfig.ReadonlyRootfs}}}',
                resource["id"],
            )
            if (
                resource["image_name"] != COLLECTOR_IMAGE or resource["user"] != "65534:65534"
                or len(binds) != 1 or binds[0]["Type"] != "bind"
                or binds[0]["Source"] != str(ROOT / "monitoring")
                or binds[0]["Destination"] != "/etc/operations-monitoring" or binds[0]["RW"]
                or json.loads(limits.stdout) != {
                    "cpus": 500_000_000, "memory": 512 * 1024**2, "swap": 512 * 1024**2,
                    "pids": 64, "tmpfs": {"/prometheus": COLLECTOR_TMPFS}, "read_only": True,
                }
            ):
                raise StackError("The collector image, mount, user, or resource limits are incorrect.")
        elif mounts or resource["image"] != self.image_id or resource["user"] != "10001:10001":
            raise StackError("An application service does not match the non-root image and mount policy.")
        if name == "queue-metrics" and resource["name"] != f"/{self.name}-queue-metrics":
            raise StackError("The queue metrics service must have the fixed, single-replica name.")
        assert_loopback(resource["bindings"], name, started=False, service_ports=self.service_ports)
        if started:
            attached = resource["networks"] or {}
            if set(attached) != {f"{self.name}_default"} or attached[f"{self.name}_default"]["NetworkID"] != network_id:
                raise StackError("The running container is not attached to the run-owned network.")
            resource["host_port"] = assert_loopback(
                resource["ports"], name, started=True, service_ports=self.service_ports,
            )
        return resource

    def postgres(self, sql, *, timeout=10):
        # Run only inside the verified container, through its local socket.
        db = self.service("db", started=True)
        return self.docker(
            "exec", "-i", db["id"], "psql", "-XAtwq", "-v", "ON_ERROR_STOP=1",
            "-U", "disposable_test", "-d", DATABASE, input_text=sql, timeout=timeout,
        ).stdout.strip()

    def verified_admin_write(self, sql):
        if self.system_id is None:
            raise StackError("Database ownership must be verified before an administrative write.")
        return self.postgres(
            "BEGIN; DO $guard$ BEGIN "
            f"IF pg_catalog.current_database() <> '{DATABASE}' OR current_user <> 'disposable_test' "
            f"OR (SELECT system_identifier FROM pg_catalog.pg_control_system()) <> {self.system_id} THEN "
            "RAISE EXCEPTION 'Disposable bootstrap identity mismatch'; END IF; END; $guard$;"
            f"{sql} COMMIT;"
        )

    def start_database(self, *, timeout=30):
        identifier = self.service("db")["id"]
        deadline = monotonic() + timeout
        # Compose 2.38.2 supports plain start but has no start --wait flags.
        result = self.compose("start", "db", allow_failure=True, timeout=timeout)
        if result.returncode:
            raise StackError(f"Docker Compose could not start disposable PostgreSQL (exit code {result.returncode}).")

        state = health = "unknown"
        while (remaining := deadline - monotonic()) > 0:
            status = self.owned("container", identifier, timeout=min(remaining, 5))["state"]
            state = status.get("Status", "unknown")
            health = (status.get("Health") or {}).get("Status", "unknown")
            # Never report Docker's free-form errors or healthcheck output.
            if state not in ("created", "running", "restarting", "paused", "removing", "exited", "dead"):
                state = "unknown"
            if health not in ("starting", "healthy", "unhealthy"):
                health = "unknown"
            if state == "running" and health == "healthy":
                return
            if state in ("exited", "dead") or health == "unhealthy":
                exit_code = status.get("ExitCode")
                exit_code = exit_code if type(exit_code) is int else "unknown"
                raise StackError(
                    f"Disposable PostgreSQL failed its startup check (state {state}, health {health}, "
                    f"exit code {exit_code})."
                )
            sleep(max(0, min(0.25, deadline - monotonic())))
        raise StackError(
            f"Disposable PostgreSQL was not healthy after {timeout}s (state {state}, health {health})."
        )

    def prepare(self, *, fault=None):
        if self.cleanup_enabled or any(self.resources(kind) for kind in ("container", "network", "volume")):
            raise StackError("The disposable Compose project already exists.")
        # Never remove anything if this invocation failed to establish an empty project.
        self.cleanup_enabled = True
        self.compose("create", "db")
        self.start_database()
        self.db_port = self.service("db", started=True)["host_port"]
        identity = self.postgres(IDENTITY_SQL + ";").split("|")
        if len(identity) != 3 or identity[:2] != [DATABASE, "disposable_test"] or not identity[2].isdecimal():
            raise StackError("The owned PostgreSQL container reported an unexpected identity.")
        self.system_id = int(identity[2])
        # Generated hex credentials go through stdin and Docker output stays captured.
        self.verified_admin_write(
            "SET LOCAL password_encryption = 'scram-sha-256';"
            f"REVOKE ALL ON DATABASE {DATABASE} FROM PUBLIC;"
            "REVOKE CREATE ON SCHEMA public FROM PUBLIC;"
            f"CREATE ROLE {APP_ROLE} LOGIN PASSWORD '{self.password}';"
            f"CREATE ROLE {MIGRATOR_ROLE} LOGIN PASSWORD '{self.migration_password}';"
            f"GRANT CONNECT ON DATABASE {DATABASE} TO {APP_ROLE}, {MIGRATOR_ROLE};"
            f"GRANT USAGE ON SCHEMA public TO {APP_ROLE}, {MIGRATOR_ROLE};"
            f"GRANT CREATE ON SCHEMA public TO {MIGRATOR_ROLE};"
            f"GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO {APP_ROLE}, {MIGRATOR_ROLE};"
        )
        runtime_password = self.rejected_password if fault == "bad-password" else self.password
        migration_password = self.rejected_password if fault == "bad-password" else self.migration_password
        self.environment["STACK_DATABASE_URL"] = (
            f"postgresql+psycopg://{APP_ROLE}:{runtime_password}@db:5432/{DATABASE}"
        )
        self.environment["STACK_MIGRATION_DATABASE_URL"] = (
            f"postgresql+psycopg://{MIGRATOR_ROLE}:{migration_password}@db:5432/{DATABASE}"
        )
        self.environment["STACK_SYSTEM_ID"] = (
            "" if fault == "missing-cluster" else str(self.system_id + (fault == "wrong-cluster"))
        )
        self.compose("create", "--no-recreate", "api", "worker")
        for name in SERVICES:
            self.service(name)

    def restart_database(self):
        self.start_database()
        identity = self.postgres(IDENTITY_SQL + ";")
        if identity != f"{DATABASE}|disposable_test|{self.system_id}":
            raise StackError("PostgreSQL did not restart with its original cluster identity.")
        self.db_port = self.service("db", started=True)["host_port"]

    def start_monitoring(self):
        if not self.observability:
            raise StackError("Monitoring requires the opt-in disposable overlay.")
        self.service("db", started=True)
        self.compose("create", "--no-recreate", "queue-metrics", "collector")
        for name in sorted(MONITOR_SERVICES):
            self.service(name)
        self.compose("start", "queue-metrics", "collector")
        for name in sorted(MONITOR_SERVICES):
            self.service(name, started=True)

    def redacted_logs(self):
        result = self.compose("logs", "--no-color")
        logs = result.stdout + result.stderr
        if any(secret in logs for secret in (
            self.password, self.migration_password, self.rejected_password, self.bootstrap_password,
        )):
            raise StackError("A generated credential appeared in container logs; output withheld.")
        return logs

    @contextmanager
    def observer(self):
        db = self.service("db", started=True)
        if db["host_port"] != self.db_port:
            raise StackError("The disposable database endpoint changed.")
        try:
            with psycopg.connect(
                hostaddr="127.0.0.1", port=self.db_port, dbname=DATABASE, user=APP_ROLE,
                password=self.password, connect_timeout=3, autocommit=True,
                options="-c default_transaction_read_only=on -c statement_timeout=3000ms",
            ) as connection:
                if connection.execute(IDENTITY_SQL).fetchone() != (DATABASE, APP_ROLE, self.system_id):
                    raise StackError("Read-only observer reached an unexpected PostgreSQL instance.")
                yield connection
        except psycopg.Error:
            raise StackError("The verified read-only observer could not complete its check.") from None

    def close(self):
        if not self.cleanup_enabled:
            return
        resources = {}
        for kind in ("container", "network", "volume"):
            resources[kind] = self.resources(kind)
            for identifier in resources[kind]:
                self.owned(kind, identifier)
        for kind, identifiers in resources.items():
            for identifier in identifiers:
                self.owned(kind, identifier)
                self.docker(kind, "rm", *(["-f"] if kind == "container" else []), identifier)
        if any(self.resources(kind) for kind in resources):
            raise StackError("Verified disposable resource cleanup is incomplete.")
        self.cleanup_enabled = False


class ContainerFixtures:
    def __init__(self, context, image, image_id, platform, *, observability):
        self.context = context
        self.image = image
        self.image_id = image_id
        self.platform = platform
        self.observability = observability

    @contextmanager
    def disposable_stack(self, *, observability=False):
        stack = ContainerStack(self.context, self.image, self.image_id, self.platform, observability=observability)
        print(f"Disposable Compose project: {stack.name}", flush=True)
        try:
            yield stack
        finally:
            stack.close()

    @pytest.fixture
    def stack(self):
        with self.disposable_stack() as stack:
            yield stack

    @pytest.fixture
    def monitored_stack(self):
        if not self.observability:
            pytest.skip("Use --observability to verify the disposable monitoring overlay.")
        with self.disposable_stack(observability=True) as stack:
            yield stack


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--platform", required=True, choices=["linux/arm64", "linux/amd64"])
    parser.add_argument("--observability", action="store_true", help="Verify the optional monitoring overlay.")
    args = parser.parse_args()
    platform = args.platform
    try:
        context = local_context()
        builder = local_builder(context, platform)
        print(f"Verified local Docker Buildx builder: {builder}", flush=True)
        with built_image(context, builder, platform) as (image, image_id):
            return pytest.main(
                ["-p", "no:cacheprovider", "-q", "-W", "error", "-rP", "tests/test_container_stack.py"],
                plugins=[ContainerFixtures(context, image, image_id, platform, observability=args.observability)],
            )
    except StackError as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    def interrupt(_signal, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    raise SystemExit(main())
