"""Run the Helm verification in one named, disposable ARM64 kind cluster."""

import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep

import pytest

from scripts.test_container_stack import ROOT, StackError, built_image, context_socket, docker_command, local_builder


DIRECTORY = ROOT / "infra/kubernetes"
CHART = DIRECTORY / "chart"
TOOLS = json.loads((DIRECTORY / "tools.json").read_text())
PLATFORM = "linux/arm64"
POSTGRES_IMAGE = (
    "docker.io/library/postgres:18.7-alpine"
    "@sha256:0115267ab5a509022df9319c77be365cef335adb71556c75f60f5360ee247e71"
)
CONTEXT = "desktop-linux"
HEAD = "c9a70f16b842"
CLUSTER_LABEL = "io.x-k8s.kind.cluster"
RUN_LABEL = "io.prometheus.kind-test-run"
MIN_DISK = 15 * 1024**3


def run(*args, stage, env=None, timeout=30, stdin=None, check=True):
    try:
        result = subprocess.run(
            args, env=env, cwd=ROOT, timeout=timeout, input=stdin, text=True, capture_output=True,
        )
    except (OSError, subprocess.TimeoutExpired):
        raise StackError(f"{stage} could not complete within its limit.") from None
    if result.returncode and check:
        raise StackError(f"{stage} failed (exit {result.returncode}).")
    return result


def binary(name):
    pin = TOOLS[name]["version"]
    return str(Path.home() / ".local/opt" / name / pin.removeprefix("v") / name)


def guard(condition, message):
    if not condition:
        raise StackError(message)


def wait_for(predicate, timeout, message):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        value = predicate()
        if value:
            return value
        sleep(min(0.3, max(0, deadline - monotonic())))
    raise StackError(message)


def docker(*args, **options):
    return docker_command("--context", CONTEXT, *args, **options).stdout.strip()


def native_image(image):
    identifier, operating_system, arch = docker(
        "image", "inspect", "--format", "{{.Id}} {{.Os}} {{.Architecture}}", image
    ).split()
    guard((operating_system, arch) == ("linux", "arm64"), "Unexpected Docker image architecture.")
    return identifier


def docker_inventory():
    ids = docker("container", "ls", "-aq", "--no-trunc").splitlines()
    containers = {
        item: docker("container", "inspect", "--format",
                     "{{.Name}} {{.State.Status}} {{json .Mounts}}", item)
        for item in ids
    }
    return (
        containers,
        set(docker("volume", "ls", "-q").splitlines()),
        set(docker("network", "ls", "-q", "--no-trunc").splitlines()),
        set(docker("image", "ls", "--no-trunc", "--format", "{{.Repository}}:{{.Tag}} {{.ID}}").splitlines()),
    )


def verify_existing(before):
    after = docker_inventory()
    guard(all(after[0].get(key) == value for key, value in before[0].items())
          and all(old <= new for old, new in zip(before[1:], after[1:])),
          "Pre-existing Docker resources differ from the initial inventory.")
    print("Pre-existing Docker containers, volumes, networks and image references verified.", flush=True)


def verify_disk(name):
    guard(shutil.disk_usage(ROOT).free >= MIN_DISK, "Insufficient disk space on the host.")
    engine = docker("info", "--format", "{{.Architecture}} {{.MemTotal}}").split()
    guard(len(engine) == 2 and engine[0] in {"aarch64", "arm64"} and int(engine[1]) >= 6 * 1024**3,
          "The local Docker VM must supply native ARM64 and at least 6 GiB of memory.")
    # Use the cached Compose image only for df, by ID. The cluster pulls its own pinned image.
    image_id = native_image("postgres:18-alpine")
    label = name
    container = docker(
        "container", "create", "--pull", "never", "--name", f"{name}-disk",
        "--label", f"{RUN_LABEL}={label}", "--network", "none", "--read-only",
        "--tmpfs", "/var/lib/postgresql", "--entrypoint", "/bin/df", image_id, "-kP", "/",
    )
    metadata = '{{.Id}} {{index .Config.Labels "io.prometheus.kind-test-run"}}'
    try:
        guard(docker("container", "inspect", "--format", metadata, container) == f"{container} {label}",
              "The Docker disk probe could not prove ownership.")
        guard(docker("container", "inspect", "--format",
                     "{{.HostConfig.NetworkMode}} {{.HostConfig.ReadonlyRootfs}} {{len .Mounts}}", container)
              == "none true 0", "The Docker disk probe is not isolated.")
        report = docker("container", "start", "-a", container, timeout=20)
        available = int(report.splitlines()[-1].split()[3]) * 1024
        guard(available >= MIN_DISK, "Insufficient disk space in the Docker VM.")
        print(f"Docker VM free disk: {available / 1024**3:.1f} GiB.", flush=True)
    finally:
        guard(docker("container", "inspect", "--format", metadata, container) == f"{container} {label}",
              "Disk probe ownership changed before cleanup.")
        docker("container", "rm", "-f", container)


def verify_tools():
    guard(f'kind {TOOLS["kind"]["version"]} ' in run(binary("kind"), "version", stage="kind version").stdout,
          "Unexpected kind version.")
    helm = run(binary("helm"), "version", "--short", stage="Helm version").stdout
    guard(helm.startswith(f'{TOOLS["helm"]["version"]}+'), "Unexpected Helm version.")
    client = run("kubectl", "version", "--client", "-o", "json", stage="kubectl version").stdout
    client = json.loads(client)["clientVersion"]
    guard(client["platform"] == "darwin/arm64" and client["gitVersion"].startswith("v1.36."),
          "Use a native macOS ARM64 kubectl v1.36 client.")


@contextmanager
def node_image(stack, archive):
    pin = TOOLS["kubernetes"]
    tag = f"operations-kind-node:{stack.name}"
    if archive is None:
        archive = stack.directory / "kubernetes-server-linux-arm64.tar.gz"
        run("curl", "-fLsS", "--proto", "=https", "--max-time", "360", pin["archive"], "-o", str(archive),
            stage="Kubernetes release download", timeout=365)
    with archive.open("rb") as file:
        guard(hashlib.file_digest(file, "sha512").hexdigest() == pin["sha512"],
              "The Kubernetes release archive checksum did not match.")
    guard(not docker("image", "ls", "-q", tag), "The node image tag already exists.")
    stack.kind("build", "node-image", "--type", "file", "--base-image", pin["kindBaseImage"],
               "--image", tag, "--arch", "arm64", str(archive), timeout=480)
    image_id = native_image(tag)
    try:
        print(f'Built {pin["version"]} ARM64 node image {image_id}.', flush=True)
        yield tag, image_id
    finally:
        guard(native_image(tag) == image_id, "The run-owned node image changed.")
        docker("image", "rm", tag)


class KindStack:
    def __init__(self, directory):
        self.directory = directory
        self.name = "operations-kind-" + secrets.token_hex(6)
        self.config = directory / "kubeconfig"
        self.context = f"kind-{self.name}"
        self.node_name = f"{self.name}-control-plane"
        self.node_id = self.node_image_id = self.endpoint = self.namespace_uid = None
        self.node_volume = None
        self.prior_volumes = set()
        self.image = self.database_id = self.database_storage = None
        self.migration_verified = False
        self.env = {key: value for key, value in os.environ.items() if key in {
            "PATH", "HOME", "TMPDIR", "SSL_CERT_FILE", "SSL_CERT_DIR",
        }}
        self.env.update(DOCKER_CONTEXT=CONTEXT, BUILDX_BUILDER=CONTEXT,
                        KIND_EXPERIMENTAL_PROVIDER="docker", KUBECONFIG=str(self.config))

    def kind(self, *args, timeout=30, check=True):
        return run(binary("kind"), *args, stage=f"kind {args[0]}", env=self.env, timeout=timeout, check=check)

    def node(self, *, require_port):
        members = docker("container", "ls", "-aq", "--no-trunc", "--filter",
                         f"label={CLUSTER_LABEL}={self.name}").splitlines()
        if not members and self.node_id is None and not require_port:
            return None
        guard(len(members) == 1 and self.node_id in {None, members[0]}, "Unexpected kind node membership.")
        node_id = members[0]
        layout = (
            '{"id":{{json .Id}},"name":{{json .Name}},"image":{{json .Image}},'
            '"role":{{json (index .Config.Labels "io.x-k8s.kind.role")}},'
            '"ports":{{json .NetworkSettings.Ports}},"mounts":{{json .Mounts}},'
            '"network":{{json .HostConfig.NetworkMode}}}'
        )
        info = json.loads(docker("container", "inspect", "--format", layout, node_id))
        mounts = info["mounts"]
        volumes = [m for m in mounts if m["Type"] == "volume"]
        guard(len(volumes) == 1 and volumes[0]["Destination"] == "/var" and volumes[0]["Driver"] == "local"
              and re.fullmatch("[0-9a-f]{64}", volumes[0]["Name"]) and volumes[0]["Name"] not in self.prior_volumes
              and self.node_volume in {None, volumes[0]["Name"]}, "The kind node volume failed ownership verification.")
        self.node_volume = volumes[0]["Name"]
        guard(info["id"] == node_id and info["name"] == f"/{self.node_name}"
              and info["image"] == self.node_image_id and info["role"] == "control-plane"
              and info["network"] == "kind"
              and all(m["Type"] != "bind" or (
                  m["Source"] == "/lib/modules" and m["Destination"] == "/lib/modules" and not m["RW"]
              ) for m in mounts), "The kind node failed ownership or mount checks.")
        self.node_id = node_id
        if require_port:
            ports = info["ports"]
            guard(set(ports or {}) == {"6443/tcp"} and len(ports["6443/tcp"] or []) == 1,
                  "Unexpected kind port bindings.")
            binding = ports["6443/tcp"][0]
            port = int(binding["HostPort"])
            guard(binding["HostIp"] == "127.0.0.1" and 0 < port <= 65535 and port != 5432,
                  "The kind API is not on its own loopback port.")
            return f"https://127.0.0.1:{port}"
        return node_id

    def local_kubectl(self, *args, **options):
        return run("kubectl", "--kubeconfig", str(self.config), "--context", self.context,
                   "--namespace", self.name, "--request-timeout=12s", *args,
                   stage=f"kubectl {args[0]}", env=self.env, **options)

    def verify_target(self, *, namespace=True):
        guard(self.endpoint is not None and self.node(require_port=True) == self.endpoint,
              "The kind endpoint changed.")
        endpoint = self.local_kubectl("config", "view", "--minify",
                                      "-o", "jsonpath={.clusters[0].cluster.server}").stdout
        guard(endpoint == self.endpoint, "The temporary kubeconfig endpoint changed.")
        if namespace:
            record = self.local_kubectl("get", "namespace", self.name, "-o", "json").stdout
            metadata = json.loads(record)["metadata"]
            labels = metadata["labels"]
            guard(metadata["uid"] == self.namespace_uid and labels.get(RUN_LABEL) == self.name
                  and labels.get("pod-security.kubernetes.io/enforce") == "restricted",
                  "The run-owned, restricted namespace could not be verified.")

    def kube(self, *args, **options):
        self.verify_target()
        return self.local_kubectl(*args, **options)

    def get(self, *args):
        return json.loads(self.kube("get", *args, "-o", "json").stdout)

    def create(self, resource):
        return json.loads(self.kube("create", "-f", "-", "-o", "json", stdin=json.dumps(resource)).stdout)

    def secret(self, name, values):
        self.kube("create", "-f", "-", stdin=json.dumps({
            "apiVersion": "v1", "kind": "Secret",
            "metadata": {"name": name, "namespace": self.name},
            "immutable": True, "type": "Opaque", "stringData": values,
        }))

    def chart(self, command, release, stage, **settings):
        values = {"stage": stage, "appImage": self.image or "operations-local:lint", **settings}
        args = [binary("helm"), command, release, str(CHART), "--namespace", self.name]
        if command == "template":
            args.extend(("--kube-version", TOOLS["kubernetes"]["version"]))
        else:
            self.verify_target()
            args.extend(("--kubeconfig", str(self.config), "--kube-context", self.context,
                         "--install", "--wait", "--timeout", "120s", "--history-max", "3"))
        for key, value in values.items():
            args.extend(("--set-string" if isinstance(value, str) else "--set", f"{key}={value}"))
        return run(*args, stage=f"Helm {command} ({stage})", env=self.env, timeout=135).stdout

    def lint(self):
        for stage in ("database", "migration", "workloads"):
            run(binary("helm"), "lint", str(CHART), "--strict", "--namespace", self.name,
                "--set-string", f"stage={stage}", "--kube-version", TOOLS["kubernetes"]["version"],
                stage=f"Helm lint ({stage})", env=self.env)
            self.chart("template", "operations-lint", stage)

    @contextmanager
    def cluster(self, tag, image_id):
        guard(not self.config.exists()
              and not docker("container", "ls", "-aq", "--filter", f"label={CLUSTER_LABEL}={self.name}")
              and not docker("container", "ls", "-aq", "--filter", f"name=^/{self.node_name}$"),
              "The disposable cluster, node, or configuration already exists.")
        self.node_image_id = image_id
        self.prior_volumes = set(docker("volume", "ls", "-q").splitlines())
        try:
            self.kind("create", "cluster", "--name", self.name, "--config", str(DIRECTORY / "kind.yaml"),
                      "--kubeconfig", str(self.config), "--image", tag, "--retain", "--wait", "180s", timeout=300)
            self.endpoint = self.node(require_port=True)
            guard(self.config.is_file() and not self.config.is_symlink(), "Missing temporary kubeconfig.")
            self.config.chmod(0o600)
            self.verify_target(namespace=False)
            server = json.loads(self.local_kubectl("version", "-o", "json").stdout)["serverVersion"]
            guard(server["gitVersion"] == TOOLS["kubernetes"]["version"]
                  and server["platform"] == PLATFORM, "Unexpected Kubernetes server version or platform.")
            namespace = self.local_kubectl("create", "-f", "-", "-o", "json", stdin=json.dumps({
                "apiVersion": "v1", "kind": "Namespace",
                "metadata": {"name": self.name, "labels": {
                    RUN_LABEL: self.name, "pod-security.kubernetes.io/enforce": "restricted",
                    "pod-security.kubernetes.io/enforce-version": "v1.36",
                }},
            }))
            self.namespace_uid = json.loads(namespace.stdout)["metadata"]["uid"]
            self.verify_target()
            print(f"Verified {server['gitVersion']} cluster {self.name} and restricted namespace.", flush=True)
            yield
        finally:
            if self.node(require_port=False):
                self.kind("delete", "cluster", "--name", self.name, "--kubeconfig", str(self.config), timeout=120)
                guard(not docker("container", "ls", "-aq", "--filter", f"label={CLUSTER_LABEL}={self.name}"),
                      "A kind node remains after bounded cleanup.")
                guard(self.node_volume not in docker("volume", "ls", "-q").splitlines(),
                      "The verified disposable node volume remains.")
                print(f"Removed owned cluster {self.name}.", flush=True)

    def load(self, image):
        self.image = image
        self.verify_target()
        self.kind("load", "docker-image", "--name", self.name, image, timeout=120)

    def dry_runs(self):
        for stage in ("database", "migration", "workloads"):
            rendered = self.chart("template", f"operations-{stage}", stage)
            self.kube("apply", "--dry-run=server", "--validate=strict", "-f", "-", stdin=rendered)
        manifest = self.pod_manifest("admission-rejected", "probe", ["python", "-V"])
        manifest["spec"]["hostNetwork"] = True
        denied = self.kube("create", "--dry-run=server", "-f", "-", stdin=json.dumps(manifest), check=False)
        guard(denied.returncode and "violates PodSecurity" in denied.stderr, "Restricted admission was not enforced.")

    def pod_manifest(self, name, component, command, *, use_database=False):
        container = {
            "name": "probe", "image": self.image, "imagePullPolicy": "Never", "command": command,
            "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                "capabilities": {"drop": ["ALL"]}},
            "resources": {"requests": {"cpu": "50m", "memory": "96Mi"},
                          "limits": {"cpu": "300m", "memory": "192Mi"}},
        }
        if use_database:
            container["env"] = [
                {"name": "DATABASE_URL", "valueFrom": {"secretKeyRef": {"name": "postgres-runtime", "key": "url"}}},
                {"name": "REQUIRE_DISPOSABLE_DB", "value": "true"},
                {"name": "EXPECTED_DB_SYSTEM_ID", "value": self.database_id},
            ]
        return {
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": name, "namespace": self.name, "labels": {"component": component}},
            "spec": {
                "automountServiceAccountToken": False, "restartPolicy": "Never", "activeDeadlineSeconds": 120,
                "securityContext": {"runAsNonRoot": True, "runAsUser": 10001, "runAsGroup": 10001,
                                    "seccompProfile": {"type": "RuntimeDefault"}},
                "containers": [container],
            },
        }

    def postgres_storage(self):
        database = self.get("pod", "db-0")
        owner = self.get("statefulset", "db")["metadata"]["uid"]
        guard(any(ref["kind"] == "StatefulSet" and ref["uid"] == owner
                  for ref in database["metadata"]["ownerReferences"]),
              "PostgreSQL Pod is not controlled by the owned StatefulSet.")
        spec = database["spec"]
        claims = [
            (v["name"], v.get("persistentVolumeClaim", {}).get("claimName")) for v in spec["volumes"]
            if "persistentVolumeClaim" in v
        ]
        guard(claims == [("data", "data-db-0")] and not any("hostPath" in v for v in spec["volumes"])
              and spec["nodeName"] == self.node_name and len(spec["containers"]) == 1
              and spec["containers"][0]["image"] == POSTGRES_IMAGE,
              "PostgreSQL Pod did not match the owned node and claim.")
        claim = self.get("pvc", "data-db-0")
        guard(claim["status"]["phase"] == "Bound" and claim["spec"]["storageClassName"] == "standard",
              "Unexpected PostgreSQL volume claim.")
        volume = self.get("pv", claim["spec"]["volumeName"])
        ref = volume["spec"]["claimRef"]
        path = volume["spec"].get("hostPath", {}).get("path", "")
        guard((ref["uid"], ref["namespace"], ref["name"]) == (claim["metadata"]["uid"], self.name, "data-db-0")
              and path.startswith("/var/local-path-provisioner/") and ".." not in Path(path).parts,
              "PostgreSQL volume was not provisioned for this namespace in the kind node.")
        identity = (claim["metadata"]["uid"], volume["metadata"]["uid"])
        guard(self.database_storage in {None, identity}, "The PostgreSQL claim or volume changed.")
        self.database_storage = identity
        return database["metadata"]["uid"]

    def postgres(self, query, *, write=False):
        self.postgres_storage()
        if write:
            guard(bool(self.database_id), "A PostgreSQL write requires a verified system identifier.")
            query = f"""BEGIN;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '1s';
DO $guard$ BEGIN
  IF pg_catalog.current_database() <> 'operations_test' OR current_user <> 'disposable_test'
     OR (SELECT system_identifier FROM pg_catalog.pg_control_system()) <> {int(self.database_id)}
  THEN RAISE EXCEPTION 'Disposable database identity mismatch';
  END IF;
END $guard$;
{query}
COMMIT;"""
        return self.kube(
            "exec", "-i", "db-0", "-c", "postgres", "--", "psql", "-XAtwq", "-v", "ON_ERROR_STOP=1",
            "-h", "/var/run/postgresql", "-U", "disposable_test", "-d", "operations_test",
            stdin=query, timeout=20,
        ).stdout.strip()

    def verify_database_identity(self):
        identity = self.postgres(
            "SELECT current_database(), current_user, system_identifier, "
            "current_setting('server_version_num')::int / 10000 FROM pg_catalog.pg_control_system();"
        ).split("|")
        guard(len(identity) == 4 and identity[:2] == ["operations_test", "disposable_test"]
              and re.fullmatch("[1-9][0-9]{0,19}", identity[2]) and identity[3] == "18"
              and self.database_id in {None, identity[2]}, "Unexpected PostgreSQL database, version, or identity.")
        self.database_id = identity[2]

    def setup_database(self):
        self.secret("postgres-bootstrap", {"password": secrets.token_hex(24)})
        self.chart("upgrade", "operations-db", "database")
        self.verify_database_identity()
        passwords = {role: secrets.token_hex(24) for role in ("integration_app", "integration_migrator")}
        role_sql = []
        for role, password in passwords.items():
            role_sql.extend((
                f"CREATE ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD '{password}';",
                f"GRANT CONNECT ON DATABASE operations_test TO {role};",
                f"GRANT USAGE ON SCHEMA public TO {role};",
                f"GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO {role};",
            ))
        self.postgres(
            "SET LOCAL password_encryption = 'scram-sha-256';\n"
            "REVOKE ALL ON DATABASE operations_test FROM PUBLIC;\n"
            "REVOKE CREATE ON SCHEMA public FROM PUBLIC;\n"
            + "\n".join(role_sql) + "\nGRANT CREATE ON SCHEMA public TO integration_migrator;",
            write=True,
        )
        for role, secret in (("integration_app", "postgres-runtime"),
                             ("integration_migrator", "postgres-migrator")):
            self.secret(secret, {"url": f"postgresql+psycopg://{role}:{passwords[role]}@db:5432/operations_test"})

    def migrate(self, *, reject=False):
        self.verify_database_identity()
        name = "migrate-rejected" if reject else "migrate"
        expected_id = str(int(self.database_id) ^ 1) if reject else self.database_id
        job = self.chart("template", "operations-migration", "migration",
                         databaseSystemId=expected_id, migrationName=name)
        self.kube("create", "-f", "-", stdin=job)
        condition = "Failed" if reject else "Complete"
        self.kube("wait", f"--for=condition={condition}", f"job/{name}", "--timeout=105s", timeout=115)
        if not reject:
            revision = self.postgres("SELECT version_num FROM public.alembic_version;")
            guard(revision == HEAD, "The Job did not commit the release revision.")
            self.migration_verified = True

    def install_workloads(self, **settings):
        guard(self.migration_verified and self.postgres("SELECT version_num FROM public.alembic_version;") == HEAD,
              "Workloads require a completed migration Job and the committed revision.")
        self.chart("upgrade", "operations-app", "workloads", databaseSystemId=self.database_id, **settings)

    def rollback_workloads(self):
        guard(self.migration_verified and self.postgres("SELECT version_num FROM public.alembic_version;") == HEAD,
              "Workload rollback requires the unchanged, compatible schema.")
        self.verify_target()
        run(binary("helm"), "rollback", "operations-app", "1", "--namespace", self.name,
            "--kubeconfig", str(self.config), "--kube-context", self.context,
            "--wait", "--timeout", "120s", stage="Helm workload rollback", env=self.env, timeout=135)

    @contextmanager
    def forward_api(self):
        pods = self.get("pods", "-l", "component=api")["items"]
        active = [p for p in pods if not p["metadata"].get("deletionTimestamp") and p["status"]["phase"] == "Running"]
        guard(len(active) == 1, "Expected one running API Pod.")
        name = active[0]["metadata"]["name"]
        self.verify_target()
        args = ("kubectl", "--kubeconfig", str(self.config), "--context", self.context, "--namespace", self.name,
                "port-forward", "--address", "127.0.0.1", f"pod/{name}", ":8000")
        with TemporaryDirectory(prefix="operations-kind-forward-", dir=self.directory) as directory:
            output = Path(directory) / "port"
            with output.open("w") as log:
                process = subprocess.Popen(args, cwd=ROOT, env=self.env, stdout=log, stderr=subprocess.DEVNULL)
                try:
                    def address():
                        guard(process.poll() is None, "The API port-forward exited before serving traffic.")
                        return re.search(r"(?m)^Forwarding from 127\.0\.0\.1:([0-9]+) -> 8000$", output.read_text())

                    port = int(wait_for(address, 12, "The API port-forward did not become ready.")[1])
                    guard(port != 5432, "The API forward conflicts with the development database port.")
                    yield f"http://127.0.0.1:{port}", active[0]
                finally:
                    if process.poll() is None:
                        process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)


class Fixtures:
    def __init__(self, stack):
        self.stack = stack

    @pytest.fixture(scope="session")
    def kind_stack(self):
        return self.stack


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, help="Use an already downloaded Kubernetes release archive.")
    parser.add_argument("--render-only", action="store_true", help="Lint and render without Docker or Kubernetes.")
    args = parser.parse_args()
    try:
        verify_tools()
        with TemporaryDirectory(prefix="operations-kind-") as directory:
            stack = KindStack(Path(directory))
            stack.lint()
            print("Helm lint and render passed for all release stages.", flush=True)
            if args.render_only:
                return 0
            context_socket(CONTEXT)
            before = docker_inventory()
            verify_disk(stack.name)
            builder = local_builder(CONTEXT, PLATFORM)
            try:
                with node_image(stack, args.archive) as (tag, image_id), built_image(CONTEXT, builder, PLATFORM) as (image, _):
                    with stack.cluster(tag, image_id):
                        stack.load(image)
                        stack.dry_runs()
                        return pytest.main(
                            ["-p", "no:cacheprovider", "-q", "-rA", "--tb=short", "-W", "error",
                             "tests/test_kind_stack.py"], plugins=[Fixtures(stack)],
                        )
            finally:
                verify_existing(before)
    except StackError as error:
        print(error, file=sys.stderr)
        return 1
    except Exception:
        print("Local Kubernetes verification failed.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    def interrupt(_signal, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    raise SystemExit(main())
