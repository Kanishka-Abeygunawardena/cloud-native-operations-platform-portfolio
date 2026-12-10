"""Integration checks run by the guarded, disposable kind runner."""

from collections import Counter
from hashlib import sha256
import json
from time import sleep
from types import SimpleNamespace
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener

import pytest

from scripts.test_container_stack import StackError
from scripts.test_kind_stack import HEAD, KindStack, wait_for


OPENER = build_opener(ProxyHandler({}))
SOCKET_PROBE = """
import socket
import sys

address = socket.getaddrinfo('db', 5432, socket.AF_INET, socket.SOCK_STREAM)[0][-1]
try:
    with socket.create_connection(address, timeout=3):
        reachable = True
except (TimeoutError, ConnectionRefusedError):
    reachable = False
if reachable != (sys.argv[1] == 'allowed'):
    raise SystemExit('Unexpected database reachability.')
print('Reachability verified.')
"""
ROLE_PROBE = """
from sqlalchemy.exc import DBAPIError
from cloud_native_operations_platform.database import create_database_engine

engine = create_database_engine()
try:
    with engine.connect() as connection:
        assert connection.exec_driver_sql("SELECT version_num FROM public.alembic_version").scalar()
    for statement in (
        "CREATE TABLE public.forbidden (id integer)",
        "DELETE FROM public.jobs",
        "UPDATE public.alembic_version SET version_num = 'forbidden'",
    ):
        try:
            with engine.begin() as connection:
                connection.exec_driver_sql(statement)
                raise AssertionError("Forbidden SQL unexpectedly succeeded.")
        except DBAPIError as error:
            assert error.orig.sqlstate == "42501"
finally:
    engine.dispose()
print("Runtime role verified.")
"""
CRASH_WORKER = """
import signal
import subprocess
import sys

child = '''
import os
import signal
from cloud_native_operations_platform.database import SessionLocal
from cloud_native_operations_platform.job_queue import JobQueue
from cloud_native_operations_platform.worker import run_worker

def stall(payload):
    os.kill(os.getpid(), signal.SIGSTOP)
    raise AssertionError("Test process was resumed.")

raise SystemExit(run_worker(JobQueue(SessionLocal), lambda: False, handler=stall))
'''
with subprocess.Popen([sys.executable, "-c", child], stdout=subprocess.PIPE, text=True) as worker:
    try:
        for line in worker.stdout:
            if '"event": "job_claimed"' in line:
                worker.kill()
                assert worker.wait(timeout=5) == -signal.SIGKILL
                print("Claiming worker killed.")
                break
        else:
            raise AssertionError("The test worker exited without claiming a job.")
    finally:
        if worker.poll() is None:
            worker.kill()
            worker.wait(timeout=5)
"""


def request(base, path, *, payload=None):
    data = None if payload is None else json.dumps({"payload": payload}).encode()
    req = Request(base + path, data=data, headers={"Content-Type": "application/json"})
    try:
        with OPENER.open(req, timeout=6) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        with error:
            return error.code, json.load(error)
    except (URLError, TimeoutError):
        return 0, {}


def submit(base, payload):
    code, job = request(base, "/jobs", payload=payload)
    assert code == 201 and job["status"] == "pending"
    assert type(job["id"]) is int and job["id"] > 0
    return job["id"]


def get_job(base, identifier):
    return request(base, f"/jobs/{identifier}")[1]


def wait_jobs(base, ids, timeout=35):
    wait_for(lambda: all(get_job(base, item).get("status") == "succeeded" for item in ids),
             timeout, "Jobs did not all complete within the recovery window.")


def probe(stack, name, component, command, expected, *, use_database=False, phase="Succeeded"):
    stack.create(stack.pod_manifest(name, component, command, use_database=use_database))

    def finished():
        state = stack.get("pod", name)["status"]["phase"]
        return state if state in {"Succeeded", "Failed"} else None

    assert wait_for(finished, 45, "Verification Pod did not finish.") == phase, name
    assert expected in stack.kube("logs", name).stdout


def endpoint_ready(stack):
    slices = stack.get("endpointslices", "-l", "kubernetes.io/service-name=api")["items"]
    return any(endpoint["conditions"].get("ready") for group in slices for endpoint in group["endpoints"])


def worker_pods(stack):
    pods = stack.get("pods", "-l", "component=worker")["items"]
    return [pod for pod in pods if any(ref["kind"] == "ReplicaSet"
            for ref in pod["metadata"].get("ownerReferences", []))]


def worker_names(stack):
    return {
        p["metadata"]["name"] for p in worker_pods(stack)
        if not p["metadata"].get("deletionTimestamp") and p["status"]["phase"] == "Running"
    }


def worker_events(stack, names):
    return [json.loads(line) for name in sorted(names) for line in stack.kube("logs", name, "-c", "worker").stdout.splitlines()
            if line.startswith("{")]


def database_state(stack, identifier):
    return stack.postgres(
        f"SELECT status, attempt_count, result->>'key_count', length(result->>'sha256') "
        f"FROM public.jobs WHERE id = {int(identifier)};"
    )


def assert_rollout(stack, label):
    for deployment in ("api", "worker"):
        stack.kube("rollout", "status", f"deployment/{deployment}", "--timeout=110s", timeout=120)
        template = stack.get("deployment", deployment)["spec"]["template"]
        assert template["metadata"]["annotations"]["operations.example/rollout"] == label


def test_preexisting_kind_node_disables_cleanup(tmp_path, monkeypatch):
    stack = KindStack(tmp_path)
    monkeypatch.setattr("scripts.test_kind_stack.docker", lambda *_args, **_kwargs: "pre-existing-node")
    monkeypatch.setattr(stack, "kind", lambda *_args, **_kwargs: pytest.fail("Preflight called kind."))
    with pytest.raises(StackError, match="already exists"), stack.cluster("unused", "unused"):
        pytest.fail("A colliding cluster passed preflight.")


def test_kind_rejects_unexpected_kubeconfig_endpoint(tmp_path, monkeypatch):
    stack = KindStack(tmp_path)
    stack.endpoint = "https://127.0.0.1:49153"
    monkeypatch.setattr(stack, "node", lambda **_kwargs: stack.endpoint)

    def client(action, *_args):
        assert action == "config", "An API request escaped the kubeconfig ownership check."
        return SimpleNamespace(stdout="https://127.0.0.1:6443")

    monkeypatch.setattr(stack, "local_kubectl", client)
    with pytest.raises(StackError, match="kubeconfig endpoint changed"):
        stack.kube("delete", "namespace", stack.name)


def test_migration_policy_and_recovery(kind_stack):
    stack = kind_stack
    stack.setup_database()
    with pytest.raises(StackError, match="completed migration Job"):
        stack.install_workloads()
    stack.migrate(reject=True)
    assert stack.postgres("SELECT to_regclass('public.jobs') IS NULL;") == "t"
    with pytest.raises(StackError, match="completed migration Job"):
        stack.install_workloads()
    assert stack.get("deployments")["items"] == []
    print("Wrong database identity failed the migration Job and kept workloads absent.")

    stack.migrate()
    assert stack.postgres(
        "SELECT count(*) FROM pg_authid WHERE rolname IN ('integration_app','integration_migrator') "
        "AND NOT (rolsuper OR rolcreaterole OR rolcreatedb) AND starts_with(rolpassword, 'SCRAM-SHA-256$');"
    ) == "2"
    stack.postgres("UPDATE public.alembic_version SET version_num = 'incorrect';", write=True)
    try:
        with pytest.raises(StackError, match="committed revision"):
            stack.install_workloads()
        probe(stack, "schema-rejected", "worker", ["python", "-m", "cloud_native_operations_platform.kind_demo", "check"],
              "Disposable database operation failed.", use_database=True, phase="Failed")
        assert stack.get("deployments")["items"] == []
    finally:
        stack.postgres(f"UPDATE public.alembic_version SET version_num = '{HEAD}';", write=True)
    print(f"Committed migration {HEAD} verified, including rejection of a different revision.")

    probe(stack, "allowed-db", "worker", ["python", "-c", SOCKET_PROBE, "allowed"], "Reachability verified.")
    probe(stack, "denied-db", "probe", ["python", "-c", SOCKET_PROBE, "denied"], "Reachability verified.")
    probe(stack, "runtime-role", "worker", ["python", "-c", ROLE_PROBE], "Runtime role verified.", use_database=True)
    print("Live network enforcement allowed a worker connection and denied an unlabeled client. Runtime SQL restrictions passed.")

    stack.install_workloads(workerReplicas=2)
    assert_rollout(stack, "initial")
    probe(stack, "service-client", "client", ["python", "-c", (
        "from urllib.request import urlopen; "
        "assert urlopen('http://api:8000/ready', timeout=5).status == 200; "
        "print('ClusterIP ready.')"
    )], "ClusterIP ready.")
    names = worker_names(stack)
    assert len(names) == 2
    with stack.forward_api() as (base, api):
        assert request(base, "/ready") == (200, {"status": "ready"})
        wait_for(lambda: endpoint_ready(stack), 15, "The ready API did not join Service endpoints.")
        jobs = []
        for number in range(24):
            jobs.append(submit(base, {"parallel": number}))
            sleep(0.14)
        wait_jobs(base, jobs)
        # Successful outcomes are emitted after commit and can arrive just after the API read.
        def results():
            return [line for line in worker_events(stack, names) if line.get("event") == "job_outcome"
                    and line.get("outcome") == "succeeded" and line.get("job_id") in jobs]

        events = wait_for(lambda: (items if len(items := results()) >= len(jobs) else None),
                          15, "Workers did not log all committed outcomes.")
        assert Counter(line["job_id"] for line in events) == Counter(jobs)
        assert len({line["worker_id"] for line in events}) == 2
        assert database_state(stack, jobs[0]) == "succeeded|1|1|64"
        digest = stack.postgres(f"SELECT result->>'sha256' FROM public.jobs WHERE id = {jobs[0]};")
        assert digest == sha256(b'{"parallel":0}').hexdigest()
        print("Two normal worker Pods processed real HTTP jobs with one committed outcome per job. The result hash matched.")

        pod_name = api["metadata"]["name"]
        before = api["metadata"]["uid"], api["status"]["containerStatuses"][0]["restartCount"]
        store = stack.database_storage
        database_pod = stack.postgres_storage()
        stack.kube("scale", "statefulset/db", "--replicas=0")
        wait_for(lambda: not stack.get("pods", "-l", "component=postgres")["items"], 45, "Database did not stop.")
        wait_for(lambda: request(base, "/ready")[0] == 503 and not endpoint_ready(stack),
                 35, "API stayed ready during the PostgreSQL outage.")
        assert request(base, "/health") == (200, {"status": "ok"})
        stack.kube("scale", "statefulset/db", "--replicas=1")
        stack.kube("rollout", "status", "statefulset/db", "--timeout=100s", timeout=110)
        wait_for(lambda: request(base, "/ready")[0] == 200 and endpoint_ready(stack),
                 25, "API readiness did not recover.")
        stack.verify_database_identity()
        assert stack.database_storage == store and stack.postgres_storage() != database_pod
        resumed = stack.get("pod", pod_name)
        assert (resumed["metadata"]["uid"], resumed["status"]["containerStatuses"][0]["restartCount"]) == before
        assert get_job(base, jobs[0])["status"] == "succeeded"
        assert database_state(stack, jobs[0]) == "succeeded|1|1|64"
        print("Database Pod replacement kept its cluster ID and PVC. API readiness recovered without a restart.")

        stack.kube("scale", "deployment/worker", "--replicas=0")
        wait_for(lambda: not worker_pods(stack), 50, "Workers did not stop.")
        abandoned = submit(base, {"crash": True})
        probe(stack, "crash-worker", "worker", ["python", "-c", CRASH_WORKER],
              "Claiming worker killed.", use_database=True)
        assert get_job(base, abandoned)["status"] == "running"
        assert database_state(stack, abandoned).startswith("running|1|")
        stack.kube("scale", "deployment/worker", "--replicas=2")
        stack.kube("rollout", "status", "deployment/worker", "--timeout=60s", timeout=70)
        wait_jobs(base, [abandoned], timeout=65)
        assert database_state(stack, abandoned) == "succeeded|2|1|64"
        def recovery_outcomes():
            return [line for line in worker_events(stack, worker_names(stack))
                    if line.get("job_id") == abandoned and line["event"] == "job_outcome"]

        outcomes = wait_for(recovery_outcomes, 12, "The worker did not log the committed recovery.")
        assert [line["outcome"] for line in outcomes] == ["succeeded"]
        print("SIGKILL after a committed claim left an abandoned job. A normal worker recovered it once.")

    stack.kube("delete", "pod", pod_name, "--wait=true", "--timeout=40s", timeout=50)
    wait_for(lambda: endpoint_ready(stack), 40, "Replacement API Pod did not become ready.")
    with stack.forward_api() as (base, replacement):
        assert replacement["metadata"]["uid"] != before[0]
        assert get_job(base, abandoned)["status"] == "succeeded"
        original_workers = worker_names(stack)
        stack.kube("delete", "pod", sorted(original_workers)[0], "--wait=true", "--timeout=45s", timeout=55)
        wait_for(lambda: len(worker_names(stack) - original_workers) == 1, 45,
                 "A replacement worker Pod did not start.")
        after_replacement = submit(base, {"afterWorkerReplacement": True})
        wait_jobs(base, [after_replacement])
    stack.install_workloads(workerReplicas=2, rolloutLabel="rehearsal")
    assert_rollout(stack, "rehearsal")
    stack.rollback_workloads()
    assert_rollout(stack, "initial")
    with stack.forward_api() as (base, _):
        final = submit(base, {"afterRollback": True})
        wait_jobs(base, [final])
        assert database_state(stack, abandoned) == "succeeded|2|1|64"
        assert database_state(stack, final) == "succeeded|1|1|64"
    assert stack.postgres("SELECT version_num FROM public.alembic_version;") == HEAD
    print("API Pod replacement and same-schema Helm rollback kept job records and processing intact.")
