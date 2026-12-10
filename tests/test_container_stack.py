import hashlib
import json
import signal
from time import monotonic, sleep
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest

from scripts import test_container_stack as runner


@pytest.mark.parametrize("collision", ["container", "network", "volume", "inventory-error"])
def test_cleanup_is_disabled_when_project_preflight_fails(monkeypatch, collision):
    stack = runner.ContainerStack("local", "test-image", "test-image-id", "linux/arm64")

    def resources(kind):
        if collision == "inventory-error" and kind == "volume":
            raise runner.StackError("Could not list volumes.")
        return ["pre-existing-owned-looking-resource"] if kind == collision else []

    inventory = Mock(side_effect=resources)
    monkeypatch.setattr(stack, "resources", inventory)
    monkeypatch.setattr(stack, "docker", Mock())
    monkeypatch.setattr(stack, "compose", Mock())
    with pytest.raises(runner.StackError):
        stack.prepare()
    inventory_calls = inventory.call_count
    stack.close()
    assert inventory.call_count == inventory_calls
    stack.docker.assert_not_called()
    stack.compose.assert_not_called()


def test_image_tag_collision_is_not_cleaned_up(monkeypatch):
    docker = Mock(return_value=SimpleNamespace(stdout="pre-existing-image-id\n"))
    monkeypatch.setattr(runner, "docker_command", docker)
    with pytest.raises(runner.StackError, match="image tag already exists"):
        with runner.built_image("local", "local", "linux/arm64"):
            pytest.fail("A build was started for an occupied tag.")
    docker.assert_called_once()
    assert docker.call_args.args[2:5] == ("image", "ls", "-q")


@pytest.mark.parametrize("driver,endpoint", [
    ("docker-container", "local"),
    ("docker", "tcp://builder.invalid:2376"),
    ("docker", "unix:///other.sock"),
    ("docker", "local"),
])
def test_builder_selection_is_bound_to_the_local_context(monkeypatch, driver, endpoint):
    report = (
        f"Name: local\nDriver: {driver}\nNodes:\nName: local\nEndpoint: {endpoint}\n"
        "Status: running\nPlatforms: linux/arm64, linux/amd64\n"
    )
    docker = Mock(side_effect=[
        SimpleNamespace(stdout="unix:///var/run/docker.sock\n"), SimpleNamespace(stdout=report),
    ])
    monkeypatch.setattr(runner, "docker_command", docker)
    if driver == "docker" and endpoint == "local":
        assert runner.local_builder("local", "linux/arm64") == "local"
        assert docker.call_args.args == ("--context", "local", "buildx", "inspect", "local")
    else:
        with pytest.raises(runner.StackError, match="local context builder"):
            runner.local_builder("local", "linux/arm64")


@pytest.mark.parametrize("scenario,diagnostic", [
    ("healthy", None),
    ("exit", "state exited, health unknown, exit code 2"),
    ("unhealthy", "state running, health unhealthy, exit code 0"),
    ("timeout", "not healthy after 1s (state running, health starting)"),
    ("start-failure", "could not start disposable PostgreSQL (exit code 1)"),
])
def test_portable_database_start_has_bounded_safe_health_checks(monkeypatch, scenario, diagnostic):
    stack = runner.ContainerStack("local", "test-image", "test-image-id", "linux/arm64")
    now = 0.0

    def sleep(seconds):
        nonlocal now
        now += seconds

    def state_for_probe(*_args, **_kwargs):
        status, health, exit_code = "running", "starting", 0
        if scenario == "healthy" and now > 0:
            health = "healthy"
        if scenario == "exit":
            status, health, exit_code = "exited", "synthetic-secret", 2
        if scenario == "unhealthy":
            health = "unhealthy"
        return {"state": {
            "Status": status, "ExitCode": exit_code, "Error": "synthetic-secret",
            "Health": {"Status": health, "Log": [{"Output": "synthetic-secret"}]},
        }}

    monkeypatch.setattr(runner, "monotonic", lambda: now)
    monkeypatch.setattr(runner, "sleep", sleep)
    monkeypatch.setattr(stack, "service", Mock(return_value={"id": "owned-db"}))
    monkeypatch.setattr(stack, "compose", Mock(return_value=SimpleNamespace(
        returncode=int(scenario == "start-failure"), stderr="synthetic-secret",
    )))
    monkeypatch.setattr(stack, "owned", Mock(side_effect=state_for_probe))
    if diagnostic is None:
        stack.start_database(timeout=1)
        assert stack.owned.call_count == 2
    else:
        with pytest.raises(runner.StackError) as error:
            stack.start_database(timeout=1)
        assert diagnostic in str(error.value)
        assert "synthetic-secret" not in str(error.value)
    stack.service.assert_called_once_with("db")
    stack.compose.assert_called_once_with("start", "db", allow_failure=True, timeout=1)
    assert all(call.args == ("container", "owned-db") and 0 < call.kwargs["timeout"] <= 1
               for call in stack.owned.call_args_list)
    if scenario == "timeout":
        assert now == 1
    if scenario == "start-failure":
        stack.owned.assert_not_called()


def wait_for(check, message, *, timeout=30):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        try:
            value = check()
        except httpx.TransportError:
            value = None
        if value:
            return value
        sleep(0.25)
    pytest.fail(message)


def test_real_container_job_and_readiness_recovery(stack):
    stack.prepare()
    stack.compose("up", "-d", "--no-build", "--no-recreate", "api")
    migration = stack.service("migrate")["state"]
    assert migration["Status"] == "exited" and migration["ExitCode"] == 0
    assert not stack.service("worker")["state"]["Running"]
    api = stack.service("api", started=True)
    with httpx.Client(base_url=f"http://127.0.0.1:{api['host_port']}", timeout=7, trust_env=False) as client:
        wait_for(lambda: client.get("/ready").status_code == 200, "The migrated API never became ready.")
        assert client.get("/health").json() == {"status": "ok"}
        assert client.get("/ready").json() == {"status": "ready"}

        inspection = stack.compose(
            "exec", "-T", "api", "python", "-c",
            "import importlib.util, os, pathlib, shutil; "
            "assert os.getuid() == 10001; "
            "assert all(importlib.util.find_spec(x) is None for x in ('pytest', 'httpx', 'pip', 'ensurepip')); "
            "assert shutil.which('uv') is None; "
            "assert set(os.listdir('/app')) == {'alembic.ini', 'migrations'}; "
            "assert pathlib.Path('/app/migrations/env.py').is_file()",
        )
        assert inspection.returncode == 0

        payload = {"job": "container-verification", "values": [1, 2]}
        posted = client.post("/jobs", json={"payload": payload})
        assert posted.status_code == 201
        accepted = posted.json()
        assert accepted["status"] == "pending"
        with stack.observer() as connection:
            assert connection.execute("SELECT version_num FROM public.alembic_version").fetchall() == [
                ("c9a70f16b842",)
            ]
            assert connection.execute(
                "SELECT status, payload, result FROM public.jobs WHERE id = %s", (accepted["id"],)
            ).fetchone() == ("pending", payload, None)

        # The migrator succeeded above. Start only the worker to leave the one-shot service exited.
        stack.compose("up", "-d", "--no-build", "--no-deps", "--no-recreate", "worker")
        stack.service("worker", started=True)

        def completed_job():
            fetched = client.get(f"/jobs/{accepted['id']}")
            if fetched.status_code == 200 and fetched.json()["status"] == "succeeded":
                return fetched.json()
            return None

        completed = wait_for(completed_job, "The normally configured worker never completed the HTTP job.")
        assert completed["payload"] == payload
        assert stack.service("migrate")["state"]["StartedAt"] == migration["StartedAt"]
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        expected_result = {"key_count": 2, "sha256": hashlib.sha256(canonical).hexdigest()}
        with stack.observer() as connection:
            assert connection.execute(
                "SELECT status, result, attempt_count FROM public.jobs WHERE id = %s", (accepted["id"],)
            ).fetchone() == ("succeeded", expected_result, 1)

        stack.service("worker", started=True)
        stack.compose("stop", "worker")
        stopped = stack.service("worker")["state"]
        assert stopped["Status"] == "exited" and stopped["ExitCode"] == 0
        assert '"event": "worker_stopped"' in stack.redacted_logs()

        stack.service("db", started=True)
        stack.compose("stop", "--timeout", "10", "db")
        assert client.get("/health").json() == {"status": "ok"}
        down = client.get("/ready")
        assert down.status_code == 503 and down.json() == {"detail": "Database unavailable."}
        rejected = client.post("/jobs", json={"payload": {"during": "database outage"}})
        assert rejected.status_code == 503 and rejected.json() == {"detail": "Database unavailable."}

        stack.restart_database()
        wait_for(lambda: client.get("/ready").status_code == 200, "The API did not regain readiness.")
        assert client.get("/health").status_code == 200
        assert client.get(f"/jobs/{accepted['id']}").json() == completed
        assert stack.service("api", started=True)["state"]["StartedAt"] == api["state"]["StartedAt"]
        with stack.observer() as connection:
            assert connection.execute("SELECT count(*) FROM public.jobs").fetchone() == (1,)
        stack.redacted_logs()


def test_private_monitoring_and_alert_recovery(monitored_stack):
    stack = monitored_stack
    stack.prepare()
    stack.compose("up", "-d", "--no-build", "--no-recreate", "api")
    api_port = stack.service("api", started=True)["host_port"]
    stack.start_monitoring()
    collector = stack.service("collector", started=True)
    collector_port = collector["host_port"]
    monitoring = "/etc/operations-monitoring"
    for args in (
        ("check", "config", f"{monitoring}/prometheus.yml"),
        ("test", "rules", f"{monitoring}/alerts.test.yml"),
    ):
        result = stack.docker(
            "exec", "--env", "TMPDIR=/prometheus", collector["id"],
            "/bin/promtool", *args, allow_failure=True, timeout=15,
        )
        assert result.returncode == 0, f"promtool {args[0]} failed."

    with (
        httpx.Client(base_url=f"http://127.0.0.1:{api_port}", timeout=7, trust_env=False) as api,
        httpx.Client(base_url=f"http://127.0.0.1:{collector_port}", timeout=2, trust_env=False) as monitor,
    ):
        def query(expr):
            result = monitor.get("/api/v1/query", params={"query": expr})
            if result.status_code != 200:
                return []
            return result.json()["data"]["result"]

        def value(expr):
            samples = query(expr)
            return float(samples[0]["value"][1]) if len(samples) == 1 else None

        def firing(name):
            return value(f'ALERTS{{alertname="{name}",alertstate="firing"}}') == 1

        def all_job_targets_up():
            return value('count(up{job=~"api|worker|queue"} == 1)') == 4

        runnable = 'operations_queue_jobs{job="queue",state="runnable"}'
        db_available = 'operations_database_available{job="queue"}'
        queue_available = 'operations_queue_sample_available{job="queue"}'
        wait_for(lambda: api.get("/ready").status_code == 200, "The observed API never became ready.")
        assert api.get("/metrics").status_code == 404
        wait_for(lambda: value(runnable) == 0, "The sampler never reported an empty queue.", timeout=45)

        marker = "synthetic-monitoring-private"
        posted = api.post("/jobs", json={"payload": {"marker": marker}}, headers={"x-request-id": marker})
        assert posted.status_code == 201
        request_id = posted.headers["x-request-id"]
        job_id = posted.json()["id"]
        wait_for(lambda: value(runnable) == 1, "The sampler never reported the pending job.", timeout=45)
        assert value('count(operations_queue_jobs{state="runnable"})') == 1

        stack.compose("up", "--no-start", "--no-build", "--no-deps", "--no-recreate", "--scale", "worker=2", "worker")
        stack.replicas("worker", count=2)
        stack.compose("start", "worker")
        workers = stack.replicas("worker", count=2, started=True)
        worker_targets = {
            f"{worker['networks'][f'{stack.name}_default']['IPAddress']}:9100" for worker in workers
        }
        assert len(worker_targets) == 2
        wait_for(all_job_targets_up, "The four private scrape targets did not come up.", timeout=45)
        queue_samples = query("operations_queue_jobs")
        assert {sample["metric"]["state"] for sample in queue_samples} == {
            "runnable", "delayed", "active", "expired",
        }
        assert len(queue_samples) == 4
        assert {sample["metric"]["instance"] for sample in queue_samples} == {"queue-metrics:9100"}
        wait_for(lambda: api.get(f"/jobs/{job_id}").json().get("status") == "succeeded",
                 "The observed worker did not finish the HTTP job.")
        def one_worker_counted_job():
            for expr in ('operations_worker_claims_total', 'operations_worker_outcomes_total{outcome="succeeded"}'):
                samples = query(expr)
                if {sample["metric"]["instance"] for sample in samples} != worker_targets:
                    return False
                if sorted(float(sample["value"][1]) for sample in samples) != [0, 1]:
                    return False
            return True

        wait_for(one_worker_counted_job, "Expected separate worker scrapes with only one claim and success.", timeout=35)
        wait_for(lambda: value(runnable) == 0, "Completed job still appears in the active backlog.", timeout=45)

        stack.service("db", started=True)
        stack.compose("stop", "--timeout", "10", "db")
        assert api.get("/health").status_code == 200
        assert api.get("/ready").status_code == 503
        assert api.post("/jobs", json={"payload": {"marker": marker}}).status_code == 503
        wait_for(lambda: value(db_available) == 0 and value(queue_available) == 0 and not query(runnable),
                 "The sampler did not invalidate its old queue data.", timeout=45)
        assert all_job_targets_up()
        scrape_duration = value('max(scrape_duration_seconds{job=~"api|worker|queue"})')
        assert 0 <= scrape_duration < 2
        print(f"Slowest observed scrape during the outage: {scrape_duration * 1000:.2f} ms")
        wait_for(lambda: firing("DatabaseUnavailable") and firing("QueueSampleUnavailable"),
                 "Prometheus did not fire the database and queue alerts.", timeout=65)

        stack.restart_database()
        wait_for(lambda: api.get("/ready").status_code == 200, "Observed API readiness did not recover.")
        wait_for(lambda: value(db_available) == 1 and value(runnable) == 0,
                 "Queue metrics did not recover.", timeout=45)
        wait_for(lambda: not firing("DatabaseUnavailable") and not firing("QueueSampleUnavailable"),
                 "Prometheus did not clear the database and queue alerts.")
        assert api.get(f"/jobs/{job_id}").json()["status"] == "succeeded"
        with stack.observer() as connection:
            assert connection.execute("SELECT status, attempt_count FROM public.jobs").fetchall() == [
                ("succeeded", 1),
            ]

        logs = stack.redacted_logs()
        assert marker not in logs
        assert f'"request_id": "{request_id}", "job_id": {job_id}' in logs
        assert '"event": "job_outcome"' in logs
        assert not query(f'{{request_id="{request_id}"}}')

    sampler = stack.service("queue-metrics", started=True)
    stats = stack.docker(
        "stats", "--no-stream", "--format", "{{json .}}", collector["id"], sampler["id"], timeout=12,
    )
    samples = {row["Name"]: row for row in map(json.loads, stats.stdout.splitlines())}
    for service, container in (("collector", collector), ("queue sampler", sampler)):
        readings = [row for row in samples.values() if container["id"].startswith(row["ID"])]
        assert len(readings) == 1
        reading = readings[0]
        print(f"{service}: CPU {reading['CPUPerc']}, memory {reading['MemUsage']}, PIDs {reading['PIDs']}")
    usage = stack.docker("exec", collector["id"], "du", "-sk", "/prometheus", timeout=5).stdout.split()
    assert len(usage) == 2 and usage[0].isdecimal() and 0 < int(usage[0]) <= 256 * 1024
    print(f"collector TSDB: {usage[0]} KiB")

    stack.compose("stop", "collector", "queue-metrics", timeout=25)
    with httpx.Client(base_url=f"http://127.0.0.1:{api_port}", timeout=7, trust_env=False) as api:
        posted = api.post("/jobs", json={"payload": {"monitoring": "stopped"}})
        assert posted.status_code == 201
        second_job_id = posted.json()["id"]
        wait_for(lambda: api.get(f"/jobs/{second_job_id}").json().get("status") == "succeeded",
                 "Stopping the collector and sampler interrupted job processing.")
    assert {worker["id"] for worker in stack.replicas("worker", count=2, started=True)} == {
        worker["id"] for worker in workers
    }
    stack.service("api", started=True)
    stack.compose("stop", "api", "worker", timeout=40)
    for service in ("collector", "queue-metrics", "api", "worker"):
        for replica in stack.replicas(service, count=2 if service == "worker" else 1):
            state = replica["state"]
            # Uvicorn re-raises SIGTERM after it completes lifespan shutdown.
            expected_codes = {0, 128 + signal.SIGTERM} if service == "api" else {0}
            assert state["Status"] == "exited" and state["ExitCode"] in expected_codes, service
    assert "Application shutdown complete." in stack.redacted_logs()
    print("Collector, queue sampler, worker and API shut down cleanly.")


@pytest.mark.parametrize("fault", ["wrong-cluster", "missing-cluster", "bad-password"])
def test_failed_migration_blocks_application_services(stack, fault):
    stack.prepare(fault=fault)
    result = stack.compose("up", "-d", "--no-build", "--no-recreate", "api", "worker", allow_failure=True)
    assert result.returncode != 0
    migration = stack.service("migrate")["state"]
    assert migration["Status"] == "exited" and migration["ExitCode"] != 0
    for name in ("api", "worker"):
        assert stack.service(name)["state"]["Status"] == "created"
    with stack.observer() as connection:
        assert connection.execute(
            "SELECT to_regclass('public.alembic_version'), to_regclass('public.jobs')"
        ).fetchone() == (None, None)
    stack.redacted_logs()


def test_api_and_worker_enforce_identity_without_migration_dependency(stack):
    stack.prepare()
    stack.compose("up", "-d", "--no-build", "--no-recreate", "api")
    migration = stack.service("migrate")["state"]
    assert migration["Status"] == "exited" and migration["ExitCode"] == 0
    api = stack.service("api", started=True)
    with httpx.Client(base_url=f"http://127.0.0.1:{api['host_port']}", timeout=7, trust_env=False) as client:
        wait_for(lambda: client.get("/ready").status_code == 200, "The correctly configured API was not ready.")
        accepted = client.post("/jobs", json={"payload": {"must_remain": "pending"}})
        assert accepted.status_code == 201
        job_id = accepted.json()["id"]

    # Verify both old containers before recreating only these two run-owned services.
    stack.service("api", started=True)
    stack.service("worker")
    stack.environment["STACK_SYSTEM_ID"] = str(stack.system_id + 1)
    stack.compose("up", "-d", "--no-build", "--no-deps", "--force-recreate", "api", "worker")
    assert stack.service("migrate")["state"]["StartedAt"] == migration["StartedAt"]

    rejected_api = stack.service("api", started=True)
    with httpx.Client(
        base_url=f"http://127.0.0.1:{rejected_api['host_port']}", timeout=7, trust_env=False,
    ) as client:
        wait_for(lambda: client.get("/health").status_code == 200, "The API process never became live.")
        response = client.get("/ready")
        assert response.status_code == 503 and response.json() == {"detail": "Database unavailable."}
        rejected = client.post("/jobs", json={"payload": {"must_not": "be written"}})
        assert rejected.status_code == 503 and rejected.json() == {"detail": "Database unavailable."}

    def worker_exit():
        state = stack.service("worker")["state"]
        return state if state["Status"] == "exited" else None

    stopped = wait_for(worker_exit, "The worker failed to reject a wrong database identity.")
    assert stopped["ExitCode"] == 1
    assert '"event": "database_identity_rejected"' in stack.redacted_logs()
    with stack.observer() as connection:
        assert connection.execute(
            "SELECT id, status, attempt_count, result FROM public.jobs ORDER BY id"
        ).fetchall() == [(job_id, "pending", 0, None)]


def test_readiness_rejects_an_incorrect_migration_revision(stack):
    stack.prepare()
    stack.compose("up", "-d", "--no-build", "--no-recreate", "api")
    api = stack.service("api", started=True)
    with httpx.Client(base_url=f"http://127.0.0.1:{api['host_port']}", timeout=7, trust_env=False) as client:
        wait_for(lambda: client.get("/ready").status_code == 200, "The migrated API never became ready.")
        # Change only the revision marker, through a transaction that attests the disposable database.
        stack.verified_admin_write("UPDATE public.alembic_version SET version_num = 'f0c54f3ad450';")
        with stack.observer() as connection:
            assert connection.execute("SELECT version_num FROM public.alembic_version").fetchall() == [
                ("f0c54f3ad450",)
            ]
        rejected = client.get("/ready")
        assert rejected.status_code == 503 and rejected.json() == {"detail": "Database schema is not ready."}
        assert client.get("/health").json() == {"status": "ok"}
        stack.verified_admin_write("UPDATE public.alembic_version SET version_num = 'c9a70f16b842';")
        assert client.get("/ready").status_code == 200
