import importlib
import json
import os
import socket
import subprocess
import sys
from asyncio import Runner
from contextlib import contextmanager
from time import monotonic, sleep
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import UUID

import httpx
import pytest
from prometheus_client import CollectorRegistry, generate_latest
from sqlalchemy.exc import OperationalError

from cloud_native_operations_platform import observability as obs
from cloud_native_operations_platform import queue_metrics


MARKER = "synthetic-monitoring-secret"


@contextmanager
def http_client(app):
    transport = httpx.ASGITransport(app=app)
    with Runner() as runner:
        client = httpx.AsyncClient(transport=transport, base_url="http://test")
        try:
            yield lambda method, path, **kwargs: runner.run(client.request(method, path, **kwargs))
        finally:
            runner.run(client.aclose())


@pytest.fixture
def api(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://127.0.0.1:1/unused")
    monkeypatch.setenv("REQUIRE_DISPOSABLE_DB", "false")
    monkeypatch.delenv("EXPECTED_DB_SYSTEM_ID", raising=False)
    app_module = importlib.import_module("cloud_native_operations_platform.main")
    monkeypatch.setattr(obs, "api_metrics", obs.ApiMetrics())
    yield app_module
    app_module.app.dependency_overrides.clear()


def test_http_cardinality_error_sanitization_and_correlation(api, monkeypatch, caplog):
    monkeypatch.setattr(obs.logger, "handlers", [caplog.handler])
    session = MagicMock()
    session.get.side_effect = RuntimeError(MARKER)
    api.app.dependency_overrides[api.get_db] = lambda: session

    with http_client(api.app) as request:
        first = request("GET", f"/jobs/1?private={MARKER}", headers={"x-request-id": MARKER})
        assert first.status_code == 500 and first.text == "Internal Server Error"
        request_id = first.headers["x-request-id"]
        UUID(request_id)
        assert f'"request_id": "{request_id}"' in caplog.text
        assert '"error_code": "internal_error"' in caplog.text
        before = {line.split(" ")[0] for line in generate_latest(obs.api_metrics.registry).decode().splitlines()
                  if line.startswith("operations")}
        for job_id in range(2, 22):
            assert request("GET", f"/jobs/{job_id}").status_code == 500
        after = {line.split(" ")[0] for line in generate_latest(obs.api_metrics.registry).decode().splitlines()
                 if line.startswith("operations")}
        assert after == before
        assert request("GET", f"/{MARKER}").status_code == 404
        assert request("GET", "/metrics").status_code == 404

    metrics = generate_latest(obs.api_metrics.registry).decode()
    assert MARKER not in caplog.text + metrics
    assert request_id not in metrics
    assert 'route="unmatched"' in metrics
    assert obs.api_metrics.requests.labels("/jobs/{job_id}", "GET", "5xx")._value.get() == 21


def test_structured_allowlists_and_real_server_streams(tmp_path):
    program = """
import os
import socket
import sys

import uvicorn
from starlette.background import BackgroundTask
from starlette.responses import PlainTextResponse

from cloud_native_operations_platform.main import app
from cloud_native_operations_platform.observability import emit, worker_event

marker = os.environ["TEST_LOG_MARKER"]

def fail():
    raise RuntimeError(marker)

@app.get("/verification/fail")
def fail_before_response():
    fail()

@app.get("/verification/background")
def fail_after_response():
    return PlainTextResponse("safe", background=BackgroundTask(fail))

emit("api", "request_finished", status=418, request_id=marker, route=marker, method=marker,
     elapsed_ms=float("nan"), headers={"authorization": marker}, payload=marker)
worker_event("job_outcome", marker, job_id=7, attempt=True, outcome=marker, error_code=marker,
             elapsed_ms=1, sql=marker, exception=RuntimeError(marker))
emit("queue", "database_probe_changed", available=True, connection_string=marker)
emit(marker, "request_finished", status=418)
emit("api", marker, status=418)

listener = socket.socket(fileno=int(sys.argv[1]))
uvicorn.Server(uvicorn.Config(app)).run(sockets=[listener])
"""
    env = {**os.environ, "TEST_LOG_MARKER": MARKER, "REQUIRE_DISPOSABLE_DB": "false",
           "DATABASE_URL": "postgresql+psycopg://127.0.0.1:1/unused"}
    for key in ("EXPECTED_DB_SYSTEM_ID", "METRICS_PORT"):
        env.pop(key, None)
    with socket.create_server(("127.0.0.1", 0)) as listener, subprocess.Popen(
        [sys.executable, "-B", "-c", program, str(listener.fileno())],
        pass_fds=(listener.fileno(),), cwd=tmp_path, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    ) as server:
        try:
            url = f"http://127.0.0.1:{listener.getsockname()[1]}"
            with httpx.Client(base_url=url, timeout=1, trust_env=False) as client:
                deadline = monotonic() + 10
                while monotonic() < deadline and server.poll() is None:
                    try:
                        if client.get("/health").status_code == 200:
                            break
                    except httpx.TransportError:
                        sleep(0.05)
                else:
                    pytest.fail("Uvicorn did not start.")
                assert client.get(f"/{MARKER}").status_code == 404
                failed = client.get(f"/verification/fail?private={MARKER}", headers={"Authorization": MARKER})
                assert (failed.status_code, failed.text) == (500, "Internal Server Error")
                assert client.get("/verification/background").text == "safe"
        finally:
            server.terminate()
            try:
                stdout, stderr = server.communicate(timeout=8)
            except subprocess.TimeoutExpired:
                server.kill()
                server.communicate()
                pytest.fail("Uvicorn did not shut down within the test deadline.")

    if MARKER in stdout or MARKER in stderr:
        pytest.fail("A synthetic secret appeared in server stdout or stderr.")
    records = [json.loads(line) for line in stdout.splitlines()]
    fields = lambda record: {key: value for key, value in record.items()
                             if key not in {"component", "event", "timestamp"}}
    assert fields(next(record for record in records if record.get("status") == 418)) == {"status": 418}
    assert fields(next(record for record in records if record["event"] == "job_outcome")) == {
        "job_id": 7, "elapsed_ms": 1,
    }
    assert fields(next(record for record in records if record["event"] == "database_probe_changed")) == {
        "available": True,
    }
    assert any(record["event"] == "request_error" for record in records)
    assert "RuntimeError: Response interrupted." in stderr
    assert "Application shutdown complete." in stderr


def test_http_acceptance_is_logged_only_after_commit(api, monkeypatch, caplog):
    monkeypatch.setattr(obs.logger, "handlers", [caplog.handler])
    session = MagicMock()
    api.app.dependency_overrides[api.get_db] = lambda: session
    monkeypatch.setattr(api.JobRead, "model_validate", lambda _job: api.JobRead(
        id=41, status="pending", payload={"private": MARKER},
        created_at="2026-11-30T00:00:00Z", updated_at="2026-11-30T00:00:00Z",
    ))
    session.commit.side_effect = OperationalError("synthetic SQL", {}, ValueError(MARKER))

    with http_client(api.app) as request:
        assert request("POST", "/jobs", json={"payload": {"private": MARKER}}).status_code == 503
        assert '"event": "job_accepted"' not in caplog.text
        session.commit.side_effect = None
        accepted = request("POST", "/jobs", json={"payload": {"private": MARKER}})
        assert accepted.status_code == 201
        assert f'"request_id": "{accepted.headers["x-request-id"]}", "job_id": 41' in caplog.text
    assert MARKER not in caplog.text


def test_worker_counts_confirmed_and_unconfirmed_outcomes(api, monkeypatch, caplog):
    from cloud_native_operations_platform.worker import PermanentJobError, process_claim

    metrics = obs.WorkerMetrics()
    monkeypatch.setattr(obs, "worker_metrics", metrics)
    monkeypatch.setattr(obs.logger, "handlers", [caplog.handler])
    queue = MagicMock()
    queue.succeed.side_effect = OperationalError("SQL", {}, RuntimeError(MARKER))
    claim = SimpleNamespace(job_id=9, attempt_count=1, payload={"private": MARKER})
    handler = lambda _payload: {"test": True}
    with pytest.raises(OperationalError):
        process_claim(queue, claim, "worker", handler)
    assert metrics.outcomes.labels("succeeded")._value.get() == 0
    assert metrics.outcomes.labels("unconfirmed")._value.get() == 1
    queue.succeed.side_effect = None
    queue.succeed.return_value = False
    process_claim(queue, claim, "worker", handler)
    assert metrics.outcomes.labels("lease_lost")._value.get() == 1
    queue.succeed.return_value = True
    process_claim(queue, claim, "worker", handler)
    assert metrics.claims._value.get() == 3
    assert metrics.outcomes.labels("succeeded")._value.get() == 1
    queue.fail.return_value = "failed"

    def reject_payload(_payload):
        raise PermanentJobError(MARKER)

    process_claim(queue, claim, "worker", reject_payload)
    queue.fail.assert_called_once_with(claim, "permanent_handler_error", retryable=False)
    assert metrics.outcomes.labels("failed")._value.get() == 1
    assert MARKER not in caplog.text + generate_latest(metrics.registry).decode()


def test_exporter_and_logging_failure_do_not_stop_worker(api, monkeypatch):
    from cloud_native_operations_platform import worker
    from cloud_native_operations_platform.job_queue import JobQueue

    registry = CollectorRegistry()
    with socket.socket() as blocker:
        blocker.bind(("127.0.0.1", 0))
        blocker.listen()
        port_number = blocker.getsockname()[1]
        with obs.metrics_listener(registry, port_number, component="worker") as port:
            assert port is None
        monkeypatch.setattr(api.settings, "metrics_port", str(port_number))
        monkeypatch.setattr(obs.logger, "info", MagicMock(side_effect=RuntimeError(MARKER)))
        monkeypatch.setattr(JobQueue, "recover_expired", lambda _queue: [])
        claim = SimpleNamespace(job_id=9, attempt_count=1, payload={"example": True})
        monkeypatch.setattr(JobQueue, "claim", lambda _queue: claim)
        succeeded = MagicMock(return_value=True)
        monkeypatch.setattr(JobQueue, "succeed", succeeded)
        assert worker.main(["--once"], session_factory=MagicMock()) == 0
        succeeded.assert_called_once_with(claim, worker.summarize_payload(claim.payload))


def test_private_exporter_cleanup():
    with obs.metrics_listener(CollectorRegistry(), 0, component="api") as port:
        assert port
        with httpx.Client(timeout=2, trust_env=False) as client:
            assert client.get(f"http://127.0.0.1:{port}/metrics").status_code == 200
            assert client.get(f"http://127.0.0.1:{port}/other").status_code == 404
    with socket.socket() as connection:
        assert connection.connect_ex(("127.0.0.1", port)) != 0


def test_stalled_metrics_request_expires_and_scraping_recovers():
    with obs.metrics_listener(CollectorRegistry(), 0, component="worker") as port:
        with socket.create_connection(("127.0.0.1", port), timeout=2) as stalled:
            stalled.sendall(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n")
            assert stalled.recv(1) == b""
        with httpx.Client(timeout=2, trust_env=False) as client:
            assert client.get(f"http://127.0.0.1:{port}/metrics").status_code == 200


def test_queue_snapshots_distinguish_empty_failure_and_staleness(monkeypatch):
    clock = 100.0
    monkeypatch.setattr(queue_metrics, "monotonic", lambda: clock)
    collector = queue_metrics.QueueCollector()
    registry = CollectorRegistry()
    registry.register(collector)
    engine = MagicMock()
    connection = engine.connect.return_value.__enter__.return_value
    connection.scalars.return_value = ["revision"]
    connection.execute.return_value.one.return_value = (0, 0, 0, 0, 0)
    heads = frozenset({"revision"})
    collector.sample(engine, heads)
    assert registry.get_sample_value("operations_queue_jobs", {"state": "runnable"}) == 0
    assert registry.get_sample_value("operations_queue_oldest_runnable_seconds") == 0
    clock += queue_metrics.MAX_SAMPLE_AGE
    assert registry.get_sample_value("operations_queue_jobs", {"state": "runnable"}) is None
    assert registry.get_sample_value("operations_database_available") is None
    assert registry.get_sample_value("operations_queue_sample_available") == 0
    connection.scalars.return_value = ["wrong_revision"]
    collector.sample(engine, heads)
    assert registry.get_sample_value("operations_database_available") == 1
    assert registry.get_sample_value("operations_queue_sample_available") == 0
    engine.connect.side_effect = RuntimeError(MARKER)
    collector.sample(engine, heads)
    assert registry.get_sample_value("operations_database_available") == 0
    assert registry.get_sample_value("operations_queue_last_success_timestamp_seconds") > 0
    assert MARKER not in generate_latest(registry).decode()
