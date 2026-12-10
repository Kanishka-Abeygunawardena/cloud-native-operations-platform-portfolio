"""Durable job contracts, run only with the ownership-verified PostgreSQL runner."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from importlib import import_module
from threading import Event
from time import monotonic
from uuid import uuid4

import httpx
import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker

from scripts.test_disposable_postgres import DisposablePostgres, build_engine, guarded_engine, migrate


@pytest.fixture
def api(durable_engine, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://127.0.0.1:1/unused")
    app = import_module("cloud_native_operations_platform.main")
    monkeypatch.setattr(app.settings, "job_queue_transport", "postgres")
    with durable_engine.connect() as connection:
        floor = connection.scalar(text("SELECT coalesce(max(id), 0) FROM jobs"))

    def sessions():
        with Session(durable_engine) as session:
            yield session

    def reject_default_connection():
        pytest.fail("The API attempted to use its default database engine.")

    database = import_module("cloud_native_operations_platform.database")
    monkeypatch.setattr(database.engine, "connect", reject_default_connection)
    monkeypatch.setitem(app.app.dependency_overrides, app.get_db, sessions)
    yield app
    # This entire suite has a fresh guarded cluster. Remove this test's rows, with the children first.
    with durable_engine.begin() as connection:
        for table in ("job_history", "job_request_keys", "job_outbox", "jobs"):
            column = "id" if table == "jobs" else "job_id"
            connection.execute(text(f"DELETE FROM {table} WHERE {column} > :floor"), {"floor": floor})


def request(api, method, path, *, app=None, **kwargs):
    async def send():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app or api.app), base_url="http://testserver",
        ) as client:
            return await client.request(method, path, **kwargs)
    return asyncio.run(send())


def post(api, payload, key, **kwargs):
    return request(api, "POST", "/jobs", json={"payload": payload}, headers={"Idempotency-Key": key}, **kwargs)


def counts(engine):
    with engine.connect() as connection:
        return connection.execute(text(
            "SELECT (SELECT count(*) FROM jobs), (SELECT count(*) FROM job_request_keys), "
            "(SELECT count(*) FROM job_history), (SELECT count(*) FROM job_outbox)"
        )).one()


def history(api, job_id, **kwargs):
    response = request(api, "GET", f"/jobs/{job_id}/history", **kwargs)
    assert response.status_code == 200
    return response.json()


def read_events(api, job_id):
    return [(e["event_type"], e["from_status"], e["to_status"], e["attempt"], e["reason"])
            for e in history(api, job_id)["events"]]


def test_jsonb_semantics_and_exact_replay_after_completion(api, durable_engine):
    from cloud_native_operations_platform.job_queue import JobQueue

    key = "caseSensitive-" + uuid4().hex
    submitted = {"outer": {"b": 7, "a": 1.0}, "items": [1, 2], "flag": True}
    accepted = post(api, submitted, key)
    assert accepted.status_code == 201
    job_id = accepted.json()["id"]
    queue = JobQueue(sessionmaker(durable_engine))
    claim = queue.claim()
    assert claim.job_id == job_id and queue.succeed(claim, {"ok": True})
    replay = post(api, {"flag": True, "items": [1, 2], "outer": {"a": 1, "b": 7}}, key)
    assert replay.status_code == 201 and replay.content == accepted.content
    assert request(api, "GET", f"/jobs/{job_id}").json()["status"] == "succeeded"
    for changed in (dict(submitted, items=[2, 1]), dict(submitted, flag=1)):
        conflict = post(api, changed, key)
        assert conflict.status_code == 409 and key not in conflict.text and str(job_id) not in conflict.text
    assert counts(durable_engine) == (1, 1, 3, 0)
    distinct = post(api, submitted, key.upper())
    assert distinct.status_code == 201 and distinct.json()["id"] != job_id


@pytest.mark.parametrize("headers", [
    [("Idempotency-Key", "")],
    [("Idempotency-Key", "bad token")],
    [("Idempotency-Key", "x" * 129)],
    [("Idempotency-Key", "same"), ("Idempotency-Key", "same")],
])
def test_reject_bad_keys_without_writes(api, durable_engine, headers):
    response = request(api, "POST", "/jobs", json={"payload": {}}, headers=headers)
    assert response.status_code == 400
    assert response.json() == {"detail": "Invalid Idempotency-Key header."}
    assert counts(durable_engine) == (0, 0, 0, 0)


@pytest.mark.parametrize("scenario", ["identical", "conflict", "winner_rollback", "lock_timeout"])
@pytest.mark.parametrize("transport", ["postgres", "sqs-local"])
def test_inflight_competing_requests(api, durable_engine, monkeypatch, scenario, transport):
    monkeypatch.setattr(api.settings, "job_queue_transport", transport)
    reached, attempted, release = Event(), Event(), Event()
    original = api.record_event
    key = "contended-" + uuid4().hex

    def hold_first(session, *args, **kwargs):
        if not reached.is_set():
            reached.set()
            if not release.wait(4):
                raise RuntimeError("Test request was not released.")
            if scenario == "winner_rollback":
                raise OperationalError(None, None, RuntimeError("injected audit failure"))
        return original(session, *args, **kwargs)

    def observe_insert(_conn, _cursor, sql, params, _context, _many):
        if reached.is_set() and sql.startswith("INSERT INTO job_request_keys"):
            attempted.set()

    monkeypatch.setattr(api, "record_event", hold_first)
    event.listen(durable_engine, "before_cursor_execute", observe_insert)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(post, api, {"sample": "first"}, key)
            try:
                assert reached.wait(2)
                payload = {"sample": "different" if scenario in {"conflict", "winner_rollback"} else "first"}
                second = pool.submit(post, api, payload, key)
                assert attempted.wait(2)
                if scenario == "lock_timeout":
                    started = monotonic()
                    assert second.result(timeout=3).status_code == 503
                    assert monotonic() - started < 3
            finally:
                release.set()
            a, b = first.result(timeout=3), second.result(timeout=3)
    finally:
        event.remove(durable_engine, "before_cursor_execute", observe_insert)
    expected = {"identical": (201, 201), "conflict": (201, 409),
                "winner_rollback": (503, 201), "lock_timeout": (201, 503)}
    assert (a.status_code, b.status_code) == expected[scenario]
    if scenario == "identical":
        assert a.content == b.content
    if scenario == "lock_timeout":
        assert post(api, payload, key).content == a.content
    assert counts(durable_engine) == (1, 1, 1, int(transport == "sqs-local"))


def test_statement_timeout_rolls_back_and_can_retry(api, durable_engine, monkeypatch):
    original = api.record_event

    def slow(session, *args, **kwargs):
        assert session.scalar(text("SHOW statement_timeout")) == "3s"
        assert session.scalar(text("SHOW lock_timeout")) == "1s"
        session.execute(text("SELECT pg_sleep(10)"))

    monkeypatch.setattr(api, "record_event", slow)
    started = monotonic()
    assert post(api, {}, "slow-statement").status_code == 503
    assert monotonic() - started < 6
    assert counts(durable_engine) == (0, 0, 0, 0)
    monkeypatch.setattr(api, "record_event", original)
    assert post(api, {}, "slow-statement").status_code == 201


def test_lost_response_and_atomic_sqs_initial_dispatch(api, durable_engine, monkeypatch):
    monkeypatch.setattr(api.settings, "job_queue_transport", "sqs-local")
    original = api.enqueue

    def fail_enqueue(session, *args):
        original(session, *args)
        session.flush()
        raise OperationalError(None, None, RuntimeError("injected outbox failure"))

    monkeypatch.setattr(api, "enqueue", fail_enqueue)
    assert post(api, {"sample": True}, "after-loss").status_code == 503
    assert counts(durable_engine) == (0, 0, 0, 0)
    monkeypatch.setattr(api, "enqueue", original)
    discarded = []

    async def disconnect(scope, receive, send):
        async def capture(message):
            if message["type"] == "http.response.body":
                discarded.append(message["body"])
        await api.app(scope, receive, capture)
        raise httpx.ReadError("injected response loss")

    with pytest.raises(httpx.ReadError):
        post(api, {"sample": True}, "after-loss", app=disconnect)
    assert post(api, {"sample": True}, "after-loss").content == b"".join(discarded)
    assert counts(durable_engine) == (1, 1, 1, 1)


def test_history_cursor_retries_and_exhaustion(api, durable_engine):
    from cloud_native_operations_platform.job_queue import JobQueue

    job_id = post(api, {}, "retry-history").json()["id"]
    queue = JobQueue(sessionmaker(durable_engine))
    for attempt in range(1, 4):
        claim = queue.claim()
        assert claim.job_id == job_id and claim.attempt_count == attempt
        assert queue.fail(claim, "handler_error", retryable=True) == ("pending" if attempt < 3 else "failed")
        assert not queue.succeed(claim, {"stale": True})
        with durable_engine.begin() as connection:
            connection.execute(text("UPDATE jobs SET run_after=clock_timestamp() WHERE id=:id"), {"id": job_id})
    assert read_events(api, job_id) == [
        ("accepted", None, "pending", 0, None),
        ("claimed", "pending", "running", 1, None),
        ("retry_scheduled", "running", "pending", 1, "handler_error"),
        ("claimed", "pending", "running", 2, None),
        ("retry_scheduled", "running", "pending", 2, "handler_error"),
        ("claimed", "pending", "running", 3, None),
        ("failed", "running", "failed", 3, "handler_error"),
    ]
    first = history(api, job_id, params={"limit": 2})
    assert first["next_after"] == first["events"][-1]["event_id"]
    tail = history(api, job_id, params={"after": first["next_after"]})
    assert first["events"] + tail["events"] == history(api, job_id)["events"]
    assert tail["next_after"] is None
    assert request(api, "GET", "/jobs/0/history").status_code == 404
    assert request(api, "GET", f"/jobs/{job_id}/history", params={"limit": 101}).status_code == 422


def test_lease_recovery_and_failed_history_leave_a_consistent_claim(api, durable_engine, monkeypatch):
    from cloud_native_operations_platform import job_queue

    job_id = post(api, {}, "recovered-history").json()["id"]
    queue = job_queue.JobQueue(sessionmaker(durable_engine))
    original = job_queue.record_event

    def reject(*args, **kwargs):
        raise OperationalError(None, None, RuntimeError("injected history write failure"))

    monkeypatch.setattr(job_queue, "record_event", reject)
    with pytest.raises(OperationalError):
        queue.claim()
    monkeypatch.setattr(job_queue, "record_event", original)
    claim = queue.claim()
    assert claim.job_id == job_id and claim.attempt_count == 1
    with monkeypatch.context() as fault:
        fault.setattr(job_queue, "record_event", reject)
        with pytest.raises(OperationalError):
            queue.succeed(claim, {"must_rollback": True})
    with durable_engine.begin() as connection:
        assert connection.execute(text("SELECT status, result FROM jobs WHERE id=:id"), {"id": job_id}).one() == ("running", None)
        connection.execute(text("UPDATE jobs SET lease_expires_at=clock_timestamp() WHERE id=:id"), {"id": job_id})
    assert queue.recover_expired()[0].status == "pending"
    assert not queue.succeed(claim, {"stale": True})
    with durable_engine.begin() as connection:
        connection.execute(text("UPDATE jobs SET run_after=clock_timestamp() WHERE id=:id"), {"id": job_id})
    assert queue.fail(queue.claim(), "unsupported_payload", retryable=False) == "failed"
    assert read_events(api, job_id) == [
        ("accepted", None, "pending", 0, None),
        ("claimed", "pending", "running", 1, None),
        ("lease_recovered", "running", "pending", 1, "lease_expired"),
        ("claimed", "pending", "running", 2, None),
        ("failed", "running", "failed", 2, "unsupported_payload"),
    ]


@pytest.mark.parametrize("failed_write", ["record_event", "enqueue"])
def test_sqs_retry_rolls_back_history_and_dispatch_together(api, durable_engine, monkeypatch, failed_write):
    from cloud_native_operations_platform import job_queue

    monkeypatch.setattr(api.settings, "job_queue_transport", "sqs-local")
    accepted = post(api, {}, "sqs-retry")
    assert accepted.status_code == 201
    job_id = accepted.json()["id"]
    queue = job_queue.JobQueue(sessionmaker(durable_engine))
    with durable_engine.connect() as connection:
        initial_event = connection.scalar(text("SELECT event_id FROM job_outbox WHERE job_id=:id"), {"id": job_id})
    delivery = job_queue.DispatchMessage(initial_event, job_id, 1)
    claim = queue.claim_event(delivery)
    assert claim.generation == 1
    original = getattr(job_queue, failed_write)

    def fail_after_write(session, *args, **kwargs):
        original(session, *args, **kwargs)
        session.flush()
        raise OperationalError(None, None, RuntimeError("injected retry write failure"))

    with monkeypatch.context() as fault:
        fault.setattr(job_queue, failed_write, fail_after_write)
        with pytest.raises(OperationalError):
            queue.fail(claim, "handler_error", retryable=True)
    assert counts(durable_engine) == (1, 1, 2, 1)
    with durable_engine.connect() as connection:
        assert connection.execute(text("SELECT status, dispatch_generation FROM jobs WHERE id=:id"),
                                  {"id": job_id}).one() == ("running", 1)
    assert queue.fail(claim, "handler_error", retryable=True) == "pending"
    assert counts(durable_engine) == (1, 1, 3, 2)
    assert queue.claim_event(delivery) == "ack"
    last = history(api, job_id)["events"][-1]
    assert (last["event_type"], last["generation"], last["attempt"]) == ("retry_scheduled", 2, 1)
    assert post(api, {}, "sqs-retry").content == accepted.content


def test_additive_migration_and_downgrade_guards(api):
    old, history, new = "61e440a715c3", "724a8fa945bd", "c9a70f16b842"

    def downgrade(engine, target):
        config = Config("alembic.ini")
        with engine.begin() as connection:
            config.attributes["connection"] = connection
            command.downgrade(config, target)

    def query(engine, sql):
        with engine.connect() as connection:
            return connection.execute(text(sql)).all()

    server = DisposablePostgres(None)
    try:
        server.start()
        engine = build_engine(server)
        try:
            with guarded_engine(engine, server):
                migrate(engine, old)
                with engine.begin() as connection:
                    connection.execute(text(
                        "INSERT INTO jobs (status,payload,queue_transport,dispatch_generation) VALUES"
                        " ('pending','{}','sqs',1), ('pending','{}','postgres',0);"
                        "INSERT INTO job_outbox (event_id,job_id,generation,next_attempt_at)"
                        " SELECT gen_random_uuid(),id,1,run_after FROM jobs WHERE queue_transport='sqs'"
                    ))
                jobs = query(engine, "SELECT * FROM jobs ORDER BY id")
                outbox = query(engine, "SELECT * FROM job_outbox ORDER BY job_id")
                migrate(engine, history)
                assert query(engine, "SELECT * FROM jobs ORDER BY id") == jobs
                migrate(engine)
                assert [tuple(row)[:-1] for row in query(engine, "SELECT * FROM jobs ORDER BY id")] == [tuple(row) for row in jobs]
                assert query(engine, "SELECT traceparent FROM jobs ORDER BY id") == [(None,), (None,)]
                assert query(engine, "SELECT * FROM job_outbox ORDER BY job_id") == outbox
                assert query(engine, "SELECT * FROM job_history") == []
                assert query(engine, "SELECT * FROM job_request_keys") == []
                downgrade(engine, old)
                assert query(engine, "SELECT version_num FROM alembic_version") == [(old,)]
                with pytest.raises(RuntimeError, match="contains outbox history"):
                    downgrade(engine, "8d931afb0c42")
                migrate(engine)
                from cloud_native_operations_platform.job_queue import JobQueue
                queue = JobQueue(sessionmaker(engine))
                claim = queue.claim()
                assert claim.job_id == jobs[1].id
                assert queue.succeed(claim, {})
                assert query(engine, "SELECT event_type FROM job_history ORDER BY event_id") == [("claimed",), ("succeeded",)]
                with pytest.raises(RuntimeError, match="Cannot discard committed request keys or job history"):
                    downgrade(engine, old)
                assert query(engine, "SELECT version_num FROM alembic_version") == [(new,)]
                assert query(engine, "SELECT count(*) FROM job_history") == [(2,)]
                with engine.begin() as connection:
                    connection.execute(text("UPDATE jobs SET traceparent=:value WHERE id=:id"),
                                       {"value": "00-" + "a"*32 + "-" + "b"*16 + "-01", "id": claim.job_id})
                with pytest.raises(RuntimeError, match="Cannot discard persisted trace context"):
                    downgrade(engine, history)
                assert query(engine, "SELECT version_num FROM alembic_version") == [(new,)]
        finally:
            engine.dispose()
    finally:
        server.close()


@pytest.mark.parametrize("transport", ["postgres", "sqs-local"])
def test_durable_trace_context_survives_replay_and_claim(api, durable_engine, monkeypatch, transport):
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
    from cloud_native_operations_platform.job_queue import JobQueue
    from cloud_native_operations_platform.outbox import Outbox
    from cloud_native_operations_platform.tracing import trace_runtime, canonical_traceparent
    from cloud_native_operations_platform.worker import process_claim, summarize_payload

    monkeypatch.setattr(api.settings, "job_queue_transport", transport)
    exporter = InMemorySpanExporter()
    with trace_runtime(True, "api", exporter=exporter, ratio=1):
        first = request(api, "POST", "/jobs", json={"payload": {"synthetic": True}},
                        headers={"Idempotency-Key": "trace-replay", "traceparent": "00-" + "a"*32 + "-" + "b"*16 + "-01"})
        assert first.status_code == 201
        job_id = first.json()["id"]
        with durable_engine.connect() as connection:
            saved = connection.scalar(text("SELECT traceparent FROM jobs WHERE id=:id"), {"id": job_id})
        assert saved is not None and canonical_traceparent(saved) == saved and saved[3:35] != "a"*32
        assert post(api, {"synthetic": True}, "trace-replay").content == first.content
        with durable_engine.connect() as connection:
            assert connection.scalar(text("SELECT traceparent FROM jobs WHERE id=:id"), {"id": job_id}) == saved

    queue = JobQueue(sessionmaker(durable_engine))
    relay_spans = InMemorySpanExporter()
    messages = []
    if transport == "sqs-local":
        from types import SimpleNamespace
        from cloud_native_operations_platform.sqs_transport import publish_one
        outbox = Outbox(sessionmaker(durable_engine))
        broker = SimpleNamespace(send=messages.append)
        with trace_runtime(True, "relay", exporter=relay_spans, ratio=1):
            assert publish_one(outbox, broker)
        claim = queue.claim_event(messages[-1])
    else:
        claim = queue.claim()
    assert claim.traceparent == saved

    def transient_failure(_payload):
        raise RuntimeError("synthetic-handler-error")

    first_worker = InMemorySpanExporter()
    with trace_runtime(True, "worker", exporter=first_worker, ratio=1):
        assert process_claim(queue, claim, "b"*32, transient_failure) == "pending"

    # Advance only this owned test job and its current outbox generation.
    with durable_engine.begin() as connection:
        connection.execute(text("UPDATE jobs SET run_after=clock_timestamp() WHERE id=:id"), {"id": job_id})
        if transport == "sqs-local":
            connection.execute(text(
                "UPDATE job_outbox SET next_attempt_at=clock_timestamp() WHERE job_id=:id AND generation=2"
            ), {"id": job_id})
    if transport == "sqs-local":
        assert queue.claim_event(messages[0]) == "ack"
        second_relay = InMemorySpanExporter()
        with trace_runtime(True, "relay", exporter=second_relay, ratio=1):
            assert publish_one(outbox, broker)
        claim = queue.claim_event(messages[-1])
        producers = (*relay_spans.get_finished_spans(), *second_relay.get_finished_spans())
        assert len(producers) == 2 and all(item.name == "sqs.publish" for item in producers)
    else:
        claim = queue.claim()
        producers = ()
    assert claim.attempt_count == 2 and claim.traceparent == saved
    worker = InMemorySpanExporter()
    with trace_runtime(True, "worker", exporter=worker, ratio=1):
        assert process_claim(queue, claim, "c"*32, summarize_payload) == "succeeded"
    first_result = first_worker.get_finished_spans()[0]
    result = worker.get_finished_spans()[0]
    assert first_result.attributes["operations.outcome"] == "pending"
    assert first_result.status.status_code.name == "ERROR"
    assert result.attributes["operations.outcome"] == "succeeded"
    for item in (*producers, first_result, result):
        assert item.context.trace_id == int(saved[3:35], 16)
        assert item.parent.span_id == int(saved[36:52], 16)
    assert first_result.context.span_id != result.context.span_id
    with durable_engine.connect() as connection:
        assert connection.scalar(text("SELECT traceparent FROM jobs WHERE id=:id"), {"id": job_id}) == saved
