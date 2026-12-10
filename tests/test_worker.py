import asyncio
import multiprocessing
import os
import signal
import socket
from concurrent.futures import ThreadPoolExecutor
from contextlib import chdir, contextmanager, nullcontext
from datetime import timedelta
from tempfile import TemporaryDirectory
from threading import Barrier, Event, Thread
from time import monotonic
from unittest.mock import patch

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session, sessionmaker

from cloud_native_operations_platform import worker
from scripts.test_disposable_postgres import DisposablePostgres, SafetyError, build_engine, guarded_engine, migrate


@pytest.fixture
def job_queue(durable_engine):
    from cloud_native_operations_platform.job_queue import JobQueue

    return JobQueue(sessionmaker(bind=durable_engine))


@pytest.fixture
def test_job_ids(durable_engine):
    job_ids = []
    try:
        yield job_ids
    finally:
        if job_ids:
            with durable_engine.begin() as connection:
                connection.execute(text("DELETE FROM public.job_history WHERE job_id = ANY(:ids)"), {"ids": job_ids})
                connection.execute(text("DELETE FROM public.job_request_keys WHERE job_id = ANY(:ids)"), {"ids": job_ids})
                connection.execute(text("DELETE FROM public.jobs WHERE id = ANY(:ids)"), {"ids": job_ids})


@pytest.fixture
def enqueue(durable_engine, test_job_ids):
    from cloud_native_operations_platform.models import Job

    def insert(payload=None, **values):
        with Session(durable_engine) as session, session.begin():
            job = Job(payload=payload if payload is not None else {"sample": 1}, **values)
            session.add(job)
            session.flush()
            test_job_ids.append(job.id)
            return job.id

    return insert


def row_for(engine, job_id):
    with engine.connect() as connection:
        return connection.execute(
            text("SELECT * FROM public.jobs WHERE id = :id"), {"id": job_id}
        ).mappings().one()


def make_due(engine, job_id):
    with engine.begin() as connection:
        connection.execute(text(
            "UPDATE public.jobs SET run_after = clock_timestamp() - interval '1 second' WHERE id = :id"
        ), {"id": job_id})


def expire_lease(engine, job_id):
    with engine.begin() as connection:
        connection.execute(text(
            "UPDATE public.jobs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = :id"
        ), {"id": job_id})


def test_simultaneous_workers_claim_single_job_once(job_queue, enqueue, durable_engine):
    job_id = enqueue()
    ready = Barrier(2)

    def claim():
        ready.wait(timeout=5)
        return job_queue.claim()

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(claim) for _ in range(2)]
        claims = [future.result(timeout=10) for future in futures]
    assert sum(claim is not None for claim in claims) == 1
    winner = next(claim for claim in claims if claim is not None)
    assert winner.job_id == job_id
    assert row_for(durable_engine, job_id)["attempt_count"] == 1


def test_locked_job_does_not_block_other_work(job_queue, enqueue, durable_engine):
    first = enqueue()
    second = enqueue()
    with durable_engine.begin() as blocker:
        blocker.execute(text("SELECT id FROM public.jobs WHERE id = :id FOR UPDATE"), {"id": first})
        assert job_queue.claim().job_id == second
    assert job_queue.claim().job_id == first


def test_expired_lease_recovers_and_stale_claim_cannot_complete(job_queue, enqueue, durable_engine):
    job_id = enqueue()
    old = job_queue.claim()
    assert old.job_id == job_id
    expire_lease(durable_engine, job_id)
    assert not job_queue.succeed(old, {"stale": True})
    assert job_queue.fail(old, "handler_error", retryable=True) is None
    assert [item.job_id for item in job_queue.recover_expired()] == [job_id]
    recovered = row_for(durable_engine, job_id)
    assert recovered["status"] == "pending"
    assert recovered["last_error_code"] == "lease_expired"
    assert recovered["claim_token"] is None
    assert job_queue.claim() is None
    make_due(durable_engine, job_id)
    replacement = job_queue.claim()
    assert replacement.attempt_count == 2
    assert replacement.token != old.token
    assert not job_queue.succeed(old, {"stale": True})
    assert job_queue.succeed(replacement, {"recovered": True})
    assert row_for(durable_engine, job_id)["result"] == {"recovered": True}


def test_lease_expiry_is_checked_after_waiting_for_row_lock(job_queue, enqueue, durable_engine):
    job_id = enqueue()
    claim = job_queue.claim()
    with durable_engine.begin() as connection:
        connection.execute(text(
            "UPDATE public.jobs SET lease_expires_at = clock_timestamp() + interval '400 milliseconds' "
            "WHERE id = :id"
        ), {"id": job_id})
    with ThreadPoolExecutor(max_workers=1) as pool:
        with durable_engine.begin() as blocker:
            blocker.execute(text("SELECT id FROM public.jobs WHERE id = :id FOR UPDATE"), {"id": job_id})
            completion = pool.submit(job_queue.succeed, claim, {"late": True})
            blocker.execute(text("SELECT pg_sleep(0.5)"))
        assert completion.result(timeout=5) is False
    assert row_for(durable_engine, job_id)["status"] == "running"


def test_completion_lock_wait_is_bounded(job_queue, enqueue, durable_engine):
    job_id = enqueue()
    claim = job_queue.claim()
    with durable_engine.begin() as blocker:
        blocker.execute(text("SELECT id FROM public.jobs WHERE id = :id FOR UPDATE"), {"id": job_id})
        with pytest.raises(OperationalError) as error:
            job_queue.succeed(claim, {"blocked": True})
        assert error.value.orig.sqlstate == "55P03"
    assert job_queue.succeed(claim, {"ok": True})


@pytest.mark.parametrize("terminal_path", ["handler_error", "lease_expired"])
def test_retry_exhaustion_stops_after_three_attempts(job_queue, enqueue, durable_engine, terminal_path):
    job_id = enqueue()
    for attempt in (1, 2):
        claim = job_queue.claim()
        assert claim.attempt_count == attempt
        assert job_queue.fail(claim, "handler_error", retryable=True) == "pending"
        pending = row_for(durable_engine, job_id)
        delay = pending["run_after"] - pending["updated_at"]
        assert abs(delay - timedelta(seconds=5 * attempt)) < timedelta(milliseconds=200)
        assert job_queue.claim() is None
        make_due(durable_engine, job_id)
    last = job_queue.claim()
    assert last.attempt_count == 3
    if terminal_path == "lease_expired":
        expire_lease(durable_engine, job_id)
        assert [item.status for item in job_queue.recover_expired()] == ["failed"]
    else:
        assert job_queue.fail(last, "handler_error", retryable=True) == "failed"
    failed = row_for(durable_engine, job_id)
    assert failed["status"] == "failed"
    assert failed["last_error_code"] == terminal_path
    assert failed["finished_at"] is not None
    assert failed["claim_token"] is None
    assert failed["lease_expires_at"] is None
    assert job_queue.claim() is None


def test_permanent_failure_is_not_retried(job_queue, enqueue, durable_engine):
    job_id = enqueue({"large": "x" * (1024 * 1024)})
    assert worker.run_worker(job_queue, Event().is_set, once=True) == 0
    failed = row_for(durable_engine, job_id)
    assert failed["status"] == "failed"
    assert failed["attempt_count"] == 1
    assert failed["last_error_code"] == "payload_too_large"
    assert job_queue.claim() is None


def test_failed_completion_rolls_back_without_losing_ownership(job_queue, enqueue, durable_engine):
    job_id = enqueue()
    claim = job_queue.claim()
    with pytest.raises(IntegrityError):
        job_queue.succeed(claim, None)
    running = row_for(durable_engine, job_id)
    assert running["status"] == "running"
    assert running["claim_token"] == claim.token
    assert running["result"] is None
    assert job_queue.succeed(claim, {"ok": True})
    assert not job_queue.succeed(claim, {"duplicate": True})
    assert row_for(durable_engine, job_id)["result"] == {"ok": True}


def test_stop_finishes_current_job_and_leaves_next_pending(job_queue, enqueue, durable_engine):
    first = enqueue()
    second = enqueue()
    stop = Event()

    def handler(payload):
        stop.set()
        return worker.summarize_payload(payload)

    assert worker.run_worker(job_queue, stop.is_set, handler=handler) == 0
    assert row_for(durable_engine, first)["status"] == "succeeded"
    assert row_for(durable_engine, second)["status"] == "pending"


def test_payload_summary_is_deterministic():
    assert worker.summarize_payload({"b": {"y": 1, "x": 2}, "a": 3}) == worker.summarize_payload(
        {"a": 3, "b": {"x": 2, "y": 1}}
    )


def run_child_worker(metadata, argv, ready, events, pause_after_claim, report_metrics, claim_barrier):
    # The spawned process gets only run-owned Docker details over a local process pipe.
    server = DisposablePostgres(None)
    if server.context != metadata["context"]:
        raise SafetyError("The worker child has an unexpected Docker context.")
    for name in ("run_id", "name", "password", "port", "system_id", "volume", "network", "container"):
        setattr(server, name, metadata[name])
    server.verify_resources()
    engine = build_engine(server)
    sessions = sessionmaker(bind=engine)
    log_event = worker.log_event

    def open_session():
        if ready is not None:
            ready.set()
        return sessions()

    def observe_event(event, worker_id, **fields):
        log_event(event, worker_id, **fields)
        if events is not None:
            if report_metrics:
                registry = worker.worker_metrics.registry
                fields["metrics"] = {
                    "claims": registry.get_sample_value("operations_worker_claims_total"),
                    "successes": registry.get_sample_value(
                        "operations_worker_outcomes_total", {"outcome": "succeeded"},
                    ),
                    "retries": registry.get_sample_value(
                        "operations_worker_outcomes_total", {"outcome": "retried"},
                    ),
                    "expirations": registry.get_sample_value(
                        "operations_worker_expired_leases_total", {"outcome": "retried"},
                    ),
                }
            events.send((event, fields))
        if pause_after_claim and event == "job_claimed":
            # The claim is committed here. Freeze before the handler or outcome can run.
            Event().wait(timeout=60)
            raise AssertionError("The crash test did not kill the paused worker.")

    try:
        with TemporaryDirectory() as directory, chdir(directory), patch.dict(
            os.environ, {"DATABASE_URL": "postgresql+psycopg://127.0.0.1:1/unused"}
        ), guarded_engine(engine, server), patch.object(worker, "log_event", observe_event):
            from cloud_native_operations_platform.job_queue import JobQueue

            claim = JobQueue.claim

            def claim_together(queue):
                claim_barrier.wait(timeout=15)
                return claim(queue)

            synchronized = patch.object(JobQueue, "claim", claim_together) if claim_barrier is not None else nullcontext()
            with synchronized:
                raise SystemExit(worker.main(argv, session_factory=open_session))
    finally:
        engine.dispose()
        if events is not None:
            events.close()


@contextmanager
def spawn_worker(
    server, argv, *, ready=None, events=None, pause_after_claim=False, report_metrics=False, claim_barrier=None,
):
    ctx = multiprocessing.get_context("spawn")
    child = ctx.Process(
        target=run_child_worker,
        args=(vars(server).copy(), argv, ready, events, pause_after_claim, report_metrics, claim_barrier),
    )
    child.start()
    try:
        assert child.pid != os.getpid()
        yield child
    finally:
        if child.is_alive():
            child.terminate()
            child.join(timeout=5)
        if child.is_alive():
            child.kill()
            child.join(timeout=5)
        child.close()


@contextmanager
def observe_worker(server, argv, *, pause_after_claim=False, report_metrics=False, claim_barrier=None):
    receiver, sender = multiprocessing.get_context("spawn").Pipe(duplex=False)
    with receiver, sender:
        with spawn_worker(server, argv, events=sender, pause_after_claim=pause_after_claim,
                          report_metrics=report_metrics, claim_barrier=claim_barrier) as child:
            sender.close()
            yield child, receiver


def expect_worker_event(events, name, *, timeout=10):
    assert events.poll(timeout), f"Worker did not report {name} within {timeout} seconds."
    try:
        event, fields = events.recv()
    except EOFError:
        pytest.fail(f"Worker exited before reporting {name}.")
    assert event == name
    return fields


def test_spawned_worker_exits_cleanly_on_sigterm(disposable_server):
    ready = multiprocessing.get_context("spawn").Event()
    with spawn_worker(disposable_server, [], ready=ready) as child:
        assert ready.wait(timeout=10)
        os.kill(child.pid, signal.SIGTERM)
        child.join(timeout=10)
        assert child.exitcode == 0


def test_simultaneous_spawned_workers_count_one_committed_outcome(durable_engine, disposable_server, enqueue):
    job_id = enqueue({"case": "simultaneous workers"})
    barrier = multiprocessing.get_context("spawn").Barrier(2)
    with (
        observe_worker(disposable_server, ["--once"], report_metrics=True, claim_barrier=barrier) as first,
        observe_worker(disposable_server, ["--once"], report_metrics=True, claim_barrier=barrier) as second,
    ):
        assert first[0].pid != second[0].pid
        histories = []
        for child, events in (first, second):
            child.join(timeout=20)
            assert child.exitcode == 0
            history = []
            while not history or history[-1][0] != "worker_stopped":
                assert events.poll(1), "Worker did not report its final counters."
                history.append(events.recv())
            histories.append(history)
    assert sorted([name for name, _ in history] for history in histories) == [
        ["worker_started", "job_claimed", "job_outcome", "worker_stopped"],
        ["worker_started", "worker_stopped"],
    ]
    final_metrics = [history[-1][1]["metrics"] for history in histories]
    assert sorted((metrics["claims"], metrics["successes"]) for metrics in final_metrics) == [(0, 0), (1, 1)]
    stored = row_for(durable_engine, job_id)
    assert (stored["status"], stored["attempt_count"]) == ("succeeded", 1)


def test_trickling_metrics_request_does_not_block_worker_or_shutdown(durable_engine, enqueue, monkeypatch):
    from cloud_native_operations_platform import observability as obs

    entered = Event()
    stop_sending = Event()
    handle_request = obs.BaseHTTPRequestHandler.handle_one_request

    def mark_active(handler):
        entered.set()
        return handle_request(handler)

    monkeypatch.setattr(obs.BaseHTTPRequestHandler, "handle_one_request", mark_active)

    @contextmanager
    def listener_with_trickling_client(registry, _port, **_options):
        client = None
        sender = None
        try:
            with obs.metrics_listener(registry, 0, component="worker") as port:
                client = socket.create_connection(("127.0.0.1", port), timeout=2)
                client.sendall(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nX-Test: ")

                def trickle():
                    while not stop_sending.wait(0.05):
                        try:
                            client.sendall(b"x")
                        except OSError:
                            return

                sender = Thread(target=trickle, daemon=True)
                sender.start()
                assert entered.wait(2), "The metrics server never accepted the stalled request."
                yield
                shutdown_started = monotonic()
            assert monotonic() - shutdown_started < 1.5
            try:
                assert client.recv(1) == b""
            except ConnectionResetError:
                pass
        finally:
            stop_sending.set()
            if sender is not None:
                sender.join(timeout=1)
            if client is not None:
                client.close()

    monkeypatch.setattr(worker, "metrics_listener", listener_with_trickling_client)
    payload = {"case": "stalled metrics connection"}
    job_id = enqueue(payload)
    assert worker.main(["--once"], session_factory=sessionmaker(bind=durable_engine)) == 0
    stored = row_for(durable_engine, job_id)
    assert (stored["status"], stored["attempt_count"], stored["result"]) == (
        "succeeded", 1, worker.summarize_payload(payload),
    )


def test_another_worker_recovers_job_after_sigkill(durable_engine, disposable_server, enqueue):
    payload = {"recover_after": "abrupt termination"}
    job_id = enqueue(payload)
    with observe_worker(
        disposable_server, ["--once"], pause_after_claim=True, report_metrics=True,
    ) as (first, events):
        expect_worker_event(events, "worker_started")
        claimed = expect_worker_event(events, "job_claimed")
        assert claimed.pop("metrics") == {"claims": 1, "successes": 0, "retries": 0, "expirations": 0}
        assert claimed == {"job_id": job_id, "attempt": 1}
        abandoned = row_for(durable_engine, job_id)
        assert abandoned["status"] == "running"
        assert abandoned["attempt_count"] == 1
        assert abandoned["claim_token"] is not None
        assert abandoned["result"] is None

        first.kill()
        first.join(timeout=10)
        assert first.exitcode == -signal.SIGKILL

    assert row_for(durable_engine, job_id) == abandoned
    # Let PostgreSQL expire the original 30-second lease and apply the normal retry delay.
    with observe_worker(disposable_server, [], report_metrics=True) as (replacement, events):
        started = expect_worker_event(events, "worker_started")
        assert started["metrics"] == {"claims": 0, "successes": 0, "retries": 0, "expirations": 0}
        expired = expect_worker_event(events, "lease_expired", timeout=50)
        assert expired.pop("metrics") == {"claims": 0, "successes": 0, "retries": 1, "expirations": 1}
        assert expired == {"job_id": job_id, "attempt": 1, "outcome": "pending"}
        reclaimed = expect_worker_event(events, "job_claimed")
        assert reclaimed.pop("metrics") == {"claims": 1, "successes": 0, "retries": 1, "expirations": 1}
        assert reclaimed == {"job_id": job_id, "attempt": 2}
        outcome = expect_worker_event(events, "job_outcome")
        assert (outcome["job_id"], outcome["attempt"], outcome["outcome"]) == (job_id, 2, "succeeded")
        assert outcome["metrics"] == {"claims": 1, "successes": 1, "retries": 1, "expirations": 1}
        os.kill(replacement.pid, signal.SIGTERM)
        expect_worker_event(events, "worker_stopped")
        replacement.join(timeout=10)
        assert replacement.exitcode == 0

    completed = row_for(durable_engine, job_id)
    assert completed["status"] == "succeeded"
    assert completed["attempt_count"] == 2
    assert completed["result"] == worker.summarize_payload(payload)
    assert completed["finished_at"] >= abandoned["lease_expires_at"]
    assert completed["claim_token"] is None
    assert completed["lease_expires_at"] is None

    with observe_worker(disposable_server, ["--once"]) as (replay, events):
        expect_worker_event(events, "worker_started")
        expect_worker_event(events, "worker_stopped")
        replay.join(timeout=10)
        assert replay.exitcode == 0
    assert row_for(durable_engine, job_id) == completed


def test_api_job_is_processed_by_spawned_worker(durable_engine, disposable_server, test_job_ids, monkeypatch):
    from cloud_native_operations_platform import database
    from cloud_native_operations_platform.main import app

    def get_test_session():
        with Session(durable_engine) as session:
            yield session

    def reject_default_engine():
        pytest.fail("The API attempted to use its default database engine.")

    monkeypatch.setattr(database.engine, "connect", reject_default_engine)
    monkeypatch.setitem(app.dependency_overrides, database.get_db, get_test_session)

    async def request(method, path, **kwargs):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            return await client.request(method, path, **kwargs)

    payload = {"version": 2, "summary": ["one", "two"]}
    accepted = asyncio.run(request("POST", "/jobs", json={"payload": payload}))
    assert accepted.status_code == 201
    job = accepted.json()
    test_job_ids.append(job["id"])
    assert job["status"] == "pending"
    assert set(job) == {"id", "status", "payload", "created_at", "updated_at"}

    with spawn_worker(disposable_server, ["--once"]) as child:
        child.join(timeout=15)
        assert child.exitcode == 0

    fetched = asyncio.run(request("GET", f"/jobs/{job['id']}"))
    assert fetched.status_code == 200
    updated = fetched.json()
    assert updated["status"] == "succeeded"
    assert updated["payload"] == payload
    assert set(updated) == set(job)
    stored = row_for(durable_engine, job["id"])
    assert stored["result"] == worker.summarize_payload(payload)
    assert stored["attempt_count"] == 1


def test_migration_preserves_existing_job():
    server = DisposablePostgres(None)
    try:
        server.start()
        engine = build_engine(server)
        try:
            with guarded_engine(engine, server):
                migrate(engine, "f0c54f3ad450")
                with engine.begin() as connection:
                    previous = connection.execute(text(
                        "INSERT INTO public.jobs (status, payload) VALUES ('pending', '{\"existing\": true}') "
                        "RETURNING id, status, payload, created_at, updated_at"
                    )).mappings().one()
                migrate(engine)
                current = row_for(engine, previous["id"])
                assert {field: current[field] for field in previous} == dict(previous)
                assert current["attempt_count"] == 0
                assert current["max_attempts"] == 3
                assert current["run_after"] >= current["created_at"]
                assert current["claim_token"] is None
                assert current["lease_expires_at"] is None
                assert current["result"] is None
                assert current["last_error_code"] is None
                assert current["finished_at"] is None
        finally:
            engine.dispose()
    finally:
        server.close()
