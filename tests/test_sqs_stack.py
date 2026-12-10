"""Integration scenarios for the guarded local SQS stack."""

import re
from textwrap import dedent

from scripts.test_container_stack import StackError


BOOT = """
import json
import os
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.orm import sessionmaker
from cloud_native_operations_platform.config import settings
from cloud_native_operations_platform.database import create_database_engine
from cloud_native_operations_platform.job_queue import DispatchMessage, JobQueue
from cloud_native_operations_platform.outbox import Outbox
from cloud_native_operations_platform.sqs_transport import (
    Broker, consume_one, message_body, parse_message, publish_one, run_loop,
)

engine = create_database_engine()
sessions = sessionmaker(engine)
queue = JobQueue(sessions)
outbox = Outbox(sessions)
broker = Broker(settings.sqs_run_id)

def wait_until(predicate, timeout=25):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if result := predicate():
            return result
        sleep(0.2)
    raise AssertionError("The disposable operation did not complete.")

def api(path, payload=None):
    req = Request("http://127.0.0.1:8000" + path,
                  data=None if payload is None else json.dumps({"payload": payload}).encode(),
                  headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=5) as response:
        return response.status, json.load(response)

def post(payload):
    status, body = api("/jobs", payload)
    assert status == 201 and body["status"] == "pending" and body["payload"] == payload
    return body["id"]

def row(statement, **values):
    with engine.connect() as connection:
        return connection.execute(text(statement), values).one()

def job(job_id):
    return row("SELECT status, attempt_count, dispatch_generation, queue_transport FROM jobs WHERE id=:id", id=job_id)

def event(job_id):
    record = row(
        "SELECT event_id, generation FROM job_outbox WHERE job_id=:id ORDER BY generation DESC LIMIT 1", id=job_id,
    )
    return DispatchMessage(record.event_id, job_id, record.generation)

def consume(transport=broker, **options):
    consume_one(queue, transport, uuid4().hex, lambda: False, wait=0, **options)

def drain_duplicates():
    # This reads only the source queue in the verified disposable project.
    for _ in range(12):
        if broker.actions.get_queue_attributes(QueueUrl=broker.source,
                AttributeNames=["ApproximateNumberOfMessages"])["Attributes"]["ApproximateNumberOfMessages"] == "0":
            return
        consume()
    raise AssertionError("Deliveries remained visible after the expected outcome.")
"""


def inside(stack, source, *, exit_code=0):
    result = stack.inside(BOOT + "\n" + dedent(source), allow_failure=True)
    if result.returncode != exit_code:
        # Report only the Python stdin line numbers and exit code. Guest stderr stays private.
        lines = ", ".join(re.findall(r'(?m)^\s*File "<stdin>", line (\d+)', result.stderr))
        raise StackError(
            f"Disposable SQS scenario exited {result.returncode}, expected {exit_code}. "
            f"Guest script lines: {lines or 'unavailable'}.",
        )
    return result.stdout


def number(stdout):
    return int(stdout.strip().splitlines()[-1])


def submit(stack, label):
    return number(inside(stack, f"print(post({{'scenario': {label!r}}}))"))


def expire_publisher(stack, job_id):
    stack.verified_admin_write(
        "UPDATE job_outbox SET claim_expires_at = clock_timestamp() - interval '1 second' "
        f"WHERE job_id = {job_id:d} AND state = 'sending';"
    )


def due_now(stack, job_id):
    stack.verified_admin_write(
        f"UPDATE jobs SET run_after = clock_timestamp() WHERE id = {job_id:d};"
        "UPDATE job_outbox SET next_attempt_at = clock_timestamp() "
        f"WHERE job_id = {job_id:d} AND state = 'ready';"
    )


def test_sqs_normal_processes_and_rollback(sqs_stack):
    stack = sqs_stack
    inside(stack, """
        def ready():
            try:
                return api("/ready")[0] == 200
            except (HTTPError, URLError):
                return False
        wait_until(ready)
        assert broker.actions.meta.service_model.metadata["protocol"] == "json"
        assert parse_message('{"version":1,"version":1}') is None
        assert parse_message('{"version":2,"job_id":1,"generation":1,"event_id":"invalid"}') is None
        assert parse_message("x" * 1025) is None

        from cloud_native_operations_platform.sqs_transport import ENDPOINT, local_client
        from unittest.mock import patch
        with patch.dict(os.environ, {"AWS_ENDPOINT_URL_SQS": "http://unused.invalid:1",
                                    "AWS_PROFILE": "nonexistent"}):
            isolated = local_client(read_timeout=4)
            assert isolated.meta.endpoint_url == ENDPOINT
            isolated.close()

        from fastapi import Request
        from importlib import import_module
        from cloud_native_operations_platform.schemas import JobCreate
        from cloud_native_operations_platform.job_queue import enqueue
        main = import_module("cloud_native_operations_platform.main")

        def injected_failure(session, *args):
            enqueue(session, *args)
            session.flush()
            raise RuntimeError("simulated transaction reversal")

        before = row("SELECT (SELECT count(*) FROM jobs), (SELECT count(*) FROM job_outbox)")
        with sessions() as session, patch.object(main, "enqueue", injected_failure):
            try:
                main.create_job(JobCreate(payload={"rollback": True}), Request({"type":"http", "headers":[]}), session)
            except RuntimeError:
                pass
            else:
                raise AssertionError("No rollback was forced.")
        assert row("SELECT (SELECT count(*) FROM jobs), (SELECT count(*) FROM job_outbox)") == before
    """)
    job_id = submit(stack, "normal processes")
    inside(stack, f"""
        assert job({job_id}) == ("pending", 0, 1, "sqs")
        assert queue.claim() is None
        assert event({job_id}).generation == 1
    """)
    stack.start_service("relay")
    stack.start_service("sqs-worker")
    try:
        inside(stack, f"""
            from hashlib import sha256
            wait_until(lambda: api("/jobs/{job_id}")[1]["status"] == "succeeded")
            assert job({job_id}) == ("succeeded", 1, 1, "sqs")
            result, = row("SELECT result FROM jobs WHERE id=:id", id={job_id})
            assert result == {{"key_count": 1, "sha256": sha256(b'{{"scenario":"normal processes"}}').hexdigest()}}
        """)
    finally:
        stack.stop_service("sqs-worker")
        stack.stop_service("relay")
    print("Atomic rollback, route isolation, and normal API/relay/worker process execution passed.")


def test_sqs_relay_crashes_and_commit_before_ack(sqs_stack):
    stack = sqs_stack
    job_id = submit(stack, "relay and ack crashes")
    inside(stack, """
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=2) as pool:
            reservations = list(pool.map(lambda _: outbox.reserve(), range(2)))
        assert sum(reservation is not None for reservation in reservations) == 1
        os._exit(41)
    """, exit_code=41)
    inside(stack, "assert outbox.reserve() is None")
    expire_publisher(stack, job_id)
    inside(stack, f"""
        reserved = outbox.reserve()
        assert reserved.message == event({job_id}) and reserved.attempt == 2
        broker.send(reserved.message)
        os._exit(42)
    """, exit_code=42)
    expire_publisher(stack, job_id)
    inside(stack, f"""
        assert publish_one(outbox, broker)
        assert row("SELECT state, send_attempts FROM job_outbox WHERE job_id=:id", id={job_id}) == ("sent", 3)
        class InterruptBeforeAck(Broker):
            def receive(self, wait):
                messages = self.polls.receive_message(
                    QueueUrl=self.source, WaitTimeSeconds=0, MaxNumberOfMessages=1, VisibilityTimeout=2,
                ).get("Messages", [])
                return messages[0] if messages else None

            def acknowledge(self, receipt):
                # The original receipt is never deleted. ElasticMQ must expire its visibility.
                os._exit(43)
        consume(InterruptBeforeAck(settings.sqs_run_id))
        raise AssertionError("No committed outcome reached the acknowledgement boundary.")
    """, exit_code=43)
    inside(stack, f"""
        assert job({job_id}) == ("succeeded", 1, 1, "sqs")
        def all_deliveries_visible():
            attributes = broker.actions.get_queue_attributes(
                QueueUrl=broker.source, AttributeNames=["ApproximateNumberOfMessages"],
            )["Attributes"]
            return attributes["ApproximateNumberOfMessages"] == "2"
        wait_until(all_deliveries_visible, timeout=8)
        drain_duplicates()
        assert job({job_id}) == ("succeeded", 1, 1, "sqs")
        kinds, = row(
            "SELECT array_agg(event_type ORDER BY event_id) FROM job_history WHERE job_id=:id", id={job_id},
        )
        assert kinds == ["accepted", "claimed", "succeeded"]
    """)
    print("Concurrent relay reservations and separate-process crashes before send, after send, and before ack passed.")


def test_sqs_recovers_expired_claim_without_original_delivery(sqs_stack):
    stack = sqs_stack
    job_id = submit(stack, "expired without notification")
    inside(stack, f"""
        assert publish_one(outbox, broker)
        delivery = broker.receive(0)
        message = parse_message(delivery["Body"])
        assert message == event({job_id})
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=2) as pool:
            decisions = list(pool.map(queue.claim_event, [message, message]))
        assert decisions.count("defer") == 1
        old = next(decision for decision in decisions if decision != "defer")
        assert old.job_id == {job_id}
        # Drop only this disposable notification to prove recovery does not depend on receiving it.
        broker.acknowledge(delivery["ReceiptHandle"])
    """)
    stack.verified_admin_write(
        "UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second' "
        f"WHERE id = {job_id:d} AND status = 'running';"
    )
    inside(stack, f"""
        from cloud_native_operations_platform.job_queue import Claim
        token, = row("SELECT claim_token FROM jobs WHERE id=:id", id={job_id})
        old = Claim({job_id}, 1, 3, token, None, "sqs", 1)
        assert queue.recover_expired() == []
        assert broker.receive(0) is None
        assert run_loop("relay", queue, outbox, broker, lambda: False, once=True) == 0
        assert job({job_id}) == ("pending", 1, 2, "sqs")
        assert not queue.succeed(old, {{"stale": True}})
        assert queue.claim_event(event({job_id})) == "defer"
    """)
    due_now(stack, job_id)
    inside(stack, f"""
        from cloud_native_operations_platform.job_queue import DispatchMessage
        old_id, = row("SELECT event_id FROM job_outbox WHERE job_id=:id AND generation=1", id={job_id})
        assert publish_one(outbox, broker)
        broker.send(DispatchMessage(old_id, {job_id}, 1))
        def retry(_payload):
            raise RuntimeError("temporary handler fault")
        for _ in range(3):
            consume(handler=retry)
        assert job({job_id}) == ("pending", 2, 3, "sqs")
    """)
    due_now(stack, job_id)
    inside(stack, f"""
        assert publish_one(outbox, broker)
        consume(handler=lambda _: (_ for _ in ()).throw(RuntimeError("retry exhausted")))
        assert job({job_id}) == ("failed", 3, 3, "sqs")
        assert row("SELECT count(*) FROM job_outbox WHERE job_id=:id", id={job_id})[0] == 3
    """)
    print("DB-only claim recovery, stale fencing, out-of-order delivery, and the three-attempt budget passed.")


def test_sqs_outages_dlq_replay_and_transfer(sqs_stack):
    stack = sqs_stack
    stack.stop_service("sqs")
    job_id = submit(stack, "broker stopped")
    try:
        for attempt in range(1, 9):
            inside(stack, f"""
                assert publish_one(outbox, broker)
                assert row("SELECT send_attempts FROM job_outbox WHERE job_id=:id", id={job_id})[0] == {attempt}
            """)
            due_now(stack, job_id)
        inside(stack, f"""
            assert job({job_id}) == ("pending", 0, 1, "sqs")
            report = outbox.report()
            assert report["current"]["parked"] == 1
            assert str(event({job_id}).event_id) in report["replay_candidates"]
        """)
    finally:
        stack.start_service("sqs")
        stack.run_once("sqs-init")
    inside(stack, f"""
        assert outbox.rearm(event({job_id}).event_id)
        assert not outbox.rearm(event({job_id}).event_id)
        assert publish_one(outbox, broker)
    """)
    inside(stack, """
        import subprocess
        import sys
        env = dict(os.environ, EXPECTED_DB_SYSTEM_ID=str(int(settings.expected_db_system_id) + 1))
        result = subprocess.run(
            [sys.executable, "-m", "cloud_native_operations_platform.sqs_transport", "consume", "--once"],
            env=env, capture_output=True, text=True, timeout=10,
        )
        assert result.returncode == 1 and "configuration_rejected" in result.stdout
        assert not result.stderr
    """)
    stack.stop_service("db")
    try:
        inside(stack, """
            assert run_loop("consume", queue, outbox, broker, lambda: False, once=True) == 1
            attributes = broker.actions.get_queue_attributes(
                QueueUrl=broker.source, AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
            )["Attributes"]
            assert attributes["ApproximateNumberOfMessages"] == "1"
            assert attributes["ApproximateNumberOfMessagesNotVisible"] == "0"
        """)
    finally:
        stack.restart_database()
    inside(stack, f"""
        consume()
        assert job({job_id}) == ("succeeded", 1, 1, "sqs")
    """)
    missing = submit(stack, "broker lost a sent notification")
    inside(stack, "assert publish_one(outbox, broker)")
    stack.stop_service("sqs")
    stack.start_service("sqs")
    stack.run_once("sqs-init")
    stack.verified_admin_write(
        "UPDATE job_outbox SET sent_at = clock_timestamp() - interval '3 minutes' "
        f"WHERE job_id = {missing:d} AND state = 'sent';"
    )
    inside(stack, f"""
        assert broker.receive(0) is None
        assert outbox.rearm(event({missing}).event_id)
        assert publish_one(outbox, broker)
        consume()
        assert job({missing}) == ("succeeded", 1, 1, "sqs")
        class FastPoisonProbe(Broker):
            def receive(self, wait):
                messages = self.polls.receive_message(
                    QueueUrl=self.source, WaitTimeSeconds=0, MaxNumberOfMessages=1, VisibilityTimeout=0,
                ).get("Messages", [])
                return messages[0] if messages else None
        poison = "synthetic-private-payload-canary"
        broker.actions.send_message(QueueUrl=broker.source, MessageBody=poison)
        probe = FastPoisonProbe(settings.sqs_run_id)
        for _ in range(10):
            consume(probe)
        assert broker.dlq_depth() == 1
        received = broker.actions.receive_message(QueueUrl=broker.dead_letter, WaitTimeSeconds=1)["Messages"][0]
        assert received["Body"] == poison
        assert row("SELECT count(*) FROM jobs WHERE status='running'")[0] == 0
    """)
    moved = submit(stack, "rollback to postgres")
    inside(stack, f"""
        assert publish_one(outbox, broker)
        delivery = broker.receive(0)
        notify = parse_message(delivery["Body"])
        assert notify == event({moved})
        assert outbox.transfer_to_postgres({moved})
        assert job({moved}) == ("pending", 0, 1, "postgres")
        assert queue.claim_event(notify) == "ack"
        broker.acknowledge(delivery["ReceiptHandle"])
        claim = queue.claim()
        assert claim.job_id == {moved} and queue.succeed(claim, {{"transferred": True}})

        import subprocess
        import sys
        environment = dict(os.environ)
        environment.pop("JOB_QUEUE_TRANSPORT")
        environment.pop("SQS_RUN_ID")
        environment["DISPOSABLE_DB_ROLE"] = "integration_migrator"
        environment["DATABASE_URL"] = {stack.environment["STACK_MIGRATION_DATABASE_URL"]!r}
        result = subprocess.run(
            [sys.executable, "-m", "alembic", "downgrade", "8d931afb0c42"],
            capture_output=True, text=True, timeout=15, env=environment,
        )
        assert result.returncode != 0 and "Cannot discard committed request keys or job history" in result.stderr
        assert row("SELECT version_num FROM alembic_version")[0] == "c9a70f16b842"
        assert job({moved}) == ("succeeded", 1, 1, "postgres")
        kinds, transports = row(
            "SELECT array_agg(event_type ORDER BY event_id), array_agg(transport ORDER BY event_id)"
            " FROM job_history WHERE job_id=:id", id={moved},
        )
        assert kinds == ["accepted", "transport_changed", "claimed", "succeeded"]
        assert transports == ["sqs", "postgres", "postgres", "postgres"]
    """)
    assert "synthetic-private-payload-canary" not in stack.redacted_logs()
    print("Broker/DB outages, parked and lost message replay, native DLQ transfer, and transport rollback passed.")
