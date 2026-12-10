"""Live acceptance for release protections missing from the baseline suites."""

import json
import re
import subprocess
from textwrap import dedent
from time import monotonic, sleep

from scripts.test_container_stack import ROOT, StackError
from scripts.test_release_local import await_value, local_stack, ready, start_workers, validate_limits


API = """
import json
from urllib.request import Request, urlopen

def get(path):
    with urlopen("http://127.0.0.1:8000" + path, timeout=3) as response:
        return json.load(response)

def submit(label, key=None, *, raw=False):
    headers = {"Content-Type": "application/json"}
    if key is not None:
        headers["Idempotency-Key"] = key
    request = Request("http://127.0.0.1:8000/jobs",
                      data=json.dumps({"payload": {"scenario": label}}).encode(),
                      headers=headers)
    with urlopen(request, timeout=3) as response:
        assert response.status == 201
        return response.read() if raw else json.load(response)["id"]
"""


def guest(stack, code):
    result = stack.inside(API + "\n" + dedent(code), allow_failure=True, timeout=35)
    if result.returncode:
        lines = re.findall(r'(?m)^\s*File "<stdin>", line (\d+)', result.stderr)
        raise StackError(f"Release guest failed at script lines {', '.join(lines) or 'unavailable'}.")
    return result.stdout.strip()


def submit(stack, label):
    return int(guest(stack, f"print(submit({label!r}))"))


def wait_for_job(stack, job_id, *, timeout=25):
    return await_value(
        lambda: guest(stack, f"print(get('/jobs/{job_id}')['status'])") == "succeeded",
        timeout, "A synthetic job did not complete after recovery.",
    )


def archive_command(stack, command, input_data=None):
    db = stack.service("db", started=True)
    if not stack.system_id or stack.postgres(
        "SELECT current_database(), current_user, system_identifier FROM pg_catalog.pg_control_system();"
    ) != f"operations_test|disposable_test|{stack.system_id}":
        raise StackError("Archive operations require a verified disposable cluster identity.")
    result = subprocess.run(["docker", "--context", stack.context, "exec", "-i", db["id"], *command],
                            cwd=ROOT, capture_output=True, input=input_data, timeout=20, check=False)
    if result.returncode or len(result.stdout) > 16 * 1024**2:
        raise StackError("The disposable archive operation failed its exit or size check.")
    return result.stdout


def fingerprint(stack):
    return stack.postgres(
        "SELECT version_num FROM public.alembic_version;"
        "SELECT md5(string_agg(to_jsonb(j)::text, ',' ORDER BY id)) FROM public.jobs j;"
        "SELECT md5(string_agg(to_jsonb(e)::text, ',' ORDER BY event_id)) FROM public.job_outbox e;"
        "SELECT md5(string_agg(to_jsonb(h)::text, ',' ORDER BY event_id)) FROM public.job_history h;"
        "SELECT md5(string_agg(to_jsonb(k)::text, ',' ORDER BY job_id)) FROM public.job_request_keys k;"
        "SELECT last_value, is_called FROM public.jobs_id_seq;"
        "SELECT last_value, is_called FROM public.job_history_event_id_seq;"
    )


def test_sqs_runtime_permissions_and_schema_gate(release_args):
    with local_stack(release_args, sqs=True) as stack:
        stack.start()
        ready(stack)
        assert stack.postgres(
            "SELECT pg_get_userbyid(relowner), has_schema_privilege('integration_app','public','CREATE'),"
            " has_table_privilege('integration_app','public.alembic_version','UPDATE'),"
            " has_table_privilege('integration_app','public.job_outbox','UPDATE')"
            " FROM pg_class WHERE oid = 'public.job_outbox'::regclass;"
        ) == "integration_migrator|f|f|t"
        assert stack.postgres(
            "SELECT has_table_privilege('integration_app','job_history','INSERT'),"
            " has_table_privilege('integration_app','job_history','UPDATE,DELETE,TRUNCATE'),"
            " has_table_privilege('integration_app','job_request_keys','UPDATE,DELETE,TRUNCATE');"
        ) == "t|f|f"
        job_id = submit(stack, "wrong schema")
        stack.verified_admin_write("UPDATE public.alembic_version SET version_num = '8d931afb0c42';")
        guest(stack, f"""
            import subprocess
            import sys
            from sqlalchemy import text
            from sqlalchemy.exc import DBAPIError
            from cloud_native_operations_platform.database import engine
            from cloud_native_operations_platform.config import settings
            from cloud_native_operations_platform.sqs_transport import Broker, DispatchMessage

            with engine.connect() as sql:
                try:
                    sql.execute(text("CREATE TABLE public.denied_probe (id int)"))
                except DBAPIError as error:
                    assert error.orig.sqlstate == "42501"
                else:
                    raise AssertionError("Runtime executed DDL.")
            def reject(action):
                result = subprocess.run(
                    [sys.executable, "-m", "cloud_native_operations_platform.sqs_transport", action, "--once"],
                    capture_output=True, text=True, timeout=8,
                )
                assert result.returncode == 1 and "configuration_rejected" in result.stdout
                assert not result.stderr
            with engine.connect() as sql:
                row = sql.execute(text("SELECT event_id, generation FROM public.job_outbox WHERE job_id={job_id}")).one()
            broker = Broker(settings.sqs_run_id)
            reject("relay")
            assert broker.depths() == (0, 0, 0)
            broker.send(DispatchMessage(row.event_id, {job_id}, row.generation))
            reject("consume")
            assert broker.depths() == (1, 0, 0)
            broker.close()
        """)
        assert stack.postgres(f"SELECT status, attempt_count FROM jobs WHERE id={job_id};") == "pending|0"
        stack.verified_admin_write("UPDATE public.alembic_version SET version_num = 'c9a70f16b842';")
        stack.start_service("relay")
        stack.start_service("sqs-worker")
        wait_for_job(stack, job_id)
        stack.redacted_logs()
        print("Runtime DDL was denied, both services rejected the wrong revision, and dispatch resumed.")


def test_disposable_archive_and_sqs_replay(release_args):
    with local_stack(release_args, sqs=True) as source:
        source.start()
        ready(source)
        acceptance = guest(source, 'print(submit("backed up outcome", "restore-key", raw=True).decode())')
        completed = json.loads(acceptance)["id"]
        source.start_service("relay")
        source.start_service("sqs-worker")
        wait_for_job(source, completed)
        source.stop_service("sqs-worker")
        source.stop_service("relay")
        pending = submit(source, "backed up pending")
        parked = submit(source, "backed up parked")
        source.verified_admin_write(f"UPDATE public.job_outbox SET state='parked', send_attempts=8 WHERE job_id={parked};")
        snapshot = fingerprint(source)
        started = monotonic()
        archive = archive_command(source, ["pg_dump", "--format=custom", "--no-privileges",
                                           "-U", "disposable_test", "-d", "operations_test"])
        dump_time = monotonic() - started
        assert 0 < len(archive) <= 16 * 1024**2
        after = submit(source, "after backup")
        source_id = source.system_id
        assert after > parked

    started = monotonic()
    with local_stack(release_args, sqs=True) as restored:
        restored.prepare()
        assert restored.system_id != source_id
        assert restored.postgres("SELECT to_regclass('public.jobs') IS NULL;") == "t"
        archive_command(restored, [
            "pg_restore", "--single-transaction", "--exit-on-error", "--no-owner", "--no-privileges",
            "--role=integration_migrator", "-U", "disposable_test", "-d", "operations_test",
        ], archive)
        assert fingerprint(restored) == snapshot
        assert restored.postgres(f"SELECT count(*) FROM public.jobs WHERE id={after};") == "0"
        restored.verified_admin_write(
            "GRANT SELECT, INSERT, UPDATE ON public.jobs, public.job_outbox TO integration_app;"
            "GRANT SELECT ON public.alembic_version TO integration_app;"
            "GRANT USAGE ON SEQUENCE public.jobs_id_seq TO integration_app;"
            "GRANT SELECT, INSERT ON public.job_request_keys, public.job_history TO integration_app;"
        )
        restored.start_runtime()
        ready(restored)
        restore_time = monotonic() - started
        assert restore_time < 120
        assert guest(restored, 'print(submit("backed up outcome", "restore-key", raw=True).decode())') == acceptance
        assert json.loads(guest(restored, f'print(json.dumps(get("/jobs/{completed}/history")))'))["events"][-1][
            "event_type"
        ] == "succeeded"
        new_id = submit(restored, "after restore")
        assert new_id == parked + 1
        guest(restored, f"""
            from sqlalchemy import text
            from sqlalchemy.orm import sessionmaker
            from cloud_native_operations_platform.database import engine
            from cloud_native_operations_platform.outbox import Outbox
            with engine.connect() as sql:
                event_id = sql.execute(text("SELECT event_id FROM public.job_outbox WHERE job_id={parked}")).scalar_one()
            assert Outbox(sessionmaker(engine)).rearm(event_id)
        """)
        resumed = monotonic()
        restored.start_service("relay")
        restored.start_service("sqs-worker")
        for job_id in (pending, parked, new_id):
            wait_for_job(restored, job_id)
        assert restored.postgres(
            "SELECT count(*), count(*) FILTER (WHERE status='succeeded' AND attempt_count=1 AND result IS NOT NULL)"
            " FROM public.jobs;"
        ) == "4|4"
        assert restored.postgres(
            "SELECT string_agg(event_type, ',' ORDER BY event_id) FROM public.job_history"
            f" WHERE job_id={parked};"
        ) == "accepted,dispatch_rearmed,claimed,succeeded"
        restored.redacted_logs()
        print(json.dumps({"archive_bytes": len(archive), "dump_seconds": round(dump_time, 2),
                          "restore_to_ready_seconds": round(restore_time, 2),
                          "replay_to_outcomes_seconds": round(monotonic() - resumed, 2)}))


def prometheus(stack, expression):
    result = guest(stack, f"""
        from urllib.parse import urlencode
        with urlopen("http://collector:9090/api/v1/query?" + urlencode({{"query": {expression!r}}}),
                     timeout=3) as response:
            print(json.dumps([float(row["value"][1]) for row in json.load(response)["data"]["result"]]))
    """)
    return json.loads(result)


def test_live_sqs_alerts_and_stalled_poll(release_args):
    with local_stack(release_args, sqs=True, monitoring=True) as stack:
        stack.start()
        api = ready(stack)
        relay = stack.start_service("relay")
        workers = start_workers(stack, "sqs-worker", 2)
        collector = stack.service("collector", started=True)
        validate_limits(stack, {
            "api": [api], "sqs-worker": workers, "relay": [relay], "collector": [collector],
            **{name: [stack.service(name, started=True)] for name in ("db", "sqs", "queue-metrics")},
        })
        stack.docker("exec", collector["id"], "/bin/promtool", "check", "config",
                     "/etc/operations-monitoring/prometheus.sqs.yml", timeout=10)
        stack.docker("exec", "--env", "TMPDIR=/prometheus", collector["id"], "/bin/promtool", "test", "rules",
                     "/etc/operations-monitoring/sqs-alerts.test.yml", timeout=15)
        for selector in ('sum(up{job="worker"})', 'count(operations_sqs_sample_available{source="outbox"})'):
            expected = [2] if "worker" in selector else [1]
            await_value(lambda: prometheus(stack, selector) == expected, 35, "Expected private scrape targets missing.")
        wait_for_job(stack, submit(stack, "two workers"))
        await_value(
            lambda: prometheus(stack, 'sum(operations_sqs_events_total{job="relay",event="published"})') == [1],
            35, "Relay process counters were not scraped.",
        )
        stack.stop_service("relay")
        stalled = submit(stack, "stalled dispatch")
        parked = submit(stack, "parked dispatch")
        stack.verified_admin_write(
            "UPDATE public.job_outbox SET next_attempt_at=clock_timestamp()-interval '3 minutes'"
            f" WHERE job_id={stalled}; UPDATE public.job_outbox SET state='parked', send_attempts=8 WHERE job_id={parked};"
        )
        guest(stack, """
            from cloud_native_operations_platform.config import settings
            from cloud_native_operations_platform.sqs_transport import Broker
            broker = Broker(settings.sqs_run_id)
            broker.actions.send_message(QueueUrl=broker.dead_letter, MessageBody="synthetic-alert-canary")
            broker.close()
        """)
        started = monotonic()
        faults = 'ALERTS{alertname=~"SqsDispatchStalled|SqsOutboxParked|SqsDeadLetterNonempty",alertstate="firing"}'
        await_value(lambda: sorted(prometheus(stack, faults)) == [1, 1, 1], 100, "SQS backlog alerts did not fire.")
        fired = monotonic() - started
        stack.verified_admin_write(
            f"UPDATE public.job_outbox SET state='ready', send_attempts=0 WHERE job_id={parked};"
        )
        guest(stack, """
            from cloud_native_operations_platform.config import settings
            from cloud_native_operations_platform.sqs_transport import Broker
            broker = Broker(settings.sqs_run_id)
            message, = broker.actions.receive_message(QueueUrl=broker.dead_letter, WaitTimeSeconds=1)["Messages"]
            broker.actions.delete_message(QueueUrl=broker.dead_letter, ReceiptHandle=message["ReceiptHandle"])
            broker.close()
        """)
        started = monotonic()
        stack.start_service("relay")
        wait_for_job(stack, stalled)
        wait_for_job(stack, parked)
        await_value(lambda: not prometheus(stack, faults), 45, "SQS backlog alerts did not clear.")
        cleared = monotonic() - started
        broker = stack.service("sqs", started=True)
        stack.docker("container", "pause", broker["id"], timeout=5)
        try:
            started = monotonic()
            stack.docker("container", "stop", "--timeout", "35", workers[0]["id"], timeout=39)
            stopped = monotonic() - started
            assert stopped < 35 and stack.owned("container", workers[0]["id"])["state"]["ExitCode"] == 0
            unavailable = 'ALERTS{alertname="SqsTelemetryUnavailable",alertstate="firing"}'
            await_value(lambda: prometheus(stack, unavailable) == [1], 65, "The broker outage alert did not fire.")
            assert prometheus(stack, 'operations_sqs_sample_available{source="broker"}') == [0]
            assert prometheus(stack, 'operations_sqs_messages{queue="source"}') == []
            outstanding = submit(stack, "broker paused")
        finally:
            stack.owned("container", broker["id"])
            stack.docker("container", "unpause", broker["id"], timeout=5)
        started = monotonic()
        # A receive interrupted during the pause can leave a delivery invisible for 60 seconds.
        try:
            wait_for_job(stack, outstanding, timeout=80)
        except StackError:
            state = stack.postgres(
                "SELECT j.status, j.attempt_count, e.state, e.send_attempts FROM public.jobs j"
                " JOIN public.job_outbox e ON e.job_id=j.id AND e.generation=j.dispatch_generation"
                f" WHERE j.id={outstanding};"
            )
            raise StackError(f"SQS recovery exceeded the test deadline. Job and dispatch state: {state}.") from None
        broker_recovery = monotonic() - started
        assert stack.postgres(
            "SELECT string_agg(event_type, ',' ORDER BY event_id) FROM public.job_history"
            f" WHERE job_id={outstanding};"
        ) == "accepted,claimed,succeeded"
        await_value(lambda: not prometheus(stack, unavailable), 45, "Recovered broker alert did not clear.")
        stack.stop_service("queue-metrics")
        wait_for_job(stack, submit(stack, "metrics stopped"))
        stack.start_service("queue-metrics")
        stack.stop_service("db")
        guest(stack, """
            from urllib.error import HTTPError
            try:
                get("/ready")
            except HTTPError as error:
                assert error.code == 503
            else:
                raise AssertionError("API accepted readiness during database outage.")
        """)
        started = monotonic()
        stack.restart_database()
        ready(stack)
        db_recovery = monotonic() - started
        wait_for_job(stack, submit(stack, "database restarted"))
        assert "synthetic-alert-canary" not in stack.redacted_logs()
        print(json.dumps({"backlog_alert_seconds": round(fired, 2), "backlog_clear_seconds": round(cleared, 2),
                          "stalled_poll_shutdown_seconds": round(stopped, 2),
                          "broker_recovery_to_outcome_seconds": round(broker_recovery, 2),
                          "database_restart_to_ready_seconds": round(db_recovery, 2)}))
