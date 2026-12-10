"""Entry points for the temporary ECS task definitions."""

import json
import os
import re
import signal
import sys
from contextlib import contextmanager
from pathlib import Path
from time import monotonic, sleep
from urllib.error import URLError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener
from uuid import UUID

from sqlalchemy.engine import URL

from cloud_native_operations_platform.managed_sqs import REGIONS


DATABASE = "operations_demo"
RDS_CA = Path("/etc/ssl/certs/operations-rds-ca.pem")
DB_USERS = {
    "bootstrap": "demo_admin",
    "migrate": "demo_migrator",
    "gate": "demo_api",
    "api": "demo_api",
    "worker": "demo_worker",
    "broker-gate": "demo_relay",
    "relay": "demo_relay",
    "consume": "demo_consumer",
}
OPERATIONS = {"sqs-status", "rearm", "transfer"}
BROKER = {"broker-gate", "relay", "consume"}
API_URL = "http://127.0.0.1:8000"


class DemoFailure(RuntimeError):
    pass


def database_url(command, env):
    region = env.get("DEMO_DB_REGION")
    host = env.get("DEMO_DB_HOST", "")
    username = env.get("DEMO_DB_USER")
    password = env.get("DEMO_DB_PASSWORD")
    if (
        region not in REGIONS
        or not re.fullmatch(rf"[a-z0-9-]+\.[a-z0-9]+\.{re.escape(region)}\.rds\.amazonaws\.com", host)
        or env.get("DEMO_DB_NAME") != DATABASE
        or username != DB_USERS[command]
        or not password
        or not RDS_CA.is_file()
        or "DATABASE_URL" in env
        or env.get("REQUIRE_DISPOSABLE_DB") not in {None, "false"}
        or "EXPECTED_DB_SYSTEM_ID" in env
    ):
        raise DemoFailure("Invalid demo database configuration.")
    return URL.create(
        "postgresql+psycopg", username=username, password=password, host=host, port=5432, database=DATABASE,
        query={
            "sslmode": "verify-full",
            "sslrootcert": str(RDS_CA),
            "connect_timeout": "3",
            "tcp_user_timeout": "3000",
            "options": "-c statement_timeout=10000ms -c lock_timeout=1000ms",
        },
    )


def verify_database(connection, command):
    from sqlalchemy import text

    identity = connection.execute(text(
        "SELECT current_database(), current_user, ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()"
    )).one()
    if tuple(identity) != (DATABASE, DB_USERS[command], True):
        raise DemoFailure("Database identity or TLS did not match the demo configuration.")


def bootstrap_roles(connection, env):
    from psycopg import sql

    database = sql.Identifier(DATABASE)
    migrator = sql.Identifier(DB_USERS["migrate"])
    driver = connection.connection.driver_connection

    def execute(statement):
        connection.exec_driver_sql(statement.as_string())

    execute(sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(database))
    execute(sql.SQL("REVOKE CREATE ON SCHEMA public FROM PUBLIC"))
    roles = ("migrate", "api", "worker")
    if env.get("DEMO_SQS_ENABLED") == "true":
        roles += ("relay", "consume")
    for role in roles:
        name = DB_USERS[role]
        secret = env.get(f"DEMO_{role.upper()}_PASSWORD")
        if not secret:
            raise DemoFailure("A role password is missing.")
        verifier = driver.pgconn.encrypt_password(
            secret.encode(), name.encode(), b"scram-sha-256",
        ).decode()
        identifier = sql.Identifier(name)
        execute(sql.SQL(
            "CREATE ROLE {} WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION "
            "NOBYPASSRLS PASSWORD {}"
        ).format(identifier, sql.Literal(verifier)))
        execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(database, identifier))
        execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(identifier))
    execute(sql.SQL("GRANT CREATE ON SCHEMA public TO {}").format(migrator))


def grant_application_access(connection, *, managed=False):
    connection.exec_driver_sql("GRANT SELECT, INSERT ON public.jobs TO demo_api")
    connection.exec_driver_sql("GRANT USAGE ON SEQUENCE public.jobs_id_seq TO demo_api")
    connection.exec_driver_sql("GRANT SELECT ON public.alembic_version TO demo_api")
    connection.exec_driver_sql("GRANT SELECT, UPDATE ON public.jobs TO demo_worker")
    connection.exec_driver_sql("GRANT SELECT, INSERT ON public.job_request_keys, public.job_history TO demo_api")
    connection.exec_driver_sql("GRANT INSERT ON public.job_history TO demo_worker")
    if managed:
        connection.exec_driver_sql("GRANT INSERT ON public.job_outbox TO demo_api")
        connection.exec_driver_sql("GRANT SELECT ON public.alembic_version TO demo_relay")
        connection.exec_driver_sql(
            "GRANT SELECT (id, dispatch_generation, queue_transport, status, run_after, traceparent) ON public.jobs TO demo_relay"
        )
        connection.exec_driver_sql("GRANT SELECT, UPDATE ON public.job_outbox TO demo_relay")
        connection.exec_driver_sql("GRANT SELECT ON public.alembic_version TO demo_consumer")
        connection.exec_driver_sql("GRANT SELECT, UPDATE ON public.jobs TO demo_consumer")
        connection.exec_driver_sql("GRANT SELECT, INSERT ON public.job_outbox TO demo_consumer")
        connection.exec_driver_sql("GRANT INSERT ON public.job_history TO demo_consumer")


def alembic_schema():
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    config = Config("alembic.ini")
    heads = ScriptDirectory.from_config(config).get_heads()
    expected = os.environ.get("DEMO_SCHEMA_HEAD")
    if not expected or heads != [expected]:
        raise DemoFailure("The image migration head does not match the release.")
    return config, expected


def verify_schema(connection, expected):
    revisions = connection.exec_driver_sql("SELECT version_num FROM public.alembic_version").scalars().all()
    if revisions != [expected]:
        raise DemoFailure("The database migration head does not match the release.")


def runtime_database(url, command, expected):
    from sqlalchemy import create_engine, event
    from sqlalchemy.engine import Connection

    engine = create_engine(url, pool_size=1, max_overflow=0, pool_timeout=3, hide_parameters=True)

    @event.listens_for(engine, "engine_connect")
    def verify(connection: Connection):
        try:
            verify_database(connection, command)
            verify_schema(connection, expected)
            # Identity queries open an implicit transaction. Release it before application work.
            connection.rollback()
        except BaseException:
            connection.close()
            raise

    return engine


def setup_database(command, url):
    from sqlalchemy import create_engine
    from sqlalchemy.pool import NullPool

    engine = create_engine(url, poolclass=NullPool, hide_parameters=True)
    try:
        if command == "bootstrap":
            with engine.begin() as connection:
                verify_database(connection, command)
                bootstrap_roles(connection, os.environ)
            return None
        config, expected = alembic_schema()
        if command == "migrate":
            from alembic import command as alembic_command

            # Give Alembic an explicit connection so schema changes and grants commit together.
            with engine.begin() as connection:
                verify_database(connection, command)
                config.attributes["connection"] = connection
                alembic_command.upgrade(config, "head")
                verify_schema(connection, expected)
                grant_application_access(connection, managed=os.environ.get("DEMO_SQS_ENABLED") == "true")
        with engine.connect() as connection:
            verify_database(connection, command)
            verify_schema(connection, expected)
        return expected
    finally:
        engine.dispose()


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def request_json(opener, path, body=None, *, status=200):
    request = Request(API_URL + path, data=None if body is None else json.dumps(body).encode(),
                      headers={} if body is None else {"Content-Type": "application/json"})
    with opener.open(request, timeout=2) as response:
        if response.status != status:
            raise DemoFailure("Unexpected HTTP status.")
        data = response.read(32_769)
    if len(data) > 32_768:
        raise DemoFailure("Unexpected HTTP response size.")
    result = json.loads(data)
    if not isinstance(result, dict):
        raise DemoFailure("Unexpected HTTP response.")
    return result


def smoke_check(opener):
    deadline = monotonic() + 70
    while monotonic() < deadline:
        try:
            if request_json(opener, "/ready") == {"status": "ready"}:
                break
        except (URLError, OSError):
            pass
        sleep(0.5)
    else:
        raise DemoFailure("The API did not become ready.")

    payload = {"demo": "ecs-fargate"}
    # A lost response can hide a successful POST, so never retry the write.
    job = request_json(opener, "/jobs", {"payload": payload}, status=201)
    job_id = job.get("id")
    if type(job_id) is not int or job_id <= 0 or job.get("payload") != payload:
        raise DemoFailure("The job was not accepted.")
    while monotonic() < deadline:
        try:
            job = request_json(opener, f"/jobs/{job_id}")
        except (URLError, OSError):
            sleep(0.5)
            continue
        if job.get("id") != job_id or job.get("payload") != payload or job.get("status") == "failed":
            raise DemoFailure("The job did not complete successfully.")
        if job.get("status") == "succeeded":
            return
        sleep(0.5)
    raise DemoFailure("The worker did not finish within the smoke deadline.")


@contextmanager
def time_limit(seconds):
    def expire(_signal, _frame):
        raise DemoFailure("The operation exceeded its time limit.")

    previous = signal.signal(signal.SIGALRM, expire)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def operator_action(command, argument, url):
    from sqlalchemy.orm import sessionmaker
    from cloud_native_operations_platform.outbox import Outbox

    _, expected = alembic_schema()
    engine = runtime_database(url, "migrate", expected)
    try:
        store = Outbox(sessionmaker(engine))
        if command == "sqs-status":
            print(json.dumps(store.report()))
        else:
            changed = store.rearm(argument) if command == "rearm" else store.transfer_to_postgres(argument)
            if not changed:
                raise DemoFailure("No eligible record matched.")
    finally:
        engine.dispose()


def broker_task(command, url):
    from cloud_native_operations_platform.config import settings
    from cloud_native_operations_platform.sqs_transport import managed_run

    _, expected = alembic_schema()
    engine = runtime_database(url, command, expected)
    try:
        with time_limit(330):
            with engine.connect():
                pass
            if managed_run(command, engine, settings):
                raise DemoFailure("Managed broker stopped with a configuration error.")
    finally:
        engine.dispose()


def main(command, argument=None):
    if command in {"smoke", "health"}:
        opener = build_opener(ProxyHandler({}), NoRedirect())
        with time_limit(75 if command == "smoke" else 2):
            if command == "smoke":
                smoke_check(opener)
            elif request_json(opener, "/health") != {"status": "ok"}:
                raise DemoFailure("The API process is unhealthy.")
        return None

    from cloud_native_operations_platform.managed_sqs import ecs_environment

    managed = os.environ.get("DEMO_SQS_ENABLED", "false")
    if managed not in {"true", "false"}:
        raise DemoFailure("Invalid demo mode.")
    transport = os.environ.get("JOB_QUEUE_TRANSPORT", "postgres")
    if command in BROKER | OPERATIONS and managed != "true":
        raise DemoFailure("Managed SQS is disabled.")
    if managed == "true":
        if command == "worker" or ((command in BROKER | {"api"}) != (transport == "sqs-aws")):
            raise DemoFailure("Invalid managed task transport.")
        if transport == "sqs-aws" and os.environ.get("SQS_AWS_REGION") != os.environ.get("DEMO_DB_REGION"):
            raise DemoFailure("Managed queue and database must use the release region.")
        ecs_environment(os.environ, os.environ.get("DEMO_DB_REGION"), task_role=command in BROKER)
    elif transport != "postgres":
        raise DemoFailure("Invalid default task transport.")
    url = database_url("migrate" if command in OPERATIONS else command, os.environ)
    os.environ["DATABASE_URL"] = url.render_as_string(hide_password=False)
    os.environ.pop("DEMO_DB_PASSWORD")
    os.environ.pop("METRICS_PORT", None)
    if command in OPERATIONS:
        with time_limit(15):
            return operator_action(command, argument, url)
    if command in {"relay", "consume"}:
        return broker_task(command, url)
    if command in {"api", "worker"}:
        argv = (
            ["uvicorn", "cloud_native_operations_platform.main:app", "--host", "127.0.0.1",
             "--port", "8000", "--no-access-log", "--timeout-graceful-shutdown", "10"]
            if command == "api" else ["cloud_native_operations_platform.worker"]
        )
        os.execv(sys.executable, [sys.executable, "-m", *argv])
    with time_limit(60):
        return setup_database(command, url)


def cli(argv):
    if (not argv or argv[0] not in {*DB_USERS, *OPERATIONS, "smoke", "health"}
            or len(argv) != (2 if argv[0] in {"rearm", "transfer"} else 1)):
        print("Invalid demo command.", file=sys.stderr)
        return 2
    command = argv[0]
    try:
        argument = None
        if command == "rearm":
            argument = UUID(argv[1])
        elif command == "transfer":
            argument = int(argv[1])
            if not 0 < argument <= 2**31 - 1:
                raise DemoFailure("Invalid job identifier.")
        revision = main(command) if argument is None else main(command, argument)
    except Exception:
        print(json.dumps({"event": "demo_failed", "step": command}), file=sys.stderr)
        return 1
    if command != "health":
        event = {"event": "demo_completed", "step": command}
        if revision is not None:
            event["schema_revision"] = revision
        print(json.dumps(event))
    return 0


if __name__ == "__main__":
    raise SystemExit(cli(sys.argv[1:]))
