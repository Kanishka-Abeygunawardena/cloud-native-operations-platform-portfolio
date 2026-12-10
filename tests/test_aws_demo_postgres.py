"""Run via the ownership-verified disposable PostgreSQL runner."""

import asyncio
import secrets
from contextlib import ExitStack, chdir
from importlib import import_module

import httpx
import psycopg
import pytest
from psycopg import sql
from sqlalchemy import create_engine, insert, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import NullPool

from cloud_native_operations_platform import aws_demo
from scripts.test_disposable_postgres import DATABASE, ROLE, guarded_engine, tls_files


HEAD = "c9a70f16b842"


def test_demo_bootstrap_scram_migration_and_role_permissions(disposable_server, monkeypatch, tmp_path):
    server = disposable_server
    admin = "demo_admin"
    runtime_roles = ("migrate", "api", "worker", "relay", "consume")
    passwords = {role: secrets.token_hex(24) for role in ("bootstrap", *runtime_roles)}
    urls = {role: server.tls_url(aws_demo.DB_USERS[role], password) for role, password in passwords.items()}

    with ExitStack() as resources:
        def verified_engine(url, **kwargs):
            assert url in urls.values() or url == server.tls_url(ROLE, server.password)
            engine = create_engine(url, **kwargs)
            resources.callback(engine.dispose)
            resources.enter_context(guarded_engine(engine, server, tls_url=url))
            return engine

        owner = verified_engine(server.tls_url(ROLE, server.password), poolclass=NullPool, hide_parameters=True)
        with owner.begin() as connection:
            driver = connection.connection.driver_connection
            verifier = driver.pgconn.encrypt_password(
                passwords["bootstrap"].encode(), admin.encode(), b"scram-sha-256",
            ).decode()
            connection.exec_driver_sql(sql.SQL(
                "CREATE ROLE {} LOGIN NOSUPERUSER CREATEROLE PASSWORD {}"
            ).format(sql.Identifier(admin), sql.Literal(verifier)).as_string())
            connection.exec_driver_sql(f"ALTER DATABASE {DATABASE} OWNER TO {admin}")
            connection.exec_driver_sql(f"GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO {admin}")
            assert connection.exec_driver_sql(
                "SELECT type, auth_method FROM pg_hba_file_rules WHERE starts_with(type, 'host')"
            ).all() == [("hostssl", "scram-sha-256")]

        # Inject only the owned fixture connection. Production URL checks stay unchanged.
        monkeypatch.setattr(aws_demo, "DATABASE", DATABASE)
        monkeypatch.setenv("DEMO_SCHEMA_HEAD", HEAD)
        monkeypatch.setenv("DEMO_SQS_ENABLED", "true")
        monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://127.0.0.1:1/unused")
        monkeypatch.setenv("REQUIRE_DISPOSABLE_DB", "false")
        monkeypatch.delenv("EXPECTED_DB_SYSTEM_ID", raising=False)
        for role in runtime_roles:
            monkeypatch.setenv(f"DEMO_{role.upper()}_PASSWORD", passwords[role])
        # Load the application's unused default engine without reading the repository's .env.
        with chdir(tmp_path):
            import_module("cloud_native_operations_platform.database")
        monkeypatch.setattr("sqlalchemy.create_engine", verified_engine)

        assert aws_demo.setup_database("bootstrap", urls["bootstrap"]) is None
        with owner.begin() as connection:
            info = connection.exec_driver_sql(
                "SELECT rolname, starts_with(rolpassword, 'SCRAM-SHA-256$') AS scram, "
                "rolcanlogin AND NOT (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls) "
                "AS restricted FROM pg_authid WHERE rolname IN "
                "('demo_migrator', 'demo_api', 'demo_worker', 'demo_relay', 'demo_consumer') "
                "ORDER BY rolname"
            ).all()
            assert info == [(role, True, True) for role in sorted(aws_demo.DB_USERS[role] for role in runtime_roles)]
            # Only the disposable fixture needs permission to check the cluster system identifier.
            connection.exec_driver_sql(
                "GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() "
                "TO demo_migrator, demo_api, demo_worker, demo_relay, demo_consumer"
            )

        # Fail during the migration transaction and verify the schema was not left partly applied.
        def fail_grants(_connection, *, managed):
            assert managed
            raise aws_demo.DemoFailure("Injected grant failure.")

        with monkeypatch.context() as failure:
            failure.setattr(aws_demo, "grant_application_access", fail_grants)
            with pytest.raises(aws_demo.DemoFailure, match="Injected grant failure"):
                aws_demo.setup_database("migrate", urls["migrate"])
        with owner.connect() as connection:
            assert connection.exec_driver_sql(
                "SELECT to_regclass('public.jobs'), to_regclass('public.alembic_version')"
            ).one() == (None, None)
        with pytest.raises(DBAPIError) as blocked:
            aws_demo.setup_database("gate", urls["api"])
        assert blocked.value.orig.sqlstate == "42P01"

        assert aws_demo.setup_database("migrate", urls["migrate"]) == HEAD
        assert aws_demo.setup_database("gate", urls["api"]) == HEAD

        from cloud_native_operations_platform.job_queue import JobQueue, jobs

        api = verified_engine(urls["api"], poolclass=NullPool, hide_parameters=True)
        worker = verified_engine(urls["worker"], poolclass=NullPool, hide_parameters=True)
        with api.begin() as connection:
            job_id = connection.scalar(insert(jobs).values(payload={"checked": True}).returning(jobs.c.id))
        queue = JobQueue(sessionmaker(bind=worker))
        claim = queue.claim()
        assert claim is not None
        assert (claim.job_id, claim.payload) == (job_id, {"checked": True})
        assert queue.succeed(claim, {"completed": True})
        with api.connect() as connection:
            assert connection.execute(select(jobs.c.status, jobs.c.result).where(jobs.c.id == job_id)).one() == (
                "succeeded", {"completed": True},
            )
            assert connection.execute(text(
                "SELECT event_type FROM public.job_history WHERE job_id=:id ORDER BY event_id"
            ), {"id": job_id}).scalars().all() == ["claimed", "succeeded"]

        for engine, statement in (
            (api, "CREATE TABLE public.forbidden (id integer)"),
            (api, "UPDATE public.jobs SET status = 'pending'"),
            (api, "DELETE FROM public.jobs"),
            (worker, "CREATE TABLE public.forbidden (id integer)"),
            (worker, "INSERT INTO public.jobs DEFAULT VALUES"),
            (worker, "DELETE FROM public.jobs"),
            (worker, "SELECT version_num FROM public.alembic_version"),
            (worker, "SELECT event_type FROM public.job_history"),
            (worker, "SELECT key_digest FROM public.job_request_keys"),
            (api, "UPDATE public.job_history SET reason=NULL WHERE false"),
            (api, "DELETE FROM public.job_history WHERE false"),
            (api, "UPDATE public.job_request_keys SET accepted_updated_at=now() WHERE false"),
            (api, "DELETE FROM public.job_request_keys WHERE false"),
            (worker, "DELETE FROM public.job_history WHERE false"),
        ):
            with pytest.raises(DBAPIError) as denied, engine.begin() as connection:
                connection.exec_driver_sql(statement)
            assert denied.value.orig.sqlstate == "42501"

        # Failed verification or authentication cannot fall back to a successful connection.
        endpoint = {
            "host": urls["api"].host,
            "hostaddr": urls["api"].query["hostaddr"],
            "port": urls["api"].port,
            "dbname": DATABASE,
            "user": urls["api"].username,
            "password": passwords["api"],
            "sslmode": "verify-full",
            "sslrootcert": str(server.tls_certificate),
            "connect_timeout": 5,
        }
        wrong_ca, _ = resources.enter_context(tls_files("aws-demo"))
        for override, message in (
            ({"host": "wrong.invalid"}, "does not match host name"),
            ({"sslrootcert": str(wrong_ca)}, "certificate verify failed"),
            ({"password": secrets.token_hex(24)}, "password authentication failed"),
            ({"sslmode": "disable"}, "no encryption"),
        ):
            server.verify_resources()
            with pytest.raises(psycopg.OperationalError, match=message), psycopg.connect(**(endpoint | override)):
                pytest.fail("An invalid PostgreSQL connection was accepted.")

        verify_managed_path(urls, api, owner, monkeypatch)


def verify_managed_path(urls, api, owner, monkeypatch):
    from cloud_native_operations_platform.config import Settings
    from cloud_native_operations_platform.job_queue import JobQueue, jobs
    from cloud_native_operations_platform.models import OutboxEvent
    from cloud_native_operations_platform.outbox import Outbox

    api_module = import_module("cloud_native_operations_platform.main")
    account = "000000000000"
    source = f"https://sqs.us-east-1.amazonaws.com/{account}/ops-demo-review-jobs"
    monkeypatch.setattr(api_module, "settings", Settings(
        _env_file=None, database_url="postgresql+psycopg://127.0.0.1:1/unused",
        job_queue_transport="sqs-aws", sqs_aws_region="us-east-1", sqs_aws_account_id=account,
        sqs_aws_run_id="review", sqs_aws_source_url=source, sqs_aws_dlq_url=f"{source}-dlq",
    ))

    def request_session():
        with sessionmaker(api)() as session:
            yield session

    def request(method, path, **kwargs):
        async def send():
            transport = httpx.ASGITransport(app=api_module.app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                return await client.request(method, path, **kwargs)
        return asyncio.run(send())

    monkeypatch.setitem(api_module.app.dependency_overrides, api_module.get_db, request_session)
    with ExitStack() as resources:
        relay = aws_demo.runtime_database(urls["relay"], "relay", HEAD)
        consumer = aws_demo.runtime_database(urls["consume"], "consume", HEAD)
        for engine in (relay, consumer):
            resources.callback(engine.dispose)
        assert aws_demo.setup_database("broker-gate", urls["relay"]) == HEAD
        payload = {"payload": {"verified": True}}
        headers = {"Idempotency-Key": "synthetic-managed-duplicate"}
        accepted = request("POST", "/jobs", json=payload, headers=headers)
        assert accepted.status_code == 201
        job_id = accepted.json()["id"]
        outbox = Outbox(sessionmaker(relay))
        queue = JobQueue(sessionmaker(consumer))
        first = outbox.reserve()
        assert first.message.job_id == job_id
        assert outbox.finish(first, sent=True) == "sent"
        claim = queue.claim_event(first.message)
        assert claim.job_id == job_id
        assert request("POST", "/jobs", json=payload, headers=headers).json() == accepted.json()
        with owner.begin() as connection:
            connection.exec_driver_sql("UPDATE public.jobs SET lease_expires_at=clock_timestamp() WHERE id=%s", (job_id,))
        assert [recovered.job_id for recovered in queue.recover_expired(transport="sqs")] == [job_id]
        assert not queue.succeed(claim, {"stale": True})
        with owner.begin() as connection:
            connection.exec_driver_sql("UPDATE public.jobs SET run_after=clock_timestamp() WHERE id=%s", (job_id,))
            connection.exec_driver_sql(
                "UPDATE public.job_outbox SET next_attempt_at=clock_timestamp() WHERE job_id=%s AND generation=2",
                (job_id,),
            )
        retry = outbox.reserve()
        assert retry.message.generation == 2
        assert outbox.finish(retry, sent=True) == "sent"
        assert queue.claim_event(first.message) == "ack"
        assert queue.succeed(queue.claim_event(retry.message), {"verified": True})
        assert queue.claim_event(retry.message) == "ack"
        assert request("GET", f"/jobs/{job_id}").json()["status"] == "succeeded"
        with owner.connect() as connection:
            assert connection.execute(select(OutboxEvent.generation).where(OutboxEvent.job_id == job_id)
                                      .order_by(OutboxEvent.generation)).scalars().all() == [1, 2]
            assert connection.execute(select(jobs.c.attempt_count).where(jobs.c.id == job_id)).scalar_one() == 2
            assert connection.exec_driver_sql(
                "SELECT event_type FROM public.job_history WHERE job_id=%s ORDER BY event_id", (job_id,),
            ).scalars().all() == ["accepted", "claimed", "lease_recovered", "claimed", "succeeded"]

        mismatched = aws_demo.runtime_database(urls["consume"], "consume", "incorrect")
        resources.callback(mismatched.dispose)
        with pytest.raises(aws_demo.DemoFailure, match="database migration head"), mismatched.connect():
            pytest.fail("An invalid schema revision was accepted.")

        for engine, statement in (
            (api, "SELECT event_id FROM public.job_outbox"),
            (api, "UPDATE public.job_outbox SET replays=1 WHERE false"),
            (relay, "UPDATE public.jobs SET lease_expires_at=NULL WHERE false"),
            (relay, "SELECT payload FROM public.jobs"),
            (relay, "INSERT INTO public.job_outbox DEFAULT VALUES"),
            (relay, "INSERT INTO public.job_history DEFAULT VALUES"),
            (consumer, "UPDATE public.job_outbox SET replays=1 WHERE false"),
            (consumer, "SELECT event_type FROM public.job_history"),
            (consumer, "SELECT key_digest FROM public.job_request_keys"),
            (consumer, "DELETE FROM public.job_history WHERE false"),
            (consumer, "CREATE TABLE public.forbidden(id int)"),
        ):
            with pytest.raises(DBAPIError) as denied, engine.begin() as connection:
                connection.exec_driver_sql(statement)
            assert denied.value.orig.sqlstate == "42501"
