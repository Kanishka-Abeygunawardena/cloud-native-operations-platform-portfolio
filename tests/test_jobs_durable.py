import asyncio
from datetime import datetime
from unittest.mock import Mock
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from scripts.test_disposable_postgres import (
    IDENTITY_SQL,
    DisposablePostgres,
    SafetyError,
    verified_port,
    verify_live_identity,
)


@pytest.mark.parametrize("host,port,requested_port", [
    ("0.0.0.0", "15432", None),
    ("127.0.0.1", "5432", None),
    ("127.0.0.1", "5433", 5432),
    ("127.0.0.1", "0", None),
])
def test_guard_rejects_unsafe_publication(host, port, requested_port):
    with pytest.raises(SafetyError):
        verified_port({"5432/tcp": [{"HostIp": host, "HostPort": port}]}, requested_port)


@pytest.mark.parametrize("identity", [
    ("operations", "disposable_test", 42, 18),
    ("operations_test", "another_user", 42, 18),
    ("operations_test", "disposable_test", 43, 18),
    ("operations_test", "disposable_test", 42, 17),
])
def test_guard_rejects_wrong_live_identity(identity):
    raw = Mock()
    cursor = raw.cursor.return_value = Mock()
    cursor.__enter__ = Mock(return_value=cursor)
    cursor.__exit__ = Mock(return_value=False)
    cursor.fetchone.return_value = identity
    with pytest.raises(SafetyError, match="did not match"):
        verify_live_identity(raw, system_id=42)
    cursor.execute.assert_called_once_with(IDENTITY_SQL)
    raw.commit.assert_not_called()


@pytest.mark.parametrize("kind", ["container", "network", "volume"])
def test_guard_rejects_unknown_resource(monkeypatch, kind):
    monkeypatch.setattr(
        "scripts.test_disposable_postgres.docker_command",
        Mock(side_effect=["local", "unix:///var/run/docker.sock"]),
    )
    server = DisposablePostgres(None)
    monkeypatch.setattr(server, "inspect", Mock(return_value={"id": "expected", "labels": {}}))
    with pytest.raises(SafetyError, match="ownership"):
        server.owned_metadata(kind, "expected")


def test_guard_rejects_remote_docker_context(monkeypatch):
    docker = Mock(side_effect=["remote", "ssh://docker.example.invalid"])
    monkeypatch.setattr("scripts.test_disposable_postgres.docker_command", docker)
    with pytest.raises(SafetyError, match="local Unix-socket"):
        DisposablePostgres(None)
    assert docker.call_count == 2


INSERT_JOB = text("INSERT INTO public.jobs (status, payload) VALUES ('pending', '{}') RETURNING id")
JOB_EXISTS = text("SELECT id FROM public.jobs WHERE id = :id")


def test_guard_rechecks_live_identity_before_sql(durable_engine, disposable_server, monkeypatch):
    with durable_engine.connect() as connection:
        count_jobs = text("SELECT count(*) FROM public.jobs")
        before = connection.scalar(count_jobs)
        with monkeypatch.context() as mismatch:
            mismatch.setattr(disposable_server, "system_id", disposable_server.system_id + 1)
            with pytest.raises(RuntimeError, match="did not match the owned disposable cluster"):
                connection.scalar(INSERT_JOB)
        assert connection.scalar(count_jobs) == before


def test_guard_rechecks_live_identity_before_commit(durable_engine, disposable_server, monkeypatch):
    with durable_engine.connect() as connection:
        transaction = connection.begin()
        job_id = connection.scalar(INSERT_JOB)
        assert connection.scalar(JOB_EXISTS, {"id": job_id}) == job_id
        with monkeypatch.context() as mismatch:
            mismatch.setattr(disposable_server, "system_id", disposable_server.system_id + 1)
            with pytest.raises(RuntimeError, match="did not match the owned disposable cluster"):
                transaction.commit()

    with durable_engine.connect() as observer:
        assert observer.scalar(JOB_EXISTS, {"id": job_id}) is None


@pytest.fixture
def request_api(durable_engine, monkeypatch, tmp_path):
    with monkeypatch.context() as config:
        config.chdir(tmp_path)
        config.setenv("DATABASE_URL", "postgresql+psycopg://127.0.0.1:1/unused")
        from cloud_native_operations_platform import database
        from cloud_native_operations_platform.main import app

    connections = []

    def get_disposable_session():
        with Session(durable_engine) as session:
            connection = session.connection()
            pid = connection.scalar(text("SELECT pg_catalog.pg_backend_pid()"))
            connections.append((connection, pid))
            yield session

    def reject_app_connection():
        pytest.fail("The API attempted to use its default database engine.")

    monkeypatch.setattr(database.engine, "connect", reject_app_connection)
    monkeypatch.setitem(app.dependency_overrides, database.get_db, get_disposable_session)

    def request(method, path, **kwargs):
        async def send():
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://testserver"
            ) as client:
                return await client.request(method, path, **kwargs)

        return asyncio.run(send())

    return request, connections


def test_api_commit_survives_writer_connection_close(request_api, durable_engine):
    request, connections = request_api
    payload = {"marker": uuid4().hex, "targets": ["one", "two"], "nested": {"count": 3}}
    response = request("POST", "/jobs", json={"payload": payload})
    assert response.status_code == 201
    job = response.json()
    assert job["id"] > 0
    writer_connection, writer_pid = connections[0]
    assert writer_connection.closed

    with durable_engine.connect() as reader:
        row = reader.execute(text(
            "SELECT pg_catalog.pg_backend_pid() AS pid, id, status, payload, created_at, updated_at "
            "FROM public.jobs WHERE id = :id"
        ), {"id": job["id"]}).mappings().one()
    assert row["pid"] != writer_pid
    assert row["id"] == job["id"]
    assert row["status"] == job["status"] == "pending"
    assert row["payload"] == job["payload"] == payload
    for field in ("created_at", "updated_at"):
        assert row[field] == datetime.fromisoformat(job[field])
        assert row[field].utcoffset() is not None

    fetched = request("GET", f"/jobs/{job['id']}")
    assert fetched.status_code == 200
    assert fetched.json() == job
    assert connections[1][0].closed
    assert connections[1][1] != writer_pid


def test_uncommitted_job_is_absent_after_rollback(durable_engine):
    from cloud_native_operations_platform.models import Job

    with Session(durable_engine) as session:
        temp_job = Job(payload={"rollback_marker": uuid4().hex})
        session.add(temp_job)
        session.flush()
        job_id = temp_job.id
        writer = session.connection()
        writer_pid = writer.scalar(text("SELECT pg_catalog.pg_backend_pid()"))
        assert writer.scalar(JOB_EXISTS, {"id": job_id}) == job_id
        session.rollback()
    assert writer.closed

    with durable_engine.connect() as reader:
        assert reader.scalar(text("SELECT pg_catalog.pg_backend_pid()")) != writer_pid
        assert reader.scalar(JOB_EXISTS, {"id": job_id}) is None
