from collections.abc import Iterator
from contextlib import suppress
from functools import lru_cache

from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import create_engine, event
from sqlalchemy.engine import Engine, make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from cloud_native_operations_platform.config import settings


class Base(DeclarativeBase):
    pass


class DatabaseIdentityError(RuntimeError):
    """The configured database cannot be used by the disposable stack."""


@lru_cache(maxsize=1)
def migration_heads() -> frozenset[str]:
    return frozenset(ScriptDirectory.from_config(Config("alembic.ini")).get_heads())


def create_database_engine(**options) -> Engine:
    try:
        url = make_url(settings.database_url.get_secret_value())
    except (ArgumentError, ValueError):
        raise DatabaseIdentityError("Database URL is invalid.") from None

    if settings.require_disposable_db:
        expected_target = ("db", 5432, "operations_test", settings.disposable_db_role)
        if (
            url.drivername != "postgresql+psycopg"
            or (url.host, url.port, url.database, url.username) != expected_target
            or not url.password
            or url.query
        ):
            raise DatabaseIdentityError("Disposable database URL must target the owned test service.")
        options.setdefault("pool_pre_ping", True)
        if "poolclass" not in options:
            options.setdefault("pool_timeout", 3)
        options.setdefault("connect_args", {
            "connect_timeout": 3,
            "options": "-c statement_timeout=3000ms -c lock_timeout=1000ms",
        })

    try:
        guarded = create_engine(url, hide_parameters=True, **options)
    except (ArgumentError, ValueError):
        raise DatabaseIdentityError("Database engine configuration is invalid.") from None

    if settings.require_disposable_db:
        expected = ("operations_test", settings.disposable_db_role, int(settings.expected_db_system_id))

        @event.listens_for(guarded, "connect")
        def verify_connection(raw, _record):
            try:
                was_autocommit = raw.autocommit
                raw.autocommit = True
                try:
                    with raw.cursor() as cursor:
                        cursor.execute(
                            "SELECT pg_catalog.current_database(), current_user, system_identifier "
                            "FROM pg_catalog.pg_control_system()"
                        )
                        matches = cursor.fetchone() == expected
                finally:
                    # The probe ran outside a transaction. Alembic can begin and commit its own.
                    raw.autocommit = was_autocommit
            except Exception:
                matches = False
            if not matches:
                with suppress(Exception):
                    raw.close()
                raise DatabaseIdentityError("Disposable database identity could not be verified.")

    return guarded


engine = create_database_engine()

SessionLocal = sessionmaker(
    bind=engine,
    autoflush=False,
    autocommit=False,
)


def get_db() -> Iterator[Session]:
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
