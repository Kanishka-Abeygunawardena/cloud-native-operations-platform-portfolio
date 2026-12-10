"""Migrate and check ownership-verified local demo databases."""

import sys


class UnexpectedSchemaRevision(RuntimeError):
    pass


def check_schema(connection, heads):
    actual = frozenset(connection.exec_driver_sql("SELECT version_num FROM public.alembic_version").scalars())
    if len(heads) != 1 or actual != heads:
        raise UnexpectedSchemaRevision("Unexpected schema revision.")


def run(action):
    from alembic import command
    from alembic.config import Config
    from sqlalchemy.pool import NullPool

    from cloud_native_operations_platform.config import settings
    from cloud_native_operations_platform.database import create_database_engine, migration_heads

    roles = {"migrate": "integration_migrator", "migrate-compose": "integration_migrator", "check": "integration_app"}
    if not settings.require_disposable_db or settings.disposable_db_role != roles[action]:
        raise RuntimeError("Unexpected disposable database mode.")
    heads = migration_heads()
    if len(heads) != 1:
        raise RuntimeError("Expected one migration head.")
    engine = create_database_engine(poolclass=NullPool)
    try:
        if action in {"migrate", "migrate-compose"}:
            config = Config("alembic.ini")
            with engine.begin() as connection:
                config.attributes["connection"] = connection
                command.upgrade(config, "head")
                check_schema(connection, heads)
                connection.exec_driver_sql("GRANT SELECT, INSERT, UPDATE ON public.jobs TO integration_app")
                connection.exec_driver_sql("GRANT USAGE ON SEQUENCE public.jobs_id_seq TO integration_app")
                connection.exec_driver_sql("GRANT SELECT ON public.alembic_version TO integration_app")
                connection.exec_driver_sql("GRANT SELECT, INSERT ON public.job_request_keys, public.job_history TO integration_app")
                if action == "migrate-compose":
                    connection.exec_driver_sql("GRANT SELECT, INSERT, UPDATE ON public.job_outbox TO integration_app")
        with engine.connect() as connection:
            check_schema(connection, heads)
    finally:
        engine.dispose()
    return next(iter(heads))


def main(args):
    if len(args) != 1 or args[0] not in {"migrate", "migrate-compose", "check"}:
        print("Invalid disposable database command.", file=sys.stderr)
        return 2
    try:
        revision = run(args[0])
    except Exception:
        print("Disposable database operation failed.", file=sys.stderr)
        return 1
    print(f"Verified committed schema revision {revision}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
