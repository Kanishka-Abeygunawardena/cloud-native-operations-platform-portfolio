from logging.config import fileConfig

from alembic import context
from alembic.util import CommandError
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.exc import SQLAlchemyError

from cloud_native_operations_platform import models  # noqa: F401
from cloud_native_operations_platform.config import settings
from cloud_native_operations_platform.database import Base, DatabaseIdentityError, create_database_engine


config = context.config
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    context.configure(
        url=settings.database_url.get_secret_value(),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )

    with context.begin_transaction():
        context.run_migrations()


def migrate_on(connection: Connection) -> None:
    context.configure(connection=connection, target_metadata=target_metadata)
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    connection = config.attributes.get("connection")
    if connection is not None:
        migrate_on(connection)
        return

    connectable = create_database_engine(poolclass=pool.NullPool)
    try:
        with connectable.connect() as connection:
            migrate_on(connection)
    except (SQLAlchemyError, DatabaseIdentityError):
        raise CommandError("Database migration could not be completed.") from None
    finally:
        connectable.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
