"""Alembic environment: the URL comes from jobqueue.config (single source).

The URL is passed directly to context.configure()/create_engine() — never
through set_main_option(), whose ConfigParser interpolation breaks on
percent-encoded characters (for example %40 in a password).
"""

from logging.config import fileConfig

from alembic import context
from sqlalchemy import create_engine, pool

from jobqueue import config as app_config
from jobqueue.models import Base

# Wire alembic.ini's logging sections (migration progress on stderr).
if context.config.config_file_name is not None:
    fileConfig(context.config.config_file_name)

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    """--sql mode: emit DDL without a database connection."""
    context.configure(
        url=app_config.DATABASE_URL,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    # A caller (the integration tests) may hand us an existing connection via
    # config.attributes — the standard Alembic connection-sharing recipe.  The
    # tests use it so the test-database guard runs on the very connection that
    # performs the migration.
    connection = context.config.attributes.get("connection")
    if connection is not None:
        context.configure(connection=connection,
                          target_metadata=target_metadata)
        with context.begin_transaction():
            context.run_migrations()
        return

    connectable = create_engine(app_config.DATABASE_URL,
                                poolclass=pool.NullPool)
    with connectable.connect() as connection:
        context.configure(connection=connection,
                          target_metadata=target_metadata)
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
