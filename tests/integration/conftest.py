"""Integration layer — runs only inside the test container.

Collection is skipped entirely unless RUN_INTEGRATION=1 (set by the compose
test service), so a bare `pytest` on a developer machine stays green without
any infrastructure.

Safety: RUN_INTEGRATION enables the tests but is NOT the destructive-operation
guard — every fixture/test that migrates, downgrades, or resets first verifies
it is connected to the dedicated test database by name.
"""

import os
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config as AlembicConfig
from sqlalchemy import text

from jobqueue import db

if os.environ.get("RUN_INTEGRATION") != "1":
    collect_ignore_glob = ["test_*.py"]

REPO_ROOT = Path(__file__).resolve().parents[2]
TEST_DATABASE_NAME = "jobqueue_test"


def run_alembic_on_verified_connection(cfg: AlembicConfig, operation) -> None:
    """Run an Alembic command on a connection whose target database has been
    verified first — the guard holds on the very connection that migrates
    (Alembic's connection-sharing recipe via config.attributes).

    ``operation`` is a callable performing the Alembic command, e.g.
    ``lambda: command.upgrade(cfg, "head")``.
    """
    with db.get_engine().connect() as connection:
        name = connection.execute(text("SELECT current_database()")).scalar()
        assert name == TEST_DATABASE_NAME, (
            f"refusing destructive operation: connected to {name!r}, "
            f"expected {TEST_DATABASE_NAME!r}"
        )
        cfg.attributes["connection"] = connection
        try:
            operation()
            # The guard's SELECT opened a transaction on this connection and
            # the migration ran inside it — commit explicitly, or closing the
            # connection would roll the whole migration back.
            connection.commit()
        finally:
            cfg.attributes.pop("connection", None)


@pytest.fixture()
def migration_runner():
    """Hands tests the guarded migration runner (conftest is not an
    importable package, so the function travels as a fixture)."""
    return run_alembic_on_verified_connection


@pytest.fixture(scope="session")
def alembic_config() -> AlembicConfig:
    return AlembicConfig(str(REPO_ROOT / "alembic.ini"))


@pytest.fixture(scope="session")
def migrated_db(alembic_config: AlembicConfig) -> AlembicConfig:
    """The migrated test database (upgrade runs once per session)."""
    run_alembic_on_verified_connection(
        alembic_config, lambda: command.upgrade(alembic_config, "head"))
    return alembic_config


@pytest.fixture()
def clean_db(migrated_db):
    """Empty job tables before the test — in the test database only (verified
    by name on this very connection).  Test files that want it on every test
    wrap it in a local autouse fixture."""
    from sqlalchemy import text as sql_text

    with db.new_session() as session, session.begin():
        name = session.execute(
            sql_text("SELECT current_database()")).scalar()
        assert name == TEST_DATABASE_NAME
        session.execute(sql_text(
            "TRUNCATE job_logs, job_attempts, jobs RESTART IDENTITY CASCADE"))
    yield
