"""Unit tests for the engine factory and the Alembic environment."""

import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from jobqueue import db

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(autouse=True)
def reset_engine():
    """Each test starts and ends with no cached engine."""
    db._engine = None
    yield
    db._engine = None


def test_concurrent_first_access_creates_exactly_one_engine(monkeypatch):
    """Regression: two threads observing _engine is None must not build two
    engines — initialization is serialized by the lock."""
    created = []
    barrier = threading.Barrier(8)

    def counting_create_engine(*args, **kwargs):
        # a short controlled delay widens the race window: without the lock,
        # several threads would reach this point before any of them returns
        time.sleep(0.05)
        sentinel = object()
        created.append(sentinel)
        return sentinel

    monkeypatch.setattr(db, "create_engine", counting_create_engine)

    results = []

    def first_access():
        barrier.wait()  # all threads hit get_engine() together
        results.append(db.get_engine())

    threads = [threading.Thread(target=first_access) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(created) == 1, "engine must be created exactly once"
    assert all(r is results[0] for r in results), "all threads share one engine"


def test_alembic_offline_sql_accepts_percent_encoded_url():
    """Regression: a DATABASE_URL with percent-encoded characters (e.g. %40)
    must not break the Alembic environment (ConfigParser interpolation).
    Dummy credentials only; offline mode never connects."""
    env = dict(os.environ)
    env["DATABASE_URL"] = "postgresql+psycopg://user:p%40ss@db:5432/dummy"
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head", "--sql"],
        cwd=REPO_ROOT, env=env, capture_output=True, text=True, timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert "CREATE TABLE jobs" in result.stdout
    assert "CREATE SEQUENCE job_ready_seq" in result.stdout
