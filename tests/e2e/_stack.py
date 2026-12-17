"""E2E stack helpers: compose control, isolated-test-database reads, waiting.

Everything here targets ONLY the e2e-profile services and the isolated test
stores; the regular application stack is never started, stopped, or modified.
"""

import os
import subprocess
import time
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
API = f"http://127.0.0.1:{os.environ.get('E2E_API_PORT', '18100')}"
PROFILES = ("--profile", "e2e", "--profile", "test")
E2E_SERVICES = ("api-e2e", "worker-e2e", "background-e2e", "migrate-e2e")
TEST_STORES = ("postgres-test", "redis-test")


def compose(*args, check=True, capture=False):
    return subprocess.run(["docker", "compose", *args], cwd=REPO_ROOT,
                          check=check, capture_output=capture, text=True)


def psql(sql: str) -> str:
    """Internals (worker ids, lease tokens, attempt history) come from the
    ISOLATED test database via compose exec — no extra API endpoints, no
    published database ports, never the application's database.  The exec
    target *is* the guard: the command lands on postgres-test or fails."""
    result = compose("exec", "-T", "postgres-test", "psql", "-U",
                     "jobqueue_test", "-d", "jobqueue_test", "-tA", "-c", sql,
                     capture=True)
    return result.stdout.strip()


def wait_until(predicate, deadline_seconds, message):
    """Poll until the predicate returns a truthy value.  Deadlines are sized
    ~5x the recovery targets; assertions are on state sequences, never on
    exact durations."""
    deadline = time.monotonic() + deadline_seconds
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.25)
    pytest.fail(f"timed out after {deadline_seconds}s: {message}")


def set_workers(count: int) -> None:
    compose(*PROFILES, "up", "-d", "--scale", f"worker-e2e={count}",
            "worker-e2e")


def container_for(worker_id: str) -> str:
    """Map a worker_id (container-hostname + pid) to its container id."""
    hostname = worker_id.rsplit("-", 1)[0]
    # Profile flags are required even for ps: without them compose refuses
    # the profiled service name outright.
    ids = compose(*PROFILES, "ps", "-q", "worker-e2e",
                  capture=True).stdout.split()
    for container_id in ids:
        if container_id.startswith(hostname):
            return container_id
    pytest.fail(f"no running container found for worker {worker_id!r}")
