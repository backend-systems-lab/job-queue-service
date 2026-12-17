"""End-to-end tests against real containers: full flow, priority ordering,
multi-worker duplicate prevention, a real container crash, graceful shutdown.

Assertions follow state sequences read over the API and from the isolated test
database; deadlines are generous multiples of the recovery targets."""

import subprocess

import httpx
import pytest

from _stack import (API, compose, container_for, psql, set_workers,
                    wait_until)

pytestmark = pytest.mark.e2e

EMAIL = {"to": "a@example.com", "subject": "subject", "body": "body"}


def submit(job_type, payload, **extra):
    response = httpx.post(f"{API}/api/v1/jobs",
                          json={"type": job_type, "payload": payload, **extra},
                          timeout=10)
    assert response.status_code == 202, response.text
    return response.json()["job_id"]


def get_job(job_id) -> dict:
    response = httpx.get(f"{API}/api/v1/jobs/{job_id}", timeout=10)
    assert response.status_code == 200, response.text
    return response.json()


def wait_status(job_id, wanted, deadline_seconds):
    wait_until(lambda: get_job(job_id)["status"] == wanted or None,
               deadline_seconds, f"job {job_id} never reached {wanted!r}")


def attempts(job_id) -> list[list[str]]:
    rows = psql(f"SELECT attempt_no, outcome, lease_token FROM job_attempts "
                f"WHERE job_id = '{job_id}' ORDER BY cycle, attempt_no")
    return [row.split("|") for row in rows.splitlines()]


def test_full_flow_email_job_completes():
    job_id = submit("email", EMAIL)
    wait_status(job_id, "completed", 30)
    data = get_job(job_id)
    assert data["progress"] == 100
    assert data["result"]["message_id"].startswith("mock-")
    history = attempts(job_id)
    assert len(history) == 1 and history[0][1] == "completed"


def test_priority_order_with_fifo_tiebreak():
    try:
        set_workers(0)  # publish everything before any consumption starts
        low = submit("email", EMAIL, priority=3)
        high_first = submit("email", EMAIL, priority=9)
        high_second = submit("email", EMAIL, priority=9)
        mid = submit("email", EMAIL, priority=5)

        def all_published():
            health = httpx.get(f"{API}/health", timeout=5).json()
            return health["queue"]["ready_set_size"] == 4 or None

        wait_until(all_published, 20, "jobs were not all published")

        # One worker => claim order is exactly pop order.
        set_workers(1)
        for job_id in (low, high_first, high_second, mid):
            wait_status(job_id, "completed", 90)

        claim_order = psql("SELECT job_id FROM job_attempts "
                           "ORDER BY started_at, id").splitlines()
        assert claim_order == [high_first, high_second, mid, low]
    finally:
        set_workers(3)


def test_multiple_workers_no_duplicate_claims():
    jobs = [submit("email", EMAIL) for _ in range(12)]
    for job_id in jobs:
        wait_status(job_id, "completed", 120)
    assert psql("SELECT count(*) FROM job_attempts") == "12"
    duplicates = psql("SELECT count(*) FROM (SELECT job_id FROM job_attempts "
                      "GROUP BY job_id HAVING count(*) > 1) AS d")
    assert duplicates == "0"  # no job was ever claimed twice
    distinct_workers = int(psql(
        "SELECT count(DISTINCT worker_id) FROM job_attempts"))
    assert distinct_workers >= 2  # the work really ran in parallel


def test_worker_container_crash_recovery():
    """The real crash: SIGKILL the container mid-job; the reaper recovers the
    lease, another claim happens with a NEW attempt and a NEW lease token
    (verified through job_attempts history — the job row's token is cleared on
    completion), and the job still completes."""
    job_id = submit("batch", {"items": list(range(400))})  # ~20 s of work
    try:
        wait_status(job_id, "processing", 30)
        worker_id, first_token = psql(
            f"SELECT worker_id, lease_token FROM jobs "
            f"WHERE id = '{job_id}'").split("|")

        subprocess.run(["docker", "kill", container_for(worker_id)],
                       check=True, capture_output=True)

        def recovered():
            history = attempts(job_id)
            return history if len(history) >= 2 else None

        history = wait_until(recovered, 60, "no recovery attempt appeared")
        assert history[0][1] == "worker_lost"
        assert history[1][2] != first_token  # a NEW lease token, from history

        wait_status(job_id, "completed", 150)  # batch restarts from scratch
        history = attempts(job_id)
        assert [row[1] for row in history] == ["worker_lost", "completed"]
    finally:
        set_workers(3)  # restart: always revives the container; this is belt


def test_graceful_shutdown_lets_current_job_finish():
    job_id = submit("batch", {"items": list(range(300))})  # ~15 s of work
    try:
        wait_status(job_id, "processing", 30)
        worker_id = psql(f"SELECT worker_id FROM jobs "
                         f"WHERE id = '{job_id}'")
        # SIGTERM with a generous deadline: the worker finishes the current
        # job and exits; the job is never reaped as worker_lost.
        subprocess.run(["docker", "stop", "-t", "45",
                        container_for(worker_id)],
                       check=True, capture_output=True)
        wait_status(job_id, "completed", 30)
        history = attempts(job_id)
        assert [row[1] for row in history] == ["completed"]
    finally:
        set_workers(3)
