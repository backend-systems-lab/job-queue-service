"""The mandated deterministic fail -> fail -> success test, through the REAL
retry lifecycle: real failure transitions, real backoff timestamps, the real
scheduler promoting when the time actually arrives (compressed timers — no
manual rewinding of scheduled_at), the real publisher, real claims."""

import time

import pytest

import _helpers as H
from jobqueue import background, config, db, queue, worker


@pytest.fixture(autouse=True)
def _clean(clean_db, monkeypatch):
    # Deterministic outcomes: attempts 1 and 2 fail, attempt 3 succeeds.
    monkeypatch.setattr(config, "WEBHOOK_FAIL_ATTEMPTS_BELOW", 3)
    monkeypatch.setattr(config, "WEBHOOK_FAILURE_RATE", 0.0)
    monkeypatch.setattr("jobqueue.handlers.webhook.sleep", lambda s: None)
    client = queue.new_client()
    client.delete(queue.READY_SET)
    yield
    client.delete(queue.READY_SET)
    client.close()


def _wait_for_promotion(job_id, backoff_seconds):
    """Let the real scheduler promote the job once its time arrives.

    The deadline is generous (backoff + 5 s) but the assertion is on the state
    sequence, never on exact durations (targets, not guarantees).
    """
    deadline = time.monotonic() + backoff_seconds + 5
    while time.monotonic() < deadline:
        background.scheduler_tick()
        if H.row(job_id, "status")[0] == "pending":
            return
        time.sleep(0.1)
    pytest.fail(f"job was not promoted within {backoff_seconds + 5:.0f}s")


def _run_one_attempt(client, job_id):
    background.publisher_tick(client)
    popped = queue.pop(client)
    assert popped is not None and popped[1] == job_id
    claim = worker.claim_popped_member(popped, worker_id="retry-worker")
    assert claim is not None
    fatal = []
    outcome = worker.execute_claim(
        claim, on_fatal=lambda code, event, **ctx: fatal.append((code, event)))
    assert fatal == []
    return outcome


def test_fail_fail_success_through_the_real_lifecycle():
    job_id = H.submit(job_type="webhook",
                      payload={"url": "https://example.com/hook"})
    client = queue.new_client()
    try:
        # Attempt 1: fails -> SCHEDULED with backoff(1).
        assert _run_one_attempt(client, job_id) == "retryable_failure"
        status, scheduled_at, updated_at, error = H.row(
            job_id, "status, scheduled_at, updated_at, error")
        assert status == "scheduled"
        backoff_1 = (scheduled_at - updated_at).total_seconds()
        assert backoff_1 == config.BACKOFF_BASE_SECONDS
        assert error["type"] == "RetryableJobError"

        # The real scheduler promotes once backoff(1) actually elapses.
        _wait_for_promotion(job_id, backoff_1)

        # Attempt 2: the error was cleared at claim, fails again -> backoff(2).
        assert _run_one_attempt(client, job_id) == "retryable_failure"
        scheduled_at, updated_at = H.row(job_id, "scheduled_at, updated_at")
        backoff_2 = (scheduled_at - updated_at).total_seconds()
        assert backoff_2 == config.BACKOFF_BASE_SECONDS * config.BACKOFF_FACTOR

        _wait_for_promotion(job_id, backoff_2)

        # Attempt 3: succeeds.
        assert _run_one_attempt(client, job_id) == "completed"
    finally:
        client.close()

    status, progress, result, error, attempts = H.row(
        job_id, "status, progress, result, error, attempt_count")
    assert status == "completed" and progress == 100
    assert result == {"delivered": True, "status_code": 200}
    assert error is None and attempts == 3

    with db.new_session() as session:
        from sqlalchemy import text
        history = session.execute(text(
            "SELECT attempt_no, outcome FROM job_attempts "
            "WHERE job_id = :id ORDER BY attempt_no"), {"id": job_id}).all()
    assert history == [(1, "retryable_failure"), (2, "retryable_failure"),
                       (3, "completed")]
