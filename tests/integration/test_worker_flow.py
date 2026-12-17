"""Worker execution flow against the real test stack: pop -> claim ->
handle -> complete/fail, renewal-thread coordination, re-validation, and the
fencing exit policy (with an injected on_fatal recorder instead of a real
process exit)."""

import time
from datetime import timedelta

import pytest
from sqlalchemy import text

import _helpers as H
from jobqueue import background, config, db, queue, worker
from jobqueue.handlers import HANDLERS


@pytest.fixture(autouse=True)
def _clean(clean_db, monkeypatch):
    # Patch the handlers' module-local sleep bindings only — patching
    # time.sleep itself would silently neuter every delay in the process
    # (that mistake originally masked the stuck-handler test below).
    monkeypatch.setattr("jobqueue.handlers.email.sleep", lambda s: None)
    monkeypatch.setattr("jobqueue.handlers.webhook.sleep", lambda s: None)
    client = queue.new_client()
    client.delete(queue.READY_SET)
    yield
    client.delete(queue.READY_SET)
    client.close()


class FatalRecorder:
    """Stands in for the worker's process-ending on_fatal."""

    def __init__(self):
        self.calls = []

    def __call__(self, exit_code, event, **context):
        self.calls.append((exit_code, event))


def test_pop_claim_execute_completes_a_job_end_to_end():
    job_id = H.submit()
    client = queue.new_client()
    try:
        background.publisher_tick(client)
        popped = queue.pop(client)
    finally:
        client.close()
    assert popped[1] == job_id

    claim = worker.claim_popped_member(popped, worker_id="itest-worker")
    assert claim is not None and claim["job_id"] == job_id

    fatal = FatalRecorder()
    assert worker.execute_claim(claim, on_fatal=fatal) == "completed"
    assert fatal.calls == []

    status, progress, result = H.row(job_id, "status, progress, result")
    assert status == "completed" and progress == 100
    assert result["message_id"].startswith("mock-")


def test_retryable_handler_failure_routes_to_scheduled(monkeypatch):
    monkeypatch.setattr(config, "WEBHOOK_FAIL_ATTEMPTS_BELOW", 10)
    job_id = H.submit(job_type="webhook",
                      payload={"url": "https://example.com/hook"})
    claim = H.claim(job_id)
    fatal = FatalRecorder()
    assert worker.execute_claim(claim, on_fatal=fatal) == "retryable_failure"
    assert fatal.calls == []
    status, error = H.row(job_id, "status, error")
    assert status == "scheduled"
    assert error["type"] == "RetryableJobError"


def test_corrupted_payload_fails_permanently_on_revalidation():
    job_id = H.submit()
    with db.new_session() as session, session.begin():
        session.execute(text(
            "UPDATE jobs SET payload = '{}'::jsonb WHERE id = :id"),
            {"id": job_id})
    claim = H.claim(job_id)
    fatal = FatalRecorder()
    assert worker.execute_claim(claim, on_fatal=fatal) == "permanent_failure"
    status, error = H.row(job_id, "status, error")
    assert status == "failed" and error["type"] == "InvalidPayload"


def test_non_json_result_fails_permanently(monkeypatch):
    monkeypatch.setitem(HANDLERS, "email",
                        lambda payload, ctx: ["not", "a", "dict"])
    job_id = H.submit()
    claim = H.claim(job_id)
    fatal = FatalRecorder()
    assert worker.execute_claim(claim, on_fatal=fatal) == "permanent_failure"
    status, error = H.row(job_id, "status, error")
    assert status == "failed" and error["type"] == "InvalidResult"


def test_unexpected_exception_is_retryable_without_leaking_message(monkeypatch):
    def buggy(payload, ctx):
        raise KeyError("payload-secret-value")

    monkeypatch.setitem(HANDLERS, "email", buggy)
    job_id = H.submit()
    claim = H.claim(job_id)
    fatal = FatalRecorder()
    assert worker.execute_claim(claim, on_fatal=fatal) == "retryable_failure"
    status, error = H.row(job_id, "status, error")
    assert status == "scheduled"
    assert error == {"type": "KeyError", "message": "unhandled exception"}


def test_ownership_lost_in_handler_exits_without_transitions(monkeypatch):
    def progress_reporter(payload, ctx):
        ctx.report_progress(10)  # fenced: the lease is already expired
        return {"never": "reached"}

    monkeypatch.setitem(HANDLERS, "email", progress_reporter)
    job_id = H.submit()
    claim = H.claim(job_id)
    H.expire_lease(job_id)
    fatal = FatalRecorder()
    assert worker.execute_claim(claim, on_fatal=fatal) == "ownership_lost"
    assert any(code == worker.EXIT_OWNERSHIP_LOST for code, _ in fatal.calls)
    # No worker-owned transition happened: the job is exactly as recovery
    # will find it.
    status, token = H.row(job_id, "status, lease_token")
    assert status == "processing" and token == claim["lease_token"]


def test_stuck_handler_past_deadline_gets_timeout_from_renewal(monkeypatch):
    def stuck(payload, ctx):
        time.sleep(config.LEASE_RENEW_SECONDS + 1.5)
        return {"message_id": "too-late"}

    monkeypatch.setitem(HANDLERS, "email", stuck)
    job_id = H.submit()
    claim = H.claim(job_id)
    # Age the attempt consistently in BOTH views — the database row and the
    # claim context the renewal thread watches (in production they are always
    # the same instant, written by the claim transaction itself).
    aged = config.JOB_TIMEOUT_SECONDS + 5
    H.age_open_attempt(job_id, aged)
    claim["attempt_started_at"] -= timedelta(seconds=aged)

    fatal = FatalRecorder()
    assert worker.execute_claim(claim, on_fatal=fatal) == "timeout"
    assert (worker.EXIT_TIMEOUT, "runtime_budget_exceeded") in fatal.calls
    status, error = H.row(job_id, "status, error")
    assert status == "scheduled"  # timeout consumed one attempt of the budget
    assert error["type"] == "timeout"
    with db.new_session() as session:
        outcome = session.execute(text(
            "SELECT outcome FROM job_attempts WHERE job_id = :id"),
            {"id": job_id}).scalar()
    assert outcome == "timeout"


def test_late_success_is_converted_to_timeout():
    # The handler "returns" past the budget but the renewal thread has not
    # fired (instant handler): complete_job rejects, the worker records a
    # timeout through the shared failure transition.
    job_id = H.submit()
    claim = H.claim(job_id)
    H.age_open_attempt(job_id, config.JOB_TIMEOUT_SECONDS + 5)
    fatal = FatalRecorder()
    assert worker.execute_claim(claim, on_fatal=fatal) == "timeout"
    status, error = H.row(job_id, "status, error")
    assert status == "scheduled" and error["type"] == "timeout"


def test_transient_db_error_at_final_write_exits_controlled(monkeypatch):
    """A database blip at the completion write must NOT crash the worker with
    a raw traceback: it logs structurally, exits with the distinct code, and
    leaves the still-leased job untouched for the reaper to recover."""
    from sqlalchemy.exc import OperationalError

    def db_blip(*args, **kwargs):
        raise OperationalError("UPDATE jobs ...", {}, Exception("db blip"))

    job_id = H.submit()
    claim = H.claim(job_id)
    monkeypatch.setattr(worker.lifecycle, "complete_job", db_blip)

    fatal = FatalRecorder()
    assert worker.execute_claim(claim, on_fatal=fatal) == "db_error"
    assert (worker.EXIT_DB_ERROR, "final_write_failed") in fatal.calls
    # No state transition happened — the job is exactly as recovery expects.
    status, token, result = H.row(job_id, "status, lease_token, result")
    assert status == "processing" and token == claim["lease_token"]
    assert result is None
