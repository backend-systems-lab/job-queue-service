"""Lifecycle-core integration tests: claim, renewal, progress, completion and
the shared failure transition — against the real test database."""

import threading
import uuid
from datetime import timedelta

import pytest
from sqlalchemy import text

import _helpers as H
from jobqueue import config, db, lifecycle


@pytest.fixture(autouse=True)
def _clean(clean_db):
    yield


def _logs(job_id):
    with db.new_session() as session:
        return session.execute(text(
            "SELECT level, message, metadata FROM job_logs "
            "WHERE job_id = :id ORDER BY id"), {"id": job_id}).all()


def _attempts(job_id):
    with db.new_session() as session:
        return session.execute(text(
            "SELECT cycle, attempt_no, outcome, finished_at FROM job_attempts "
            "WHERE job_id = :id ORDER BY cycle, attempt_no"),
            {"id": job_id}).all()


def test_claim_happy_path():
    job_id = H.submit()
    claim = H.claim(job_id, worker_id="worker-9")

    assert claim is not None
    assert claim["attempt_no"] == 1 and claim["cycle"] == 0
    assert claim["payload"] == H.EMAIL

    (status, worker, token, expires, attempts, progress, started, error
     ) = H.row(job_id, "status, worker_id, lease_token, lease_expires_at, "
                       "attempt_count, progress, started_at, error")
    assert status == "processing" and worker == "worker-9"
    assert token == claim["lease_token"] and expires is not None
    assert attempts == 1 and progress == 0
    assert started is not None and error is None

    assert _attempts(job_id) == [(0, 1, None, None)]
    assert ("info", "job claimed") in [(l, m) for l, m, _ in _logs(job_id)]


def test_claim_rejects_stale_ready_sequence():
    job_id = H.submit()
    stale = H.ready_sequence(job_id) - 1
    assert H.claim(job_id, seq=stale) is None
    assert H.row(job_id, "status")[0] == "pending"
    assert _attempts(job_id) == []


def test_claim_rejects_non_pending_job():
    job_id = H.submit()
    assert H.claim(job_id) is not None
    assert H.claim(job_id) is None  # now PROCESSING: the guard refuses


def test_claim_rejects_exhausted_attempt_budget():
    job_id = H.submit()
    with db.new_session() as session, session.begin():
        session.execute(text(
            "UPDATE jobs SET attempt_count = max_attempts WHERE id = :id"),
            {"id": job_id})
    assert H.claim(job_id) is None  # defense in depth on the claim guard


def test_concurrent_claims_have_exactly_one_winner():
    job_id = H.submit()
    seq = H.ready_sequence(job_id)
    barrier = threading.Barrier(8)
    results = []

    def contender():
        token = uuid.uuid4()
        barrier.wait()
        with db.new_session() as session, session.begin():
            got = lifecycle.claim_job(
                session, job_id=job_id, ready_sequence=seq,
                worker_id=f"w-{token.hex[:6]}", lease_token=token)
        results.append(got)

    threads = [threading.Thread(target=contender) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    winners = [r for r in results if r is not None]
    assert len(winners) == 1
    assert len(_attempts(job_id)) == 1
    assert H.row(job_id, "attempt_count")[0] == 1


def test_renew_extends_lease_without_touching_updated_at():
    job_id = H.submit()
    claim = H.claim(job_id)
    expires_before, updated_before = H.row(
        job_id, "lease_expires_at, updated_at")

    with db.new_session() as session, session.begin():
        now, new_expiry = lifecycle.renew_lease(
            session, job_id=job_id, lease_token=claim["lease_token"])

    expires_after, updated_after = H.row(job_id, "lease_expires_at, updated_at")
    assert expires_after == new_expiry > expires_before
    assert updated_after == updated_before  # liveness, not state
    assert now < new_expiry


def test_progress_update_touches_updated_at():
    job_id = H.submit()
    claim = H.claim(job_id)
    updated_before = H.row(job_id, "updated_at")[0]

    with db.new_session() as session, session.begin():
        lifecycle.report_progress(session, job_id=job_id,
                                  lease_token=claim["lease_token"],
                                  progress=40)

    progress, updated_after = H.row(job_id, "progress, updated_at")
    assert progress == 40
    assert updated_after > updated_before


def test_complete_happy_path():
    job_id = H.submit()
    claim = H.claim(job_id)

    with db.new_session() as session, session.begin():
        lifecycle.complete_job(session, job_id=job_id,
                               lease_token=claim["lease_token"],
                               result={"message_id": "mock-1"})

    (status, progress, result, error, worker, token, expires, completed
     ) = H.row(job_id, "status, progress, result, error, worker_id, "
                       "lease_token, lease_expires_at, completed_at")
    assert status == "completed" and progress == 100
    assert result == {"message_id": "mock-1"} and error is None
    assert worker is None and token is None and expires is None
    assert completed is not None
    assert _attempts(job_id)[0][2] == "completed"
    assert ("info", "job completed") in [(l, m) for l, m, _ in _logs(job_id)]


def test_late_completion_rejected_then_timeout_failure_allowed():
    job_id = H.submit()
    claim = H.claim(job_id)
    H.age_open_attempt(job_id, config.JOB_TIMEOUT_SECONDS + 5)

    with pytest.raises(lifecycle.RuntimeBudgetExceeded):
        with db.new_session() as session, session.begin():
            lifecycle.complete_job(session, job_id=job_id,
                                   lease_token=claim["lease_token"],
                                   result={"message_id": "late"})
    assert H.row(job_id, "status, result") == ("processing", None)  # rollback

    # Late *failure* reporting stays permitted while the lease is valid.
    with db.new_session() as session, session.begin():
        routed = lifecycle.fail_job(
            session, job_id=job_id, lease_token=claim["lease_token"],
            outcome="timeout", error={"type": "timeout",
                                      "message": "runtime budget exceeded"})
    assert routed["next_status"] == "scheduled"
    assert _attempts(job_id)[0][2] == "timeout"


def test_retry_routing_backoff_and_terminal_failure():
    job_id = H.submit()
    error = {"type": "RetryableJobError", "message": "simulated"}

    # Attempt 1 fails -> SCHEDULED, +backoff(1); error retained on the job.
    claim1 = H.claim(job_id)
    with db.new_session() as session, session.begin():
        lifecycle.fail_job(session, job_id=job_id,
                           lease_token=claim1["lease_token"],
                           outcome="retryable_failure", error=error)
    status, scheduled_at, updated_at, job_error = H.row(
        job_id, "status, scheduled_at, updated_at, error")
    assert status == "scheduled" and job_error == error
    assert scheduled_at - updated_at == timedelta(
        seconds=lifecycle.backoff_delay_seconds(1))

    # Attempt 2: promotion (simulated scheduler) -> claim clears the error.
    H.promote(job_id)
    claim2 = H.claim(job_id, worker_id="worker-2")
    assert claim2["attempt_no"] == 2
    assert H.row(job_id, "error")[0] is None  # cleared at claim
    with db.new_session() as session, session.begin():
        lifecycle.fail_job(session, job_id=job_id,
                           lease_token=claim2["lease_token"],
                           outcome="retryable_failure", error=error)
    scheduled_at, updated_at = H.row(job_id, "scheduled_at, updated_at")
    assert scheduled_at - updated_at == timedelta(
        seconds=lifecycle.backoff_delay_seconds(2))

    # Attempt 3 exhausts the persisted budget -> FAILED.
    H.promote(job_id)
    claim3 = H.claim(job_id, worker_id="worker-3")
    with db.new_session() as session, session.begin():
        routed = lifecycle.fail_job(session, job_id=job_id,
                                    lease_token=claim3["lease_token"],
                                    outcome="retryable_failure", error=error)
    assert routed["next_status"] == "failed"
    status, completed_at, job_error = H.row(
        job_id, "status, completed_at, error")
    assert status == "failed" and completed_at is not None
    assert job_error == error

    outcomes = [a[2] for a in _attempts(job_id)]
    assert outcomes == ["retryable_failure"] * 3
    failure_levels = [l for l, m, _ in _logs(job_id) if m == "attempt failed"]
    assert failure_levels == ["warning", "warning", "error"]


def test_permanent_failure_fails_immediately():
    job_id = H.submit()
    claim = H.claim(job_id)
    with db.new_session() as session, session.begin():
        routed = lifecycle.fail_job(
            session, job_id=job_id, lease_token=claim["lease_token"],
            outcome="permanent_failure",
            error={"type": "PermanentJobError", "message": "bad payload"})
    assert routed["next_status"] == "failed"
    status, attempts = H.row(job_id, "status, attempt_count")
    assert status == "failed" and attempts == 1  # budget not exhausted


def test_claim_uses_persisted_max_attempts_not_config():
    job_id = H.submit()
    with db.new_session() as session, session.begin():
        session.execute(text(
            "UPDATE jobs SET max_attempts = 1 WHERE id = :id"), {"id": job_id})
    claim = H.claim(job_id)
    with db.new_session() as session, session.begin():
        routed = lifecycle.fail_job(
            session, job_id=job_id, lease_token=claim["lease_token"],
            outcome="retryable_failure", error={"type": "x", "message": "y"})
    assert routed["next_status"] == "failed"  # 1 of 1 used, no retry


def test_inconsistent_attempt_history_rolls_back():
    job_id = H.submit()
    claim = H.claim(job_id)
    with db.new_session() as session, session.begin():
        session.execute(text(
            "DELETE FROM job_attempts WHERE job_id = :id"), {"id": job_id})

    with pytest.raises(lifecycle.InconsistentAttemptHistory):
        with db.new_session() as session, session.begin():
            lifecycle.complete_job(session, job_id=job_id,
                                   lease_token=claim["lease_token"],
                                   result={"message_id": "x"})
    status, token = H.row(job_id, "status, lease_token")
    assert status == "processing" and token == claim["lease_token"]


def test_fail_job_rejects_unknown_outcome():
    with pytest.raises(ValueError):
        lifecycle.fail_job(None, job_id=uuid.uuid4(),
                           lease_token=uuid.uuid4(),
                           outcome="worker_lost",  # reaper-only outcome
                           error={})
