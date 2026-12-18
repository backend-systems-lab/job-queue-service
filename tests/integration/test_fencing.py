"""Hard-lease fencing: a worker that lost ownership (wrong token, expired
lease, or a recovered-and-reclaimed job) can never write authoritative state."""

import uuid

import pytest
from sqlalchemy import text

import _helpers as H
from jobqueue import db, lifecycle


@pytest.fixture(autouse=True)
def _clean(clean_db):
    yield


def _simulate_reaper_recovery(job_id):
    """What the reaper does for an expired lease, written directly in SQL so
    these tests exercise fencing without the background service: close the
    open attempt as worker_lost and return the job to PENDING with a fresh
    ready_sequence.  (test_reaper.py covers the same story with the real
    reaper.)"""
    with db.new_session() as session, session.begin():
        seq = lifecycle.next_ready_sequence(session)
        session.execute(text(
            "UPDATE job_attempts SET outcome = 'worker_lost', "
            "finished_at = clock_timestamp() "
            "WHERE job_id = :id AND outcome IS NULL"), {"id": job_id})
        session.execute(text(
            "UPDATE jobs SET status = 'pending', ready_sequence = :seq, "
            "worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, "
            "updated_at = clock_timestamp() WHERE id = :id"),
            {"seq": seq, "id": job_id})
    return seq


def _assert_untouched_processing(job_id, expected_token):
    status, token, result = H.row(job_id, "status, lease_token, result")
    assert status == "processing" and token == expected_token
    assert result is None


def test_completion_with_wrong_token_is_fenced():
    job_id = H.submit()
    claim = H.claim(job_id)
    with pytest.raises(lifecycle.OwnershipLost):
        with db.new_session() as session, session.begin():
            lifecycle.complete_job(session, job_id=job_id,
                                   lease_token=uuid.uuid4(),
                                   result={"message_id": "stale"})
    _assert_untouched_processing(job_id, claim["lease_token"])


def test_renewal_with_wrong_token_is_fenced():
    job_id = H.submit()
    H.claim(job_id)
    with pytest.raises(lifecycle.OwnershipLost):
        with db.new_session() as session, session.begin():
            lifecycle.renew_lease(session, job_id=job_id,
                                  lease_token=uuid.uuid4())


def test_progress_with_expired_lease_is_fenced():
    job_id = H.submit()
    claim = H.claim(job_id)
    H.expire_lease(job_id)
    with pytest.raises(lifecycle.OwnershipLost):
        with db.new_session() as session, session.begin():
            lifecycle.report_progress(session, job_id=job_id,
                                      lease_token=claim["lease_token"],
                                      progress=50)


def test_completion_with_expired_lease_is_fenced():
    # Strict boundary: worker writes need lease_expires_at > now; at or past
    # expiry the job belongs to recovery, even for the original token.
    job_id = H.submit()
    claim = H.claim(job_id)
    H.expire_lease(job_id)
    with pytest.raises(lifecycle.OwnershipLost):
        with db.new_session() as session, session.begin():
            lifecycle.complete_job(session, job_id=job_id,
                                   lease_token=claim["lease_token"],
                                   result={"message_id": "late"})


def test_failure_report_with_expired_lease_is_fenced():
    # An expired worker may not record even a timeout — reaper territory.
    job_id = H.submit()
    claim = H.claim(job_id)
    H.expire_lease(job_id)
    with pytest.raises(lifecycle.OwnershipLost):
        with db.new_session() as session, session.begin():
            lifecycle.fail_job(session, job_id=job_id,
                               lease_token=claim["lease_token"],
                               outcome="timeout",
                               error={"type": "timeout", "message": "late"})


def test_recovered_and_reclaimed_job_fences_the_old_worker():
    job_id = H.submit()
    claim_a = H.claim(job_id, worker_id="worker-a")
    _simulate_reaper_recovery(job_id)
    claim_b = H.claim(job_id, worker_id="worker-b")
    assert claim_b is not None and claim_b["attempt_no"] == 2

    # Worker A comes back from the dead: every write it tries is fenced.
    with pytest.raises(lifecycle.OwnershipLost):
        with db.new_session() as session, session.begin():
            lifecycle.complete_job(session, job_id=job_id,
                                   lease_token=claim_a["lease_token"],
                                   result={"message_id": "zombie"})

    # Worker B's completion lands normally.
    with db.new_session() as session, session.begin():
        lifecycle.complete_job(session, job_id=job_id,
                               lease_token=claim_b["lease_token"],
                               result={"message_id": "fresh"})
    status, result = H.row(job_id, "status, result")
    assert status == "completed" and result == {"message_id": "fresh"}


def test_verify_ownership_gates_the_handler():
    job_id = H.submit()
    claim = H.claim(job_id)

    with db.new_session() as session:
        context = lifecycle.verify_ownership(
            session, job_id=job_id, lease_token=claim["lease_token"])
    assert context is not None and context["attempt_no"] == 1
    assert context["payload"] == H.EMAIL

    with db.new_session() as session:
        assert lifecycle.verify_ownership(
            session, job_id=job_id, lease_token=uuid.uuid4()) is None

    H.expire_lease(job_id)
    with db.new_session() as session:
        assert lifecycle.verify_ownership(
            session, job_id=job_id, lease_token=claim["lease_token"]) is None


def test_verify_ownership_rejects_past_budget_attempt():
    from jobqueue import config

    job_id = H.submit()
    claim = H.claim(job_id)
    H.age_open_attempt(job_id, config.JOB_TIMEOUT_SECONDS + 5)
    with db.new_session() as session:
        assert lifecycle.verify_ownership(
            session, job_id=job_id, lease_token=claim["lease_token"]) is None
