"""Reaper: expired leases are recovered through the shared failure transition
(worker_lost), per row, with the strict complementary lease boundary — and the
recovered job's old worker stays fenced after a real re-claim."""

import pytest
from sqlalchemy import text

import _helpers as H
from jobqueue import background, db, lifecycle, queue


@pytest.fixture(autouse=True)
def _clean(clean_db):
    yield


def _attempts(job_id):
    with db.new_session() as session:
        return session.execute(text(
            "SELECT attempt_no, outcome, lease_token FROM job_attempts "
            "WHERE job_id = :id ORDER BY cycle, attempt_no"),
            {"id": job_id}).all()


def test_recovers_expired_lease_to_scheduled_with_backoff():
    job_id = H.submit()
    H.claim(job_id)
    H.expire_lease(job_id)

    assert background.reaper_tick() == 1

    (status, scheduled_at, updated_at, worker, token, error
     ) = H.row(job_id, "status, scheduled_at, updated_at, worker_id, "
                       "lease_token, error")
    assert status == "scheduled"  # budget left: retry with backoff
    assert (scheduled_at - updated_at).total_seconds() == \
        lifecycle.backoff_delay_seconds(1)
    assert worker is None and token is None
    assert error["type"] == "worker_lost"
    assert [(no, outcome) for no, outcome, _ in _attempts(job_id)] == \
        [(1, "worker_lost")]


def test_exhausted_budget_recovers_to_failed():
    job_id = H.submit()
    with db.new_session() as session, session.begin():
        session.execute(text(
            "UPDATE jobs SET max_attempts = 1 WHERE id = :id"), {"id": job_id})
    H.claim(job_id)
    H.expire_lease(job_id)
    assert background.reaper_tick() == 1
    status, completed_at = H.row(job_id, "status, completed_at")
    assert status == "failed" and completed_at is not None


def test_unexpired_lease_is_untouched():
    job_id = H.submit()
    H.claim(job_id)  # fresh lease, strictly in the future
    assert background.reaper_tick() == 0
    assert H.row(job_id, "status")[0] == "processing"


def test_poisoned_row_does_not_block_other_recoveries():
    poisoned = H.submit()
    healthy = H.submit()
    for job_id in (poisoned, healthy):
        H.claim(job_id)
        H.expire_lease(job_id)
    with db.new_session() as session, session.begin():
        session.execute(text(
            "DELETE FROM job_attempts WHERE job_id = :id"), {"id": poisoned})

    assert background.reaper_tick() == 1  # the healthy one

    assert H.row(healthy, "status")[0] == "scheduled"
    # The poisoned row rolled back alone and is still visibly stuck —
    # a documented limitation, surfaced by the reaper_row_error log.
    assert H.row(poisoned, "status")[0] == "processing"


def test_real_recovery_reclaim_fences_the_dead_worker():
    """The crash-recovery story with the real reaper (the fencing tests in
    test_fencing.py use a direct SQL simulation instead)."""
    job_id = H.submit()
    claim_a = H.claim(job_id, worker_id="worker-a")
    H.expire_lease(job_id)

    assert background.reaper_tick() == 1  # -> scheduled (+backoff)
    H.promote(job_id)                     # scheduler, compressed in time
    client = queue.new_client()
    try:
        client.delete(queue.READY_SET)
        background.publisher_tick(client)
        popped = queue.pop(client)
    finally:
        client.delete(queue.READY_SET)
        client.close()
    assert popped[1] == job_id

    claim_b = H.claim(job_id, worker_id="worker-b", seq=popped[0])
    assert claim_b is not None and claim_b["attempt_no"] == 2
    assert claim_b["lease_token"] != claim_a["lease_token"]

    # The dead worker's late completion is fenced; the new owner's lands.
    with pytest.raises(lifecycle.OwnershipLost):
        with db.new_session() as session, session.begin():
            lifecycle.complete_job(session, job_id=job_id,
                                   lease_token=claim_a["lease_token"],
                                   result={"message_id": "zombie"})
    with db.new_session() as session, session.begin():
        lifecycle.complete_job(session, job_id=job_id,
                               lease_token=claim_b["lease_token"],
                               result={"message_id": "fresh"})
    assert H.row(job_id, "status, result") == \
        ("completed", {"message_id": "fresh"})
    assert [(no, outcome) for no, outcome, _ in _attempts(job_id)] == \
        [(1, "worker_lost"), (2, "completed")]
