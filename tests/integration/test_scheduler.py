"""Scheduler: due SCHEDULED jobs become PENDING with a fresh ready_sequence,
oldest due first, one row per transaction, locked rows skipped."""

from datetime import timedelta

import pytest
from sqlalchemy import select, text

import _helpers as H
from jobqueue import background, db, lifecycle
from jobqueue.models import Job


@pytest.fixture(autouse=True)
def _clean(clean_db):
    yield


def _scheduled(days=-1):
    """A SCHEDULED job due `days` from now (negative = already due)."""
    with db.new_session() as session:
        when = lifecycle.db_now(session) + timedelta(days=days)
    job_id = H.submit(scheduled_at=when) if days > 0 else None
    if job_id is None:
        # A past scheduled_at submits as PENDING, so build the due case the
        # way it really arises: a future schedule whose time is then reached
        # (simulated by rewinding, as in the other time-manipulation helpers).
        job_id = H.submit(scheduled_at=when + timedelta(days=2))
        with db.new_session() as session, session.begin():
            session.execute(text(
                "UPDATE jobs SET scheduled_at = clock_timestamp() - "
                "make_interval(secs => 1) WHERE id = :id"), {"id": job_id})
    return job_id


def test_promotes_due_job_with_fresh_sequence_and_retained_scheduled_at():
    job_id = _scheduled()
    assert background.scheduler_tick() == 1
    status, seq, scheduled_at = H.row(job_id,
                                      "status, ready_sequence, scheduled_at")
    assert status == "pending"
    assert seq is not None
    assert scheduled_at is not None  # retained: the latest not-before time
    with db.new_session() as session:
        messages = session.execute(text(
            "SELECT message FROM job_logs WHERE job_id = :id ORDER BY id"),
            {"id": job_id}).scalars().all()
    assert "job promoted" in messages


def test_leaves_future_jobs_alone():
    _scheduled(days=1)
    assert background.scheduler_tick() == 0


def test_oldest_due_first():
    later = _scheduled()
    earlier = _scheduled()
    with db.new_session() as session, session.begin():
        session.execute(text(
            "UPDATE jobs SET scheduled_at = scheduled_at - "
            "make_interval(secs => 60) WHERE id = :id"), {"id": earlier})
    assert background.scheduler_tick() == 2
    # Promotion order shows in the allocated sequences: older due = lower seq.
    assert H.ready_sequence(earlier) < H.ready_sequence(later)


def test_locked_row_is_skipped_then_caught_next_tick():
    job_id = _scheduled()
    blocker = db.new_session()
    try:
        blocker.execute(select(Job).where(Job.id == job_id).with_for_update())
        assert background.scheduler_tick() == 0  # skipped, no error, no wait
    finally:
        blocker.rollback()
        blocker.close()
    assert background.scheduler_tick() == 1  # caught on the next tick
