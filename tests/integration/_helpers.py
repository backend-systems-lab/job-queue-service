"""Shared helpers for lifecycle-level integration tests.

Importable by test modules because pytest puts this directory on sys.path
(prepend import mode); never imported on the host — the files that use it are
collect-ignored unless RUN_INTEGRATION=1.
"""

import uuid

from sqlalchemy import text

from jobqueue import db, lifecycle

EMAIL = {"to": "a@example.com", "subject": "subject", "body": "body"}


def submit(job_type="email", payload=None, priority=5, scheduled_at=None,
           idempotency_key=None) -> uuid.UUID:
    with db.new_session() as session, session.begin():
        view, _ = lifecycle.submit_job(
            session, job_type=job_type, payload=payload or dict(EMAIL),
            priority=priority, scheduled_at=scheduled_at,
            idempotency_key=idempotency_key)
    return uuid.UUID(view["job_id"])


def row(job_id, columns: str):
    """SELECT the given column list for one job (assertion helper)."""
    with db.new_session() as session:
        return session.execute(
            text(f"SELECT {columns} FROM jobs WHERE id = :id"),  # noqa: S608
            {"id": job_id}).one()


def ready_sequence(job_id):
    return row(job_id, "ready_sequence")[0]


def claim(job_id, worker_id="worker-1", lease_token=None, seq=None):
    token = lease_token or uuid.uuid4()
    if seq is None:
        seq = ready_sequence(job_id)
    with db.new_session() as session, session.begin():
        return lifecycle.claim_job(session, job_id=job_id, ready_sequence=seq,
                                   worker_id=worker_id, lease_token=token)


def promote(job_id) -> int:
    """Simulate the step-8 scheduler: a due SCHEDULED job becomes PENDING with
    a fresh ready_sequence (scheduled_at retained).  The scheduler only fires
    once the job is due, so a still-future scheduled_at is first rewound into
    the past — simulating the wait without sleeping."""
    with db.new_session() as session, session.begin():
        session.execute(text(
            "UPDATE jobs SET scheduled_at = "
            "clock_timestamp() - interval '1 millisecond' "
            "WHERE id = :id AND status = 'scheduled' "
            "AND scheduled_at > clock_timestamp()"), {"id": job_id})
        seq = lifecycle.next_ready_sequence(session)
        session.execute(text(
            "UPDATE jobs SET status = 'pending', ready_sequence = :seq, "
            "updated_at = clock_timestamp() "
            "WHERE id = :id AND status = 'scheduled'"),
            {"seq": seq, "id": job_id})
    return seq


def age_open_attempt(job_id, seconds: float) -> None:
    """Push the open attempt's start time into the past (budget tests)."""
    with db.new_session() as session, session.begin():
        session.execute(text(
            "UPDATE job_attempts "
            "SET started_at = started_at - make_interval(secs => :s) "
            "WHERE job_id = :id AND outcome IS NULL"),
            {"s": seconds, "id": job_id})


def expire_lease(job_id) -> None:
    with db.new_session() as session, session.begin():
        session.execute(text(
            "UPDATE jobs SET lease_expires_at = "
            "clock_timestamp() - interval '1 second' WHERE id = :id"),
            {"id": job_id})
