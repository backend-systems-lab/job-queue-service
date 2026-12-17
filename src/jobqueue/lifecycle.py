"""Guarded job state transitions.

Every transition the system performs lives in this module — the API and the
workers are thin callers.  Each function runs inside the caller's transaction
(`with db.new_session() as s, s.begin(): ...`) and acceptance is returned only
after that transaction commits.

This file grows step by step; this slice implements submission (transitions
new -> PENDING / new -> SCHEDULED) with idempotency.
"""

from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from jobqueue import config
from jobqueue.models import Job, JobLog, job_ready_seq


class SchedulingHorizonExceeded(ValueError):
    """scheduled_at lies further ahead than the configured horizon."""


def db_now(session: Session) -> datetime:
    """A fresh database clock reading — the only clock the system trusts."""
    return session.execute(text("SELECT clock_timestamp()")).scalar()


def next_ready_sequence(session: Session) -> int:
    """Allocate a fresh, never-reused queue-entry sequence (FIFO + fencing)."""
    return session.scalar(select(job_ready_seq.next_value()))


def job_view(job: Job) -> dict[str, Any]:
    """A plain snapshot of the public resource fields.

    Taken inside the transaction so callers never touch expired ORM attributes
    after commit.  Internal fields (ready_sequence, lease trio) stay internal.
    """
    return {
        "job_id": str(job.id),
        "type": job.type,
        "status": job.status,
        "priority": job.priority,
        "progress": job.progress,
        "attempt_count": job.attempt_count,
        "max_attempts": job.max_attempts,
        "manual_retry_count": job.manual_retry_count,
        "scheduled_at": job.scheduled_at,
        "created_at": job.created_at,
        "started_at": job.started_at,
        "completed_at": job.completed_at,
        "payload": job.payload,
        "result": job.result,
        "error": job.error,
    }


def submit_job(
    session: Session,
    *,
    job_type: str,
    payload: dict[str, Any],
    priority: int,
    scheduled_at: datetime | None,
    idempotency_key: str | None,
) -> tuple[dict[str, Any], bool]:
    """Transition 1/2: create a PENDING or SCHEDULED job, idempotently.

    Returns (job snapshot, created).  created=False means an idempotent
    replay: the existing job is returned and nothing new is written — no job
    row, no log entry.

    The job row and its 'submitted' log entry ride the same transaction; the
    API answers 202 only after the caller commits it.
    """
    now = db_now(session)

    if scheduled_at is not None:
        horizon = now + timedelta(days=config.SCHEDULE_HORIZON_DAYS)
        if scheduled_at > horizon:
            raise SchedulingHorizonExceeded(
                f"scheduled_at exceeds the {config.SCHEDULE_HORIZON_DAYS}-day "
                f"scheduling horizon")

    immediate = scheduled_at is None or scheduled_at <= now
    values: dict[str, Any] = {
        "type": job_type,
        "payload": payload,
        "priority": priority,
        "max_attempts": config.MAX_ATTEMPTS,
        "scheduled_at": scheduled_at,
        "idempotency_key": idempotency_key,
    }
    if immediate:
        values["status"] = "pending"
        values["ready_sequence"] = next_ready_sequence(session)
    else:
        values["status"] = "scheduled"

    statement = (
        pg_insert(Job)
        .values(**values)
        .on_conflict_do_nothing(index_elements=["idempotency_key"])
        .returning(Job)
    )
    job = session.scalars(statement).first()

    if job is not None:
        session.add(JobLog(job_id=job.id, level="info",
                           message="job submitted",
                           metadata_={"status": job.status}))
        return job_view(job), True

    # Conflict: the key exists (a concurrent in-flight insert blocks on the
    # unique index until it commits, then resolves here) — return the
    # original job, whatever the new payload said (documented semantics).
    existing = session.scalars(
        select(Job).where(Job.idempotency_key == idempotency_key)).one()
    return job_view(existing), False


def get_job(session: Session, job_id) -> dict[str, Any] | None:
    """The public view of one job, or None if it does not exist."""
    job = session.get(Job, job_id)
    return None if job is None else job_view(job)
