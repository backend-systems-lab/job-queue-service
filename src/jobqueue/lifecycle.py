"""Guarded job state transitions.

Every transition the system performs lives in this module — the API and the
workers are thin callers.  Each function runs inside the caller's transaction
(`with db.new_session() as s, s.begin(): ...`) and acceptance is returned only
after that transaction commits.

This file grows step by step; this slice implements submission (transitions
new -> PENDING / new -> SCHEDULED) with idempotency, and the worker-side
transitions: claim, lease renewal, progress, completion, and the shared
failure transition.

Time-critical rule (the corrected claim protocol): row lock first, THEN a
fresh database clock reading, THEN the guarded write — predicates on time are
never evaluated before the lock is held.
"""

import uuid
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from jobqueue import config
from jobqueue.models import Job, JobAttempt, JobLog, job_ready_seq

#: Failure outcomes a *worker* may report through fail_job (the reaper's
#: 'worker_lost' goes through its own expired-lease path in the background
#: service).
WORKER_FAILURE_OUTCOMES = ("retryable_failure", "permanent_failure", "timeout")


class SchedulingHorizonExceeded(ValueError):
    """scheduled_at lies further ahead than the configured horizon."""


class OwnershipLost(Exception):
    """The caller no longer owns the job (status, token, or lease failed the
    guard).  The caller must perform no further state transitions for this
    job — recovery belongs to the reaper."""


class RuntimeBudgetExceeded(Exception):
    """The handler finished past the attempt's runtime budget while the lease
    is still valid.  Success may not be recorded late — the caller must record
    a timeout failure instead (late *failure* reporting stays permitted)."""


class InconsistentAttemptHistory(RuntimeError):
    """The open attempt row for the job's current (cycle, attempt_no) is
    missing or already closed.  Raised so the surrounding transaction rolls
    back instead of committing history that contradicts the job row."""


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


# --- API-side transitions and queries ----------------------------------------

#: Exactly the JobSummary columns — the list endpoint never retrieves
#: payload/result/error from PostgreSQL at all.
_SUMMARY_COLUMNS = (
    Job.id, Job.type, Job.status, Job.priority, Job.progress,
    Job.attempt_count, Job.max_attempts, Job.manual_retry_count,
    Job.scheduled_at, Job.created_at, Job.started_at, Job.completed_at,
)


def cancel_job(session: Session, *, job_id) -> tuple[str, dict[str, Any] | None]:
    """PENDING/SCHEDULED -> CANCELLED under the row lock.

    Returns (outcome, view): 'cancelled', 'already_cancelled' (idempotent
    repeat), 'not_found', or 'conflict' (any other state).  A cancelled
    pending job may still have a queue member in Redis — it self-rejects at
    the claim's status guard.
    """
    job, now = _locked_job(session, job_id)
    if job is None:
        return "not_found", None
    if job.status == "cancelled":
        return "already_cancelled", job_view(job)
    if job.status not in ("pending", "scheduled"):
        return "conflict", job_view(job)
    job.status = "cancelled"
    job.completed_at = now
    job.updated_at = now
    session.add(JobLog(job_id=job.id, level="info", message="job cancelled"))
    return "cancelled", job_view(job)


def manual_retry(session: Session, *, job_id) -> tuple[str, dict[str, Any] | None]:
    """FAILED -> PENDING: a fresh retry cycle requested by the operator.

    Returns (outcome, view): 'retried', 'not_found', 'conflict' (not FAILED —
    this is also what the loser of two concurrent retries sees after the row
    lock serializes them), or 'exhausted' (the configured manual-retry cap).

    Resets the cycle-specific fields — attempt count, progress, error, result,
    started/completed/scheduled timestamps — and allocates a fresh
    ready_sequence; the job id and the full attempt history are preserved
    (the new cycle number keeps attempt rows unique).
    """
    job, now = _locked_job(session, job_id)
    if job is None:
        return "not_found", None
    if job.status != "failed":
        return "conflict", job_view(job)
    if job.manual_retry_count >= config.MAX_MANUAL_RETRIES:
        return "exhausted", job_view(job)
    job.manual_retry_count += 1
    job.attempt_count = 0
    job.progress = 0
    job.error = None
    job.result = None
    job.started_at = None
    job.completed_at = None
    job.scheduled_at = None
    job.status = "pending"
    job.ready_sequence = next_ready_sequence(session)
    job.updated_at = now
    session.add(JobLog(job_id=job.id, level="info",
                       message="manual retry requested",
                       metadata_={"cycle": job.manual_retry_count}))
    return "retried", job_view(job)


def list_jobs(session: Session, *, status: str | None, job_type: str | None,
              limit: int, offset: int) -> tuple[int, list[dict[str, Any]]]:
    """Summaries with optional single-value filters, newest first.

    Stable order (created_at DESC, id DESC) resolves timestamp ties; offset
    pagination can still drift under concurrent inserts (documented).
    """
    filters = []
    if status is not None:
        filters.append(Job.status == status)
    if job_type is not None:
        filters.append(Job.type == job_type)
    total = session.execute(
        select(func.count()).select_from(Job).where(*filters)).scalar()
    rows = session.execute(
        select(*_SUMMARY_COLUMNS).where(*filters)
        .order_by(Job.created_at.desc(), Job.id.desc())
        .limit(limit).offset(offset)).all()
    items = [{
        "job_id": str(row.id),
        "type": row.type,
        "status": row.status,
        "priority": row.priority,
        "progress": row.progress,
        "attempt_count": row.attempt_count,
        "max_attempts": row.max_attempts,
        "manual_retry_count": row.manual_retry_count,
        "scheduled_at": row.scheduled_at,
        "created_at": row.created_at,
        "started_at": row.started_at,
        "completed_at": row.completed_at,
    } for row in rows]
    return total, items


# --- Maintenance transitions (scheduler / reaper, one row per transaction) ---


def promote_job_if_due(session: Session, *, job_id) -> bool:
    """SCHEDULED -> PENDING when due: fresh ready_sequence, scheduled_at
    retained (it stays the job's "latest not-before" timestamp).

    Per-row and SKIP LOCKED: a row someone else holds is simply not ours this
    tick.  Returns True when the promotion happened.
    """
    job = session.execute(
        select(Job).where(Job.id == job_id, Job.status == "scheduled")
        .with_for_update(skip_locked=True)
    ).scalar_one_or_none()
    if job is None:
        return False
    now = db_now(session)  # fresh clock after the row lock
    if job.scheduled_at > now:
        return False  # not due after all (clock re-check under the lock)
    job.status = "pending"
    job.ready_sequence = next_ready_sequence(session)
    job.updated_at = now
    session.add(JobLog(job_id=job.id, level="info", message="job promoted",
                       metadata_={"scheduled_at": job.scheduled_at.isoformat()}))
    return True


def recover_job_if_expired(session: Session, *, job_id) -> dict[str, Any] | None:
    """Reaper recovery: a PROCESSING job whose lease has expired.

    The complementary strict boundary to the worker predicate: workers write
    while lease_expires_at > now; recovery acts once lease_expires_at <= now —
    no instant satisfies both.  Routes through the shared failure core with
    outcome='worker_lost' (attempt closed, lease cleared, then backoff retry
    while the persisted budget allows, FAILED after).  Returns the routing
    dict, or None when there was nothing to recover.
    """
    job = session.execute(
        select(Job).where(Job.id == job_id, Job.status == "processing")
        .with_for_update(skip_locked=True)
    ).scalar_one_or_none()
    if job is None:
        return None
    now = db_now(session)  # fresh clock after the row lock
    if job.lease_expires_at > now:
        return None  # the worker is still alive and renewing
    return _finish_failed_attempt(
        session, job, now, outcome="worker_lost",
        error={"type": "worker_lost",
               "message": "lease expired; worker presumed dead"})


# --- Worker-side transitions -------------------------------------------------


def backoff_delay_seconds(failed_attempts: int) -> int:
    """Retry delay after the Nth failed attempt of a cycle (1-based):
    base * factor**(n-1) — with the defaults, 30 s then 120 s."""
    return config.BACKOFF_BASE_SECONDS * config.BACKOFF_FACTOR ** (failed_attempts - 1)


def _locked_job(session: Session, job_id) -> tuple[Job | None, datetime]:
    """Row-lock the job, then take a fresh clock reading — in that order."""
    job = session.execute(
        select(Job).where(Job.id == job_id).with_for_update()
    ).scalar_one_or_none()
    return job, db_now(session)


def _owned(job: Job | None, lease_token: uuid.UUID, now: datetime) -> bool:
    """The hard-lease ownership predicate for worker writes: PROCESSING, the
    caller's token, and a strictly unexpired lease (recovery uses <=)."""
    return (job is not None
            and job.status == "processing"
            and job.lease_token == lease_token
            and job.lease_expires_at is not None
            and job.lease_expires_at > now)


def _open_attempt(session: Session, job: Job) -> JobAttempt:
    """The job's current attempt row, which must exist and still be open."""
    attempt = session.execute(
        select(JobAttempt)
        .where(JobAttempt.job_id == job.id,
               JobAttempt.cycle == job.manual_retry_count,
               JobAttempt.attempt_no == job.attempt_count)
        .with_for_update()
    ).scalar_one_or_none()
    if attempt is None or attempt.outcome is not None:
        raise InconsistentAttemptHistory(
            f"open attempt row missing or already closed for job {job.id} "
            f"(cycle {job.manual_retry_count}, attempt {job.attempt_count})")
    return attempt


def claim_job(
    session: Session,
    *,
    job_id,
    ready_sequence: int,
    worker_id: str,
    lease_token: uuid.UUID,
) -> dict[str, Any] | None:
    """Transition PENDING -> PROCESSING: the atomic claim.

    ``lease_token`` is generated by the caller *before* the transaction so
    ownership stays verifiable even when the commit outcome is ambiguous.
    ``ready_sequence`` comes from the queue member; a mismatch marks the
    member stale and the claim is refused.  Returns the claim context, or
    None when any guard fails (the caller discards the member and moves on).
    """
    job, now = _locked_job(session, job_id)
    if (job is None
            or job.status != "pending"
            or job.ready_sequence != ready_sequence
            or (job.scheduled_at is not None and job.scheduled_at > now)
            or job.attempt_count >= job.max_attempts):
        return None

    job.status = "processing"
    job.worker_id = worker_id
    job.lease_token = lease_token
    job.lease_expires_at = now + timedelta(seconds=config.LEASE_SECONDS)
    job.attempt_count += 1
    job.progress = 0
    job.error = None  # the previous attempt's error stays visible until here
    job.started_at = job.started_at or now  # first claim of the current cycle
    job.updated_at = now

    session.add(JobAttempt(
        job_id=job.id, cycle=job.manual_retry_count,
        attempt_no=job.attempt_count, worker_id=worker_id,
        lease_token=lease_token, started_at=now))
    session.add(JobLog(
        job_id=job.id, level="info", message="job claimed",
        metadata_={"attempt_no": job.attempt_count,
                   "cycle": job.manual_retry_count,
                   "worker_id": worker_id}))
    return {
        "job_id": job.id,
        "type": job.type,
        "payload": job.payload,
        "attempt_no": job.attempt_count,
        "cycle": job.manual_retry_count,
        "max_attempts": job.max_attempts,
        "lease_token": lease_token,
        "lease_expires_at": job.lease_expires_at,
        "attempt_started_at": now,
    }


def renew_lease(session: Session, *, job_id,
                lease_token: uuid.UUID) -> tuple[datetime, datetime]:
    """Extend the lease (PROCESSING -> PROCESSING, guarded).

    Returns (now, new expiry) so the caller can also check its runtime budget
    without another query.  Deliberately does NOT touch updated_at: renewal is
    liveness, not state.  Raises OwnershipLost when the guard fails.
    """
    job, now = _locked_job(session, job_id)
    if not _owned(job, lease_token, now):
        raise OwnershipLost(f"lease renewal rejected for job {job_id}")
    job.lease_expires_at = now + timedelta(seconds=config.LEASE_SECONDS)
    return now, job.lease_expires_at


def report_progress(session: Session, *, job_id, lease_token: uuid.UUID,
                    progress: int) -> None:
    """Guarded progress update (PROCESSING -> PROCESSING).

    Raises OwnershipLost when the guard fails — the handler's signal to abort
    promptly instead of computing for a job it no longer owns.
    """
    job, now = _locked_job(session, job_id)
    if not _owned(job, lease_token, now):
        raise OwnershipLost(f"progress update rejected for job {job_id}")
    job.progress = max(config.PROGRESS_MIN,
                       min(config.PROGRESS_MAX, int(progress)))
    job.updated_at = now


def complete_job(session: Session, *, job_id, lease_token: uuid.UUID,
                 result: dict[str, Any]) -> None:
    """Transition PROCESSING -> COMPLETED (guarded CAS), all in one
    transaction: status, progress=100, result, error cleared, lease trio
    cleared, timestamps, attempt closed, log row.

    A completion arriving past the attempt's runtime budget is rejected with
    RuntimeBudgetExceeded while the lease is still valid — the caller records
    a timeout failure instead (success may not be late; failure may).
    """
    job, now = _locked_job(session, job_id)
    if not _owned(job, lease_token, now):
        raise OwnershipLost(f"completion rejected for job {job_id}")
    attempt = _open_attempt(session, job)
    deadline = attempt.started_at + timedelta(
        seconds=config.JOB_TIMEOUT_SECONDS)
    if now > deadline:
        raise RuntimeBudgetExceeded(
            f"job {job_id} finished past its runtime budget "
            f"({config.JOB_TIMEOUT_SECONDS}s from the attempt start)")

    job.status = "completed"
    job.progress = 100
    job.result = result
    job.error = None
    job.worker_id = None
    job.lease_token = None
    job.lease_expires_at = None
    job.completed_at = now
    job.updated_at = now
    attempt.finished_at = now
    attempt.outcome = "completed"
    session.add(JobLog(job_id=job.id, level="info", message="job completed",
                       metadata_={"attempt_no": attempt.attempt_no}))


def fail_job(session: Session, *, job_id, lease_token: uuid.UUID,
             outcome: str, error: dict[str, Any]) -> dict[str, Any]:
    """The shared failure transition, worker-side caller.

    Requires valid ownership (an expired worker may not report even a timeout;
    the reaper owns recovery then).  ``outcome`` is one of
    WORKER_FAILURE_OUTCOMES.  Routing: permanent failures become FAILED
    immediately; retryable failures and timeouts consume the persisted attempt
    budget — SCHEDULED with backoff while attempts remain, FAILED after.
    Returns {"next_status": ..., "scheduled_at": ...}.
    """
    if outcome not in WORKER_FAILURE_OUTCOMES:
        raise ValueError(f"not a worker failure outcome: {outcome!r}")
    job, now = _locked_job(session, job_id)
    if not _owned(job, lease_token, now):
        raise OwnershipLost(f"failure transition rejected for job {job_id}")
    return _finish_failed_attempt(session, job, now,
                                  outcome=outcome, error=error)


def _finish_failed_attempt(session: Session, job: Job, now: datetime, *,
                           outcome: str, error: dict[str, Any] | None,
                           ) -> dict[str, Any]:
    """Close the current attempt and route the job (the shared core; the
    step-8 reaper reuses it with its expired-lease predicate and
    outcome='worker_lost').  Rides the caller's transaction."""
    attempt = _open_attempt(session, job)
    attempt.finished_at = now
    attempt.outcome = outcome
    attempt.error = error

    job.worker_id = None
    job.lease_token = None
    job.lease_expires_at = None
    job.error = error  # retained until the next claim clears it
    job.updated_at = now

    retryable = outcome != "permanent_failure"
    if retryable and job.attempt_count < job.max_attempts:
        delay = backoff_delay_seconds(job.attempt_count)
        job.status = "scheduled"
        job.scheduled_at = now + timedelta(seconds=delay)
        log_level, next_status = "warning", "scheduled"
        metadata = {"outcome": outcome, "attempt_no": attempt.attempt_no,
                    "next_status": next_status,
                    "retry_delay_seconds": delay}
    else:
        job.status = "failed"
        job.completed_at = now
        log_level, next_status = "error", "failed"
        metadata = {"outcome": outcome, "attempt_no": attempt.attempt_no,
                    "next_status": next_status}
    session.add(JobLog(job_id=job.id, level=log_level,
                       message="attempt failed", metadata_=metadata))
    return {"next_status": next_status, "scheduled_at": job.scheduled_at}


def verify_ownership(session: Session, *, job_id,
                     lease_token: uuid.UUID) -> dict[str, Any] | None:
    """Confirm ownership on a fresh session before the handler starts (also
    resolves an ambiguous claim commit).  Read-only: status + token +
    unexpired lease + open attempt within its runtime budget.  Returns the
    claim context, or None — and the handler must then never start."""
    job = session.get(Job, job_id)
    now = db_now(session)  # clock read after the row read: conservative
    if not _owned(job, lease_token, now):
        return None
    attempt = session.execute(
        select(JobAttempt).where(
            JobAttempt.job_id == job.id,
            JobAttempt.cycle == job.manual_retry_count,
            JobAttempt.attempt_no == job.attempt_count)
    ).scalar_one_or_none()
    if attempt is None or attempt.outcome is not None:
        return None
    if now > attempt.started_at + timedelta(seconds=config.JOB_TIMEOUT_SECONDS):
        return None
    return {
        "job_id": job.id,
        "type": job.type,
        "payload": job.payload,
        "attempt_no": job.attempt_count,
        "cycle": job.manual_retry_count,
        "max_attempts": job.max_attempts,
        "lease_token": lease_token,
        "lease_expires_at": job.lease_expires_at,
        "attempt_started_at": attempt.started_at,
    }
