"""Worker process: pop -> claim -> verify -> handle -> complete/fail.

One job at a time per worker (scale by adding worker containers).  While a
handler runs in the main thread, a renewal thread keeps the lease alive on its
own database session and enforces the runtime budget; the two coordinate
through a *finishing* flag so normal completion never looks like a fencing
event.

Fencing policy (uniform): any ownership loss ends the process with a distinct
exit code after a structured log line — a worker that lost a lease was too
slow to trust, and `restart: always` brings a fresh one.  The forced exit is
how a *stuck* handler is ultimately bounded: the renewal thread records the
timeout while the lease is still valid, then stops the process (the 300 s
budget is a runtime budget, not a guaranteed physical termination deadline —
the exit happens at the next renewal tick after the deadline).
"""

import json
import os
import signal
import socket
import sys
import threading
import time
import uuid
from datetime import timedelta

import redis as redis_lib

from jobqueue import config, db, lifecycle, queue, schemas
from jobqueue.handlers import (HANDLERS, JobContext, PermanentJobError,
                               RetryableJobError)
from jobqueue.jsonlog import setup_logging

logger = setup_logging("worker", config.LOG_LEVEL)

EXIT_OWNERSHIP_LOST = 3
EXIT_TIMEOUT = 4
# A transient database error during the final state write: the worker exits
# in a controlled way (structured log, distinct code) and leaves the still-
# leased job to expire and be recovered by the reaper — no retry machinery.
EXIT_DB_ERROR = 5

_shutdown = threading.Event()


def _request_shutdown(signum, frame) -> None:
    _shutdown.set()


def _fatal(exit_code: int, event: str, **context) -> None:
    """Structured log, then end the process (never silently).  Injectable so
    tests can record the call instead of dying."""
    logger.error("worker exiting", extra={"event": event, **context})
    os._exit(exit_code)


class RenewalThread(threading.Thread):
    """Keeps the lease alive and enforces the runtime deadline.

    Outcomes: 'finished' (main thread set the finishing flag — normal),
    'deadline' (budget exceeded: the timeout failure was recorded here while
    the lease was still valid, then on_fatal fired), 'lost' (fencing: no
    transition attempted, on_fatal fired).  Transient database errors are
    logged and retried on the next tick — the lease window tolerates missed
    renewals (renew < lease/3).
    """

    def __init__(self, claim: dict, on_fatal=_fatal):
        super().__init__(daemon=True, name="lease-renewal")
        self._claim = claim
        self._on_fatal = on_fatal
        self.finishing = threading.Event()
        self.outcome = "running"

    def run(self) -> None:
        job_id = self._claim["job_id"]
        token = self._claim["lease_token"]
        deadline = (self._claim["attempt_started_at"]
                    + timedelta(seconds=config.JOB_TIMEOUT_SECONDS))
        log_ctx = {"job_id": str(job_id), "attempt": self._claim["attempt_no"]}

        while not self.finishing.wait(config.LEASE_RENEW_SECONDS):
            try:
                with db.new_session() as session, session.begin():
                    now, _expiry = lifecycle.renew_lease(
                        session, job_id=job_id, lease_token=token)
            except lifecycle.OwnershipLost:
                self.outcome = "lost"
                self._on_fatal(EXIT_OWNERSHIP_LOST, "ownership_lost",
                               where="renewal", **log_ctx)
                return
            except Exception:
                # Bounded by the engine's connect/statement timeouts; the
                # next tick retries.  If the lease runs out meanwhile, the
                # guard above turns this into a clean ownership loss.
                logger.warning("lease renewal error", exc_info=True,
                               extra={"event": "renewal_error", **log_ctx})
                continue
            if now >= deadline:
                self.outcome = "deadline"
                self._record_timeout(job_id, token, log_ctx)
                self._on_fatal(EXIT_TIMEOUT, "runtime_budget_exceeded",
                               **log_ctx)
                return
        self.outcome = "finished"

    def _record_timeout(self, job_id, token, log_ctx) -> None:
        """The handler is stuck past its budget but the lease is valid: record
        the timeout through the shared failure transition."""
        try:
            with db.new_session() as session, session.begin():
                lifecycle.fail_job(
                    session, job_id=job_id, lease_token=token,
                    outcome="timeout",
                    error={"type": "timeout",
                           "message": "runtime budget exceeded"})
        except lifecycle.OwnershipLost:
            pass  # recovery already happened elsewhere — nothing to write
        except Exception:
            logger.error("failed to record timeout", exc_info=True,
                         extra={"event": "timeout_record_error", **log_ctx})


def _result_is_valid(result) -> bool:
    """Completion results must be JSON-compatible dicts (the JSONB column's
    shape); anything else is a handler bug — a permanent failure."""
    if not isinstance(result, dict):
        return False
    try:
        json.dumps(result)
    except (TypeError, ValueError):
        return False
    return True


def _revalidated_payload(claim: dict):
    """Worker-side payload re-validation after the claim committed (no lock is
    held while this runs).  None means permanently invalid."""
    schema = schemas.SCHEMAS.get(claim["type"])
    if schema is None:
        return None
    try:
        return schema.model_validate(claim["payload"]).model_dump(mode="json")
    except Exception:
        return None


def _fail(job_id, token, outcome: str, error: dict, on_fatal, log_ctx) -> str:
    try:
        with db.new_session() as session, session.begin():
            routed = lifecycle.fail_job(session, job_id=job_id,
                                        lease_token=token, outcome=outcome,
                                        error=error)
    except lifecycle.OwnershipLost:
        on_fatal(EXIT_OWNERSHIP_LOST, "ownership_lost",
                 where="failure_write", **log_ctx)
        return "ownership_lost"
    except Exception:
        # Transient database failure at the final write: nothing was recorded,
        # the lease is left to expire and the reaper recovers the job.
        logger.error("final state write failed", exc_info=True,
                     extra={"event": "final_write_error",
                            "where": "failure_write", **log_ctx})
        on_fatal(EXIT_DB_ERROR, "final_write_failed",
                 where="failure_write", **log_ctx)
        return "db_error"
    logger.warning("attempt failed", extra={
        "event": "attempt_failed", "status": routed["next_status"],
        "error_code": error.get("type"), **log_ctx})
    return outcome


def execute_claim(claim: dict, *, on_fatal=_fatal) -> str:
    """Run one claimed job to its transition; returns the outcome label.

    The claim is already confirmed ownership (a committed claim transaction,
    or verify_ownership after an ambiguous commit) — the handler may start.
    """
    job_id, token = claim["job_id"], claim["lease_token"]
    log_ctx = {"job_id": str(job_id), "job_type": claim["type"],
               "attempt": claim["attempt_no"], "cycle": claim["cycle"]}

    payload = _revalidated_payload(claim)
    if payload is None:
        return _fail(job_id, token, "permanent_failure",
                     {"type": "InvalidPayload",
                      "message": "payload failed re-validation"},
                     on_fatal, log_ctx)

    def report_progress(percent: int) -> None:
        with db.new_session() as session, session.begin():
            lifecycle.report_progress(session, job_id=job_id,
                                      lease_token=token, progress=percent)

    context = JobContext(job_id=job_id, attempt_no=claim["attempt_no"],
                         cycle=claim["cycle"],
                         report_progress=report_progress)
    renewal = RenewalThread(claim, on_fatal=on_fatal)
    renewal.start()

    outcome, result, error = None, None, None
    started = time.monotonic()
    try:
        result = HANDLERS[claim["type"]](payload, context)
        outcome = "completed"
    except lifecycle.OwnershipLost:
        renewal.finishing.set()
        renewal.join()
        on_fatal(EXIT_OWNERSHIP_LOST, "ownership_lost",
                 where="handler_progress", **log_ctx)
        return "ownership_lost"
    except PermanentJobError as exc:
        outcome, error = "permanent_failure", {
            "type": "PermanentJobError", "message": str(exc)}
    except RetryableJobError as exc:
        outcome, error = "retryable_failure", {
            "type": "RetryableJobError", "message": str(exc)}
    except Exception as exc:
        # Unexpected bug: retryable within the budget.  The exception message
        # may carry payload values — store the type only.
        outcome, error = "retryable_failure", {
            "type": type(exc).__name__, "message": "unhandled exception"}

    # Coordinate: the renewal thread stops *before* the final write, so a
    # successful run can never race its own renewal into a fencing event.
    renewal.finishing.set()
    renewal.join()
    if renewal.outcome != "finished":
        # 'deadline' already recorded a timeout; 'lost' already logged.  With
        # the real on_fatal this line is unreachable (the process is gone).
        return "timeout" if renewal.outcome == "deadline" else "ownership_lost"

    duration_ms = int((time.monotonic() - started) * 1000)
    if outcome == "completed":
        if not _result_is_valid(result):
            return _fail(job_id, token, "permanent_failure",
                         {"type": "InvalidResult",
                          "message": "handler result is not a JSON dict"},
                         on_fatal, log_ctx)
        try:
            with db.new_session() as session, session.begin():
                lifecycle.complete_job(session, job_id=job_id,
                                       lease_token=token, result=result)
        except lifecycle.RuntimeBudgetExceeded:
            # Late success may not be recorded; the lease is still valid, so
            # the timeout goes through the shared failure transition.
            return _fail(job_id, token, "timeout",
                         {"type": "timeout",
                          "message": "runtime budget exceeded"},
                         on_fatal, log_ctx)
        except lifecycle.OwnershipLost:
            on_fatal(EXIT_OWNERSHIP_LOST, "ownership_lost",
                     where="completion_write", **log_ctx)
            return "ownership_lost"
        except Exception:
            # Same policy as _fail: controlled exit, recovery via the reaper.
            logger.error("final state write failed", exc_info=True,
                         extra={"event": "final_write_error",
                                "where": "completion_write", **log_ctx})
            on_fatal(EXIT_DB_ERROR, "final_write_failed",
                     where="completion_write", **log_ctx)
            return "db_error"
        logger.info("job completed", extra={
            "event": "job_completed", "duration_ms": duration_ms, **log_ctx})
        return "completed"

    return _fail(job_id, token, outcome, error, on_fatal, log_ctx)


def claim_popped_member(popped, worker_id: str):
    """Claim a popped member; resolves an ambiguous commit before any handler
    may start (never run a handler without confirmed ownership)."""
    ready_sequence, job_id = popped
    token = uuid.uuid4()  # generated before the transaction, survives ambiguity
    try:
        with db.new_session() as session, session.begin():
            return lifecycle.claim_job(session, job_id=job_id,
                                       ready_sequence=ready_sequence,
                                       worker_id=worker_id, lease_token=token)
    except Exception:
        # Commit outcome unknown (e.g. the connection died mid-commit):
        # re-read with a fresh session.  Owned -> proceed; else the member is
        # simply lost to us (the reconciler republishes if it is still due).
        logger.warning("claim commit ambiguous — verifying", exc_info=True,
                       extra={"event": "claim_ambiguous",
                              "job_id": str(job_id)})
        with db.new_session() as session:
            return lifecycle.verify_ownership(session, job_id=job_id,
                                              lease_token=token)


def main() -> int:
    config.validate()
    worker_id = f"{socket.gethostname()}-{os.getpid()}"
    signal.signal(signal.SIGTERM, _request_shutdown)
    signal.signal(signal.SIGINT, _request_shutdown)
    logger.info("worker started", extra={"event": "worker_started",
                                         "worker_id": worker_id})
    client = queue.new_client()
    redis_backoff = 1.0
    while not _shutdown.is_set():
        try:
            popped = queue.pop(client)
            redis_backoff = 1.0
        except (redis_lib.RedisError, OSError):
            logger.warning("redis unavailable", exc_info=True,
                           extra={"event": "redis_unavailable"})
            _shutdown.wait(redis_backoff)
            redis_backoff = min(redis_backoff * 2, 30.0)  # capped reconnect
            continue
        if popped is None:
            continue  # pop timeout: just a shutdown check
        if _shutdown.is_set():
            # Graceful shutdown finishes the *current* job but never starts a
            # new one.  Dropping the popped member is the designed pop-to-claim
            # loss: the reconciler republishes it within a tick.
            logger.info("shutdown: dropping popped member",
                        extra={"event": "shutdown_drop",
                               "job_id": str(popped[1])})
            break
        try:
            claim = claim_popped_member(popped, worker_id)
        except Exception:
            logger.error("claim failed", exc_info=True,
                         extra={"event": "claim_error",
                                "job_id": str(popped[1])})
            continue
        if claim is None:
            continue  # stale member or lost race — discard and move on
        execute_claim(claim)
    logger.info("worker stopped", extra={"event": "worker_stopped",
                                         "worker_id": worker_id})
    return 0


if __name__ == "__main__":
    sys.exit(main())
