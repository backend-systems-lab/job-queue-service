"""Background maintenance service: one process, three supervised threads.

1. **Publisher/reconciler** — re-asserts PENDING rows into the Redis ready
   set (bounded traversal, ZADD NX).
2. **Scheduler** — promotes due SCHEDULED jobs to PENDING (one row per
   transaction, SKIP LOCKED).
3. **Reaper** — recovers PROCESSING jobs whose lease expired (same per-row
   pattern, through the shared failure transition).

Each thread owns its resources per iteration (fresh, short database
sessions), logs and backs off on errors instead of dying, and exits on the
shared shutdown event.  Running two instances by accident stays correct:
publication is ZADD NX, promotion/recovery are guarded per-row transactions,
and every claim re-validates against PostgreSQL — the duplicate instance only
wastes scans.
"""

import signal
import sys
import threading

from sqlalchemy import text

from jobqueue import config, db, lifecycle, queue
from jobqueue.jsonlog import setup_logging

logger = setup_logging("background", config.LOG_LEVEL)

_shutdown = threading.Event()


def _request_shutdown(signum, frame) -> None:
    _shutdown.set()


def publisher_tick(client) -> int:
    """One bounded traversal cycle over PENDING rows.

    The max ready_sequence is snapshotted first and the cursor walks up to it
    in batches — rows submitted *during* the cycle wait for the next tick, so
    sustained submissions can never keep the cycle from finishing (the
    wrap-on-short-batch variant could).  No database transaction or lock is
    held while Redis is written: each batch is read, its session closed, then
    published.  Returns how many members were actually added.
    """
    with db.new_session() as session:
        snapshot = session.execute(text(
            "SELECT COALESCE(max(ready_sequence), 0) FROM jobs "
            "WHERE status = 'pending'")).scalar()
    added, cursor = 0, 0
    while cursor < snapshot and not _shutdown.is_set():
        with db.new_session() as session:
            rows = session.execute(text(
                "SELECT ready_sequence, id, priority FROM jobs "
                "WHERE status = 'pending' AND ready_sequence > :cursor "
                "AND ready_sequence <= :snapshot "
                "ORDER BY ready_sequence ASC LIMIT :batch"),
                {"cursor": cursor, "snapshot": snapshot,
                 "batch": config.BATCH_SCAN_LIMIT}).all()
        if not rows:
            break
        cursor = rows[-1][0]
        added += queue.publish(client, rows)
    return added


def _scan_candidates(sql: str) -> list:
    """A plain, bounded, unlocked candidate scan (ids only); each candidate is
    then handled in its own short transaction, so a bad row fails alone.

    Honest limit: the scan always takes the first BATCH_SCAN_LIMIT rows in
    order, so if an entire batch consists of repeatedly locked or corrupted
    rows, later candidates wait — starvation is unlikely, not impossible.
    Fairer scanning (e.g. a rotating cursor) is a documented production
    enhancement, deliberately not implemented here."""
    with db.new_session() as session:
        return [row[0] for row in session.execute(
            text(sql), {"batch": config.BATCH_SCAN_LIMIT}).all()]


def scheduler_tick() -> int:
    """Promote due SCHEDULED jobs, oldest due first.  Returns promotions."""
    due = _scan_candidates(
        "SELECT id FROM jobs WHERE status = 'scheduled' "
        "AND scheduled_at <= clock_timestamp() "
        "ORDER BY scheduled_at ASC, id ASC LIMIT :batch")
    promoted = 0
    for job_id in due:
        if _shutdown.is_set():
            break
        try:
            with db.new_session() as session, session.begin():
                if lifecycle.promote_job_if_due(session, job_id=job_id):
                    promoted += 1
        except Exception:
            logger.error("promotion failed", exc_info=True,
                         extra={"event": "scheduler_row_error",
                                "job_id": str(job_id)})
    return promoted


def reaper_tick() -> int:
    """Recover PROCESSING jobs with expired leases.  Returns recoveries."""
    expired = _scan_candidates(
        "SELECT id FROM jobs WHERE status = 'processing' "
        "AND lease_expires_at <= clock_timestamp() "
        "ORDER BY lease_expires_at ASC, id ASC LIMIT :batch")
    recovered = 0
    for job_id in expired:
        if _shutdown.is_set():
            break
        try:
            with db.new_session() as session, session.begin():
                routed = lifecycle.recover_job_if_expired(session,
                                                          job_id=job_id)
            if routed is not None:
                recovered += 1
                logger.warning("expired lease recovered", extra={
                    "event": "lease_recovered", "job_id": str(job_id),
                    "status": routed["next_status"]})
        except Exception:
            # e.g. inconsistent attempt history: that row rolls back alone,
            # is reported, and the scan moves on (it will retry every tick —
            # a documented limitation, visible in the logs).
            logger.error("recovery failed", exc_info=True,
                         extra={"event": "reaper_row_error",
                                "job_id": str(job_id)})
    return recovered


def run_loop(name: str, interval: float, tick) -> None:
    """Generic supervised loop: run the tick, log failures with capped
    exponential backoff, never die, stop on shutdown."""
    failures = 0
    while not _shutdown.is_set():
        try:
            tick()
            failures = 0
            delay = interval
        except Exception:
            failures += 1
            delay = min(interval * (2 ** failures), 30.0)
            logger.error("maintenance tick failed", exc_info=True,
                         extra={"event": f"{name}_error"})
        _shutdown.wait(delay)
    logger.info("maintenance loop stopped", extra={"event": f"{name}_stopped"})


def main() -> int:
    config.validate()
    signal.signal(signal.SIGTERM, _request_shutdown)
    signal.signal(signal.SIGINT, _request_shutdown)
    client = queue.new_client()
    logger.info("background service started",
                extra={"event": "background_started"})
    threads = [
        threading.Thread(name="publisher", target=run_loop,
                         args=("publisher", config.PUBLISH_INTERVAL_SECONDS,
                               lambda: publisher_tick(client))),
        threading.Thread(name="scheduler", target=run_loop,
                         args=("scheduler", config.SCHEDULER_INTERVAL_SECONDS,
                               scheduler_tick)),
        threading.Thread(name="reaper", target=run_loop,
                         args=("reaper", config.REAPER_INTERVAL_SECONDS,
                               reaper_tick)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return 0


if __name__ == "__main__":
    sys.exit(main())
