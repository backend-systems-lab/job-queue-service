"""Background maintenance service: one process, independent supervised threads.

This step runs the **publisher/reconciler**; the scheduler and reaper threads
join in step 8.  Each thread owns its resources per iteration (fresh, short
database sessions), logs and backs off on errors instead of dying, and exits
on the shared shutdown event.  Running two instances by accident stays
correct: publication is ZADD NX and every claim re-validates against
PostgreSQL — the duplicate instance only wastes scans.
"""

import signal
import sys
import threading

from sqlalchemy import text

from jobqueue import config, db, queue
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
        # step 8: scheduler and reaper threads join here
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return 0


if __name__ == "__main__":
    sys.exit(main())
