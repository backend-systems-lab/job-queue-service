"""Batch processing: simulated per-item work with real progress reporting.

Progress goes through ``ctx.report_progress`` — the guarded ownership door —
at increments of at least ``BATCH_PROGRESS_STEP_PERCENT`` (and at the end), so
a fenced batch learns it lost ownership mid-run: ``OwnershipLost`` propagates
out and the handler aborts promptly instead of grinding to the finish.

A retried batch restarts from item 0 by design (progress is reset at every
claim); items are opaque simulation units and never fail individually.
"""

# Bound per module so tests can stub this handler's delay in isolation.
from time import sleep

from jobqueue import config
from jobqueue.handlers import JobContext


def handle(payload: dict, ctx: JobContext) -> dict:
    items = payload["items"]
    total = len(items)
    reported = 0
    for index in range(1, total + 1):
        sleep(config.BATCH_ITEM_DELAY_SECONDS)
        percent = (index * 100) // total
        if (percent - reported >= config.BATCH_PROGRESS_STEP_PERCENT
                or index == total):
            ctx.report_progress(percent)  # raises OwnershipLost when fenced
            reported = percent
    return {"processed": total, "total": total}
