"""Job handlers: plain functions ``handle(payload, ctx) -> result dict``.

Handlers are pure simulation code, independent of the database, Redis, and
HTTP: everything they may touch arrives through ``JobContext`` (dependency
injection).  The only state door is ``ctx.report_progress``, which carries the
hard-lease ownership guard inside it — a handler *cannot* write state it does
not own, and a lost lease surfaces as ``lifecycle.OwnershipLost`` so the
handler aborts promptly.

Error contract: raise ``RetryableJobError`` for failures worth retrying within
the attempt budget, ``PermanentJobError`` for failures no retry can fix.  Any
other exception is treated as retryable by the worker (a bounded number of
wasted attempts beats permanently failing a job on a transient bug).
"""

import uuid
from dataclasses import dataclass
from typing import Callable


class RetryableJobError(Exception):
    """The attempt failed but a retry may succeed (messages must stay safe to
    store and display — no payload values)."""


class PermanentJobError(Exception):
    """No retry can fix this (same message rule)."""


@dataclass(frozen=True)
class JobContext:
    """Everything a handler may know or touch."""

    job_id: uuid.UUID
    attempt_no: int
    cycle: int
    report_progress: Callable[[int], None]
    # Test seam: replaces the webhook's default (random) outcome decider.
    webhook_decider: Callable[["JobContext"], bool] | None = None


# Imported after the names above exist (the submodules import them from here).
from jobqueue.handlers import batch, email, report, webhook  # noqa: E402

#: type -> handler function registry.
HANDLERS = {
    "email": email.handle,
    "webhook": webhook.handle,
    "report": report.handle,
    "batch": batch.handle,
}
