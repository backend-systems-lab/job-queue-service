"""Mock webhook delivery: 1–2 s of simulated work, 80/20 success/failure.

The URL is validated at submission and **never contacted** (the assignment
says simulate — and calling user-supplied URLs would be an SSRF hole).

Determinism: the outcome comes from a *decider* function.  The default is
random at the configured failure rate, with the ``WEBHOOK_FAIL_ATTEMPTS_BELOW``
hook forcing failures for early attempts (how the retry lifecycle is tested
end to end); tests may inject their own decider through the context.
"""

import random
# Bound per module so tests can stub this handler's delay in isolation.
from time import sleep

from jobqueue import config
from jobqueue.handlers import JobContext, RetryableJobError


def default_decider(ctx: JobContext) -> bool:
    """True = the simulated delivery succeeds."""
    if (config.WEBHOOK_FAIL_ATTEMPTS_BELOW
            and ctx.attempt_no < config.WEBHOOK_FAIL_ATTEMPTS_BELOW):
        return False
    return random.random() >= config.WEBHOOK_FAILURE_RATE


def handle(payload: dict, ctx: JobContext) -> dict:
    sleep(random.uniform(1.0, 2.0))
    decider = ctx.webhook_decider or default_decider
    if not decider(ctx):
        # All simulated webhook failures are retryable by design — the 20%
        # exists to exercise the retry path.
        raise RetryableJobError("simulated webhook delivery failure")
    return {"delivered": True, "status_code": 200}
