"""Mock email delivery: 1–3 s of simulated work, then a mock message id.

No email is ever sent; the recipient address is deliberately not echoed into
the result (the client already owns the payload)."""

import random
import uuid
# Bound per module (not `time.sleep`) so tests can stub this handler's delay
# without touching the shared time module.
from time import sleep

from jobqueue.handlers import JobContext


def handle(payload: dict, ctx: JobContext) -> dict:
    sleep(random.uniform(1.0, 3.0))
    return {"message_id": f"mock-{uuid.uuid4().hex[:12]}"}
