"""Mock report generation: 3–5 s of simulated work, then a mock file URL.

The report name is slug-validated at submission, so embedding it in the mock
URL is safe; no file is ever written."""

import random
# Bound per module so tests can stub this handler's delay in isolation.
from time import sleep

from jobqueue.handlers import JobContext


def handle(payload: dict, ctx: JobContext) -> dict:
    sleep(random.uniform(3.0, 5.0))
    return {"file_url": (f"https://files.example.com/reports/"
                         f"{payload['report_name']}-{ctx.job_id}.pdf")}
