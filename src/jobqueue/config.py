"""Central configuration.

Every environment variable the system reads is defined here and nowhere else.
``load()`` reads the environment into module globals (with sensible defaults,
so the system runs with no .env file at all) and rejects values of the wrong
type; ``validate()`` rejects values outside their allowed ranges.  Services
call ``load()`` + ``validate()`` at startup and refuse to start on invalid
configuration.  Tests pass an explicit dict to ``load()`` instead of the real
environment.
"""

import math
import os
from typing import Mapping

# --- Fixed constants (deliberately not configurable) -------------------------

PRIORITY_MIN = 1
PRIORITY_MAX = 10
PRIORITY_DEFAULT = 5

PROGRESS_MIN = 0
PROGRESS_MAX = 100

# --- Configurable values (set by load(); these are the defaults) -------------

DATABASE_URL = "postgresql+psycopg://jobqueue:jobqueue@postgres:5432/jobqueue"
REDIS_URL = "redis://redis:6379/0"

MAX_ATTEMPTS = 3                  # automatic attempts per retry cycle
MAX_MANUAL_RETRIES = 3            # manual retry cycles after FAILED

LEASE_SECONDS = 30                # ownership lease duration
LEASE_RENEW_SECONDS = 5           # renewal interval (must be < LEASE_SECONDS / 3)
JOB_TIMEOUT_SECONDS = 300         # runtime budget per attempt (not a kill deadline)

BACKOFF_BASE_SECONDS = 30         # retry delay after the 1st failed attempt
BACKOFF_FACTOR = 4                # multiplier per subsequent failed attempt

PUBLISH_INTERVAL_SECONDS = 1.0    # publisher tick (target, not a guarantee)
SCHEDULER_INTERVAL_SECONDS = 1.0  # scheduler tick
REAPER_INTERVAL_SECONDS = 5.0     # reaper tick
BZPOPMAX_TIMEOUT_SECONDS = 2      # worker blocking-pop timeout (shutdown check)
BATCH_SCAN_LIMIT = 100            # max rows per maintenance-loop batch

PAGE_SIZE_DEFAULT = 20
PAGE_SIZE_MAX = 100
MAX_PAYLOAD_BYTES = 1_048_576     # 1 MiB request/payload cap
IDEMPOTENCY_KEY_MAX_LENGTH = 128
SCHEDULE_HORIZON_DAYS = 365       # max future scheduling distance

WEBHOOK_FAILURE_RATE = 0.2        # simulated webhook failure probability
WEBHOOK_FAIL_ATTEMPTS_BELOW = 0   # test hook: fail while attempt_no < N (0 = off)
BATCH_ITEM_DELAY_SECONDS = 0.05   # simulated per-item work in batch jobs
BATCH_PROGRESS_STEP_PERCENT = 5   # minimum progress change worth reporting

DB_CONNECT_TIMEOUT_SECONDS = 5
DB_STATEMENT_TIMEOUT_MS = 10_000

LOG_LEVEL = "INFO"

_ALLOWED_LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")

# (name, type) for every configurable value above
_SPEC: dict[str, type] = {
    "DATABASE_URL": str,
    "REDIS_URL": str,
    "MAX_ATTEMPTS": int,
    "MAX_MANUAL_RETRIES": int,
    "LEASE_SECONDS": int,
    "LEASE_RENEW_SECONDS": int,
    "JOB_TIMEOUT_SECONDS": int,
    "BACKOFF_BASE_SECONDS": int,
    "BACKOFF_FACTOR": int,
    "PUBLISH_INTERVAL_SECONDS": float,
    "SCHEDULER_INTERVAL_SECONDS": float,
    "REAPER_INTERVAL_SECONDS": float,
    "BZPOPMAX_TIMEOUT_SECONDS": int,
    "BATCH_SCAN_LIMIT": int,
    "PAGE_SIZE_DEFAULT": int,
    "PAGE_SIZE_MAX": int,
    "MAX_PAYLOAD_BYTES": int,
    "IDEMPOTENCY_KEY_MAX_LENGTH": int,
    "SCHEDULE_HORIZON_DAYS": int,
    "WEBHOOK_FAILURE_RATE": float,
    "WEBHOOK_FAIL_ATTEMPTS_BELOW": int,
    "BATCH_ITEM_DELAY_SECONDS": float,
    "BATCH_PROGRESS_STEP_PERCENT": int,
    "DB_CONNECT_TIMEOUT_SECONDS": int,
    "DB_STATEMENT_TIMEOUT_MS": int,
    "LOG_LEVEL": str,
}

_DEFAULTS = {name: globals()[name] for name in _SPEC}


def _parse(name: str, raw: str, kind: type, errors: list[str]):
    """Parse one raw string; append a clear message to *errors* on failure."""
    raw = raw.strip()
    if kind is str:
        if not raw:
            errors.append(f"{name}: value must not be empty")
            return None
        return raw
    if kind is int:
        try:
            return int(raw)
        except ValueError:
            errors.append(f"{name}: expected an integer, got {raw!r}")
            return None
    # float
    try:
        value = float(raw)
    except ValueError:
        errors.append(f"{name}: expected a number, got {raw!r}")
        return None
    if not math.isfinite(value):
        errors.append(f"{name}: must be a finite number, got {raw!r}")
        return None
    return value


def load(environ: Mapping[str, str] | None = None) -> None:
    """(Re)read configuration into module globals.

    Unset variables keep their defaults.  Raises ValueError listing *all*
    type-invalid variables at once.
    """
    env = os.environ if environ is None else environ
    errors: list[str] = []
    values: dict[str, object] = {}
    for name, kind in _SPEC.items():
        raw = env.get(name)
        if raw is None:
            values[name] = _DEFAULTS[name]
        else:
            parsed = _parse(name, raw, kind, errors)
            if parsed is not None:
                values[name] = parsed
    if errors:
        raise ValueError("invalid configuration:\n  " + "\n  ".join(errors))
    globals().update(values)


def validate() -> None:
    """Check all value ranges; raises ValueError listing *all* violations."""
    errors: list[str] = []

    def check(condition: bool, message: str) -> None:
        if not condition:
            errors.append(message)

    check(MAX_ATTEMPTS >= 1, f"MAX_ATTEMPTS must be >= 1, got {MAX_ATTEMPTS}")
    check(MAX_MANUAL_RETRIES >= 0,
          f"MAX_MANUAL_RETRIES must be >= 0, got {MAX_MANUAL_RETRIES}")
    check(LEASE_SECONDS > 0, f"LEASE_SECONDS must be > 0, got {LEASE_SECONDS}")
    check(LEASE_RENEW_SECONDS > 0,
          f"LEASE_RENEW_SECONDS must be > 0, got {LEASE_RENEW_SECONDS}")
    check(LEASE_RENEW_SECONDS < LEASE_SECONDS / 3,
          f"LEASE_RENEW_SECONDS ({LEASE_RENEW_SECONDS}) must be < "
          f"LEASE_SECONDS/3 ({LEASE_SECONDS}/3)")
    check(JOB_TIMEOUT_SECONDS > 0,
          f"JOB_TIMEOUT_SECONDS must be > 0, got {JOB_TIMEOUT_SECONDS}")
    check(BACKOFF_BASE_SECONDS > 0,
          f"BACKOFF_BASE_SECONDS must be > 0, got {BACKOFF_BASE_SECONDS}")
    check(BACKOFF_FACTOR >= 1, f"BACKOFF_FACTOR must be >= 1, got {BACKOFF_FACTOR}")
    for name in ("PUBLISH_INTERVAL_SECONDS", "SCHEDULER_INTERVAL_SECONDS",
                 "REAPER_INTERVAL_SECONDS"):
        check(globals()[name] > 0, f"{name} must be > 0, got {globals()[name]}")
    check(BZPOPMAX_TIMEOUT_SECONDS >= 1,
          f"BZPOPMAX_TIMEOUT_SECONDS must be >= 1, got {BZPOPMAX_TIMEOUT_SECONDS}")
    check(BATCH_SCAN_LIMIT >= 1,
          f"BATCH_SCAN_LIMIT must be >= 1, got {BATCH_SCAN_LIMIT}")
    check(PAGE_SIZE_DEFAULT >= 1,
          f"PAGE_SIZE_DEFAULT must be >= 1, got {PAGE_SIZE_DEFAULT}")
    check(PAGE_SIZE_MAX >= PAGE_SIZE_DEFAULT,
          f"PAGE_SIZE_MAX ({PAGE_SIZE_MAX}) must be >= "
          f"PAGE_SIZE_DEFAULT ({PAGE_SIZE_DEFAULT})")
    check(MAX_PAYLOAD_BYTES >= 1024,
          f"MAX_PAYLOAD_BYTES must be >= 1024, got {MAX_PAYLOAD_BYTES}")
    check(IDEMPOTENCY_KEY_MAX_LENGTH >= 1,
          f"IDEMPOTENCY_KEY_MAX_LENGTH must be >= 1, got {IDEMPOTENCY_KEY_MAX_LENGTH}")
    check(SCHEDULE_HORIZON_DAYS >= 1,
          f"SCHEDULE_HORIZON_DAYS must be >= 1, got {SCHEDULE_HORIZON_DAYS}")
    check(0.0 <= WEBHOOK_FAILURE_RATE <= 1.0,
          f"WEBHOOK_FAILURE_RATE must be within 0..1, got {WEBHOOK_FAILURE_RATE}")
    check(WEBHOOK_FAIL_ATTEMPTS_BELOW >= 0,
          f"WEBHOOK_FAIL_ATTEMPTS_BELOW must be >= 0, got {WEBHOOK_FAIL_ATTEMPTS_BELOW}")
    check(BATCH_ITEM_DELAY_SECONDS >= 0,
          f"BATCH_ITEM_DELAY_SECONDS must be >= 0, got {BATCH_ITEM_DELAY_SECONDS}")
    check(1 <= BATCH_PROGRESS_STEP_PERCENT <= 100,
          f"BATCH_PROGRESS_STEP_PERCENT must be within 1..100, "
          f"got {BATCH_PROGRESS_STEP_PERCENT}")
    check(DB_CONNECT_TIMEOUT_SECONDS > 0,
          f"DB_CONNECT_TIMEOUT_SECONDS must be > 0, got {DB_CONNECT_TIMEOUT_SECONDS}")
    check(DB_STATEMENT_TIMEOUT_MS > 0,
          f"DB_STATEMENT_TIMEOUT_MS must be > 0, got {DB_STATEMENT_TIMEOUT_MS}")
    check(LOG_LEVEL in _ALLOWED_LOG_LEVELS,
          f"LOG_LEVEL must be one of {_ALLOWED_LOG_LEVELS}, got {LOG_LEVEL!r}")

    if errors:
        raise ValueError("invalid configuration:\n  " + "\n  ".join(errors))


def snapshot() -> dict[str, object]:
    """Capture the current value of every configurable setting (for tests)."""
    return {name: globals()[name] for name in _SPEC}


def restore(values: Mapping[str, object]) -> None:
    """Restore values captured by snapshot()."""
    globals().update(values)


# Read the real environment once at import; services also call validate()
# at startup so an invalid value stops the process before it does any work.
load()
