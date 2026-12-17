"""Database engine and session factory.

One engine per process (created lazily so configuration is read at first use,
not at import).  Every thread opens its own short-lived Session — sessions and
connections are never shared across threads.
"""

import threading

from sqlalchemy import Engine, create_engine
from sqlalchemy.orm import Session

from jobqueue import config

_engine: Engine | None = None
_engine_lock = threading.Lock()


def get_engine() -> Engine:
    """Return the process-wide engine, creating it exactly once.

    The lock closes the race where two threads both observe ``_engine is
    None`` on first access and create separate engines (and pools).
    """
    global _engine
    if _engine is None:
        with _engine_lock:
            if _engine is None:
                _engine = create_engine(
                    config.DATABASE_URL,
                    pool_pre_ping=True,
                    connect_args={
                        "connect_timeout": config.DB_CONNECT_TIMEOUT_SECONDS,
                        # Bounded statement time: no query (renewal included)
                        # can wait indefinitely on the database.
                        "options": (
                            f"-c statement_timeout={config.DB_STATEMENT_TIMEOUT_MS}"
                        ),
                    },
                )
    return _engine


def new_session() -> Session:
    """A fresh session; use as `with new_session() as s, s.begin(): ...`."""
    return Session(get_engine())
