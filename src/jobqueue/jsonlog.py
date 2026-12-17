"""Structured JSON logging on the standard library.

One log line = one JSON object on stdout.  Two rules keep sensitive data
(payloads, results, credentials) out of the logs:

1. Context fields travel via ``logger.info(..., extra={...})`` and only the
   whitelisted ``CONTEXT_FIELDS`` below are emitted — a non-whitelisted key is
   dropped by construction.
2. The ``message`` string is emitted verbatim, so the formatter cannot protect
   it; by convention our code logs fixed literal event strings ("job claimed")
   and never interpolates payload values or credentials into messages.

Exceptions are logged as the exception *type* plus traceback frame locations
(file basename, line number, function name) — never the exception message,
source lines, or local variables, which may all contain sensitive values.
"""

import json
import logging
import sys
import traceback
from datetime import datetime, timezone
from os.path import basename

# The only record attributes copied into log lines (beyond the basics).
CONTEXT_FIELDS = (
    "event",
    "job_id",
    "job_type",
    "attempt",
    "cycle",
    "worker_id",
    "where",
    "duration_ms",
    "error_code",
    "status",
)


class JsonFormatter(logging.Formatter):
    """Format records as one-line JSON objects.

    A class (not a function) because the standard library's handler API
    requires a Formatter instance — the one agreed exception to the
    functions-only convention.
    """

    def __init__(self, service: str):
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        entry: dict[str, object] = {
            "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "service": self.service,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for field in CONTEXT_FIELDS:
            value = getattr(record, field, None)
            if value is not None:
                entry[field] = value
        if record.exc_info:
            exc_type, _exc_value, tb = record.exc_info
            entry["exception_type"] = exc_type.__name__ if exc_type else "unknown"
            entry["stack"] = [
                f"{basename(frame.filename)}:{frame.lineno} in {frame.name}"
                for frame in traceback.extract_tb(tb)
            ]
        return json.dumps(entry, default=str)


def setup_logging(service: str, level: str) -> logging.Logger:
    """Route all logging to stdout as JSON; returns the service logger."""
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(service))
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level)
    return logging.getLogger(service)
