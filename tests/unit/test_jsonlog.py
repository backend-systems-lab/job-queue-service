"""Unit tests for structured JSON logging."""

import io
import json
import logging

import pytest

from jobqueue.jsonlog import JsonFormatter


@pytest.fixture()
def capture():
    """A logger wired to the JSON formatter, with its output captured."""
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter(service="test-service"))
    logger = logging.getLogger("jsonlog-test")
    logger.handlers = [handler]
    logger.setLevel(logging.INFO)
    logger.propagate = False
    return logger, stream


def _single_line(stream: io.StringIO) -> dict:
    lines = stream.getvalue().strip().splitlines()
    assert len(lines) == 1, "expected exactly one log line"
    return json.loads(lines[0])


def test_output_is_valid_json_with_base_fields(capture):
    logger, stream = capture
    logger.info("job claimed")
    entry = _single_line(stream)
    assert entry["level"] == "INFO"
    assert entry["service"] == "test-service"
    assert entry["message"] == "job claimed"
    assert "ts" in entry


def test_job_context_fields_are_included(capture):
    logger, stream = capture
    logger.info(
        "job completed",
        extra={"event": "completed", "job_id": "abc-123", "job_type": "email",
               "attempt": 2, "duration_ms": 1234},
    )
    entry = _single_line(stream)
    assert entry["event"] == "completed"
    assert entry["job_id"] == "abc-123"
    assert entry["job_type"] == "email"
    assert entry["attempt"] == 2
    assert entry["duration_ms"] == 1234


def test_non_whitelisted_fields_never_reach_the_output(capture):
    logger, stream = capture
    logger.info(
        "submit",
        extra={"job_id": "abc-123",
               "payload": {"to": "someone@example.com", "body": "secret text"},
               "password": "hunter2"},
    )
    raw = stream.getvalue()
    entry = json.loads(raw.strip())
    assert entry["job_id"] == "abc-123"
    assert "payload" not in entry and "password" not in entry
    assert "secret text" not in raw and "hunter2" not in raw


def test_exception_messages_never_reach_the_output(capture):
    """The exception *message* may contain sensitive values; only the type and
    frame locations (basename:line in function) may be logged."""
    logger, stream = capture
    try:
        raise RuntimeError("secret-token-12345 inside the exception message")
    except RuntimeError:
        logger.exception(
            "handler failed",
            extra={"job_id": "abc-123", "error_code": "HANDLER_ERROR"},
        )
    raw = stream.getvalue()
    entry = json.loads(raw.strip())
    assert entry["level"] == "ERROR"
    assert entry["exception_type"] == "RuntimeError"
    assert entry["error_code"] == "HANDLER_ERROR"
    assert "secret-token-12345" not in raw
    assert any("test_jsonlog.py" in frame for frame in entry["stack"])
    # frames carry locations only — no source code lines, no full paths
    assert all("raise RuntimeError" not in frame for frame in entry["stack"])
    assert all("/" not in frame.split(":")[0] for frame in entry["stack"])


def test_message_is_emitted_verbatim_so_callers_must_keep_it_fixed(capture):
    """Pins the documented boundary: the formatter cannot sanitize the message
    string — by convention our code logs fixed literal event strings and passes
    every variable through extra."""
    logger, stream = capture
    logger.info("exactly what the caller wrote")
    entry = _single_line(stream)
    assert entry["message"] == "exactly what the caller wrote"
