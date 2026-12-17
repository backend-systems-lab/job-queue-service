"""Handler unit tests — no infrastructure: everything arrives through
JobContext (sleeps are patched out; outcomes come from injected deciders)."""

import uuid

import pytest

from jobqueue import config
from jobqueue.handlers import HANDLERS, JobContext, RetryableJobError, webhook


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    # Module-local bindings: patching time.sleep itself would change the
    # shared stdlib module for every other test in the process.
    monkeypatch.setattr("jobqueue.handlers.email.sleep", lambda s: None)
    monkeypatch.setattr("jobqueue.handlers.webhook.sleep", lambda s: None)


def _ctx(attempt_no=1, decider=None):
    return JobContext(job_id=uuid.uuid4(), attempt_no=attempt_no, cycle=0,
                      report_progress=lambda percent: None,
                      webhook_decider=decider)


def test_registry_contains_email_and_webhook():
    # The full registry-vs-schemas assertion lives in
    # test_handlers_report_batch.py; this file owns the two handlers below.
    assert {"email", "webhook"} <= set(HANDLERS)


def test_email_returns_mock_message_id_without_echoing_payload():
    payload = {"to": "a@example.com", "subject": "s", "body": "secret text"}
    result = HANDLERS["email"](payload, _ctx())
    assert result["message_id"].startswith("mock-")
    assert "secret text" not in str(result) and "a@example.com" not in str(result)


def test_webhook_success_with_injected_decider():
    result = HANDLERS["webhook"]({"url": "https://example.com/h"},
                                 _ctx(decider=lambda ctx: True))
    assert result == {"delivered": True, "status_code": 200}


def test_webhook_failure_is_retryable():
    with pytest.raises(RetryableJobError):
        HANDLERS["webhook"]({"url": "https://example.com/h"},
                            _ctx(decider=lambda ctx: False))


def test_default_decider_fail_attempts_below_hook(monkeypatch):
    monkeypatch.setattr(config, "WEBHOOK_FAIL_ATTEMPTS_BELOW", 3)
    monkeypatch.setattr(config, "WEBHOOK_FAILURE_RATE", 0.0)
    assert webhook.default_decider(_ctx(attempt_no=1)) is False
    assert webhook.default_decider(_ctx(attempt_no=2)) is False
    assert webhook.default_decider(_ctx(attempt_no=3)) is True


def test_default_decider_failure_rate_bounds(monkeypatch):
    monkeypatch.setattr(config, "WEBHOOK_FAIL_ATTEMPTS_BELOW", 0)
    monkeypatch.setattr(config, "WEBHOOK_FAILURE_RATE", 0.0)
    assert webhook.default_decider(_ctx()) is True
    monkeypatch.setattr(config, "WEBHOOK_FAILURE_RATE", 1.0)
    assert webhook.default_decider(_ctx()) is False
