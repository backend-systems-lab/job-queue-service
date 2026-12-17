"""Unit tests for payload and API schemas (no infrastructure)."""

from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from jobqueue import schemas


def _valid(job_type: str) -> dict:
    return {
        "email": {"to": "a@example.com", "subject": "s", "body": "b"},
        "webhook": {"url": "https://example.com/hook"},
        "report": {"report_name": "monthly_report-1"},
        "batch": {"items": [1, 2, 3]},
    }[job_type]


@pytest.mark.parametrize("job_type", list(schemas.SCHEMAS))
def test_valid_payloads_pass(job_type):
    schemas.SCHEMAS[job_type].model_validate(_valid(job_type))


@pytest.mark.parametrize(("job_type", "payload"), [
    ("email", {"to": "not-an-email", "subject": "s", "body": "b"}),
    ("email", {"to": "a@example.com", "subject": "", "body": "b"}),
    ("email", {"to": "a@example.com", "subject": "s", "body": "x" * 10_001}),
    ("webhook", {"url": "ftp://example.com"}),
    ("webhook", {"url": "https://" + "x" * 2_048}),
    ("report", {"report_name": "../etc/passwd"}),
    ("report", {"report_name": "-starts-with-dash"}),
    ("batch", {"items": []}),
    ("batch", {"items": list(range(1_001))}),
])
def test_invalid_payloads_are_rejected(job_type, payload):
    with pytest.raises(ValidationError):
        schemas.SCHEMAS[job_type].model_validate(payload)


@pytest.mark.parametrize("job_type", list(schemas.SCHEMAS))
def test_unknown_payload_fields_are_rejected(job_type):
    payload = {**_valid(job_type), "unexpected": 1}
    with pytest.raises(ValidationError):
        schemas.SCHEMAS[job_type].model_validate(payload)


def test_submit_request_defaults():
    request = schemas.JobSubmitRequest(type="email", payload=_valid("email"))
    assert request.priority == 5
    assert request.scheduled_at is None
    assert request.idempotency_key is None


@pytest.mark.parametrize("priority", [0, 11])
def test_priority_out_of_range_rejected(priority):
    with pytest.raises(ValidationError):
        schemas.JobSubmitRequest(type="email", payload=_valid("email"),
                                 priority=priority)


def test_unknown_job_type_rejected():
    with pytest.raises(ValidationError):
        schemas.JobSubmitRequest(type="video", payload={})


def test_naive_scheduled_at_rejected():
    with pytest.raises(ValidationError, match="timezone-aware"):
        schemas.JobSubmitRequest(type="email", payload=_valid("email"),
                                 scheduled_at=datetime(2027, 1, 1, 12, 0))


def test_aware_scheduled_at_accepted():
    request = schemas.JobSubmitRequest(
        type="email", payload=_valid("email"),
        scheduled_at=datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc))
    assert request.scheduled_at.tzinfo is not None


@pytest.mark.parametrize("key", ["", "x" * 129])
def test_idempotency_key_length_bounds(key):
    with pytest.raises(ValidationError):
        schemas.JobSubmitRequest(type="email", payload=_valid("email"),
                                 idempotency_key=key)
