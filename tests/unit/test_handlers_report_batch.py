"""Report and batch handler unit tests — no infrastructure; progress and
ownership behavior arrive through an injected JobContext."""

import uuid

import pytest

from jobqueue import config
from jobqueue.handlers import HANDLERS, JobContext
from jobqueue.lifecycle import OwnershipLost


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    monkeypatch.setattr("jobqueue.handlers.report.sleep", lambda s: None)
    monkeypatch.setattr(config, "BATCH_ITEM_DELAY_SECONDS", 0.0)


class ProgressRecorder:
    def __init__(self, fail_after=None):
        self.calls = []
        self._fail_after = fail_after

    def __call__(self, percent):
        if self._fail_after is not None and len(self.calls) >= self._fail_after:
            raise OwnershipLost("fenced mid-batch")
        self.calls.append(percent)


def _ctx(progress=None):
    return JobContext(job_id=uuid.uuid4(), attempt_no=1, cycle=0,
                      report_progress=progress or (lambda percent: None))


def test_registry_covers_all_four_types():
    assert set(HANDLERS) == {"email", "webhook", "report", "batch"}


def test_report_returns_mock_file_url():
    ctx = _ctx()
    result = HANDLERS["report"]({"report_name": "monthly-sales",
                                 "parameters": {}}, ctx)
    assert result["file_url"].startswith(
        "https://files.example.com/reports/monthly-sales-")
    assert str(ctx.job_id) in result["file_url"]


def test_batch_reports_progress_in_configured_steps():
    recorder = ProgressRecorder()
    result = HANDLERS["batch"]({"items": list(range(10))}, _ctx(recorder))
    assert result == {"processed": 10, "total": 10}
    assert recorder.calls[-1] == 100
    assert recorder.calls == sorted(recorder.calls)  # monotonic
    steps = [b - a for a, b in zip(recorder.calls, recorder.calls[1:])]
    assert all(step >= config.BATCH_PROGRESS_STEP_PERCENT for step in steps)


def test_batch_single_item_reports_completion():
    recorder = ProgressRecorder()
    result = HANDLERS["batch"]({"items": ["only"]}, _ctx(recorder))
    assert result == {"processed": 1, "total": 1}
    assert recorder.calls == [100]


def test_batch_aborts_promptly_on_ownership_loss():
    recorder = ProgressRecorder(fail_after=1)
    with pytest.raises(OwnershipLost):
        HANDLERS["batch"]({"items": list(range(100))}, _ctx(recorder))
    # One successful report, then the fence — the batch never ground on.
    assert len(recorder.calls) == 1
