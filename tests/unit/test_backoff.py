"""Backoff arithmetic — the approved retry delays (immediate / 30 s / 120 s
with the defaults) as pure-function unit tests."""

import pytest

from jobqueue import config
from jobqueue.lifecycle import backoff_delay_seconds


@pytest.fixture(autouse=True)
def restore_config():
    saved = config.snapshot()
    yield
    config.restore(saved)


def test_default_delays_match_approved_schedule():
    # First attempt runs immediately (no delay before it); after the 1st
    # failed attempt the retry waits 30 s, after the 2nd — 120 s.  Load the
    # defaults explicitly: the test container runs with compressed timers.
    config.load({})
    assert backoff_delay_seconds(1) == 30
    assert backoff_delay_seconds(2) == 120


def test_delay_follows_base_times_factor_power():
    config.load({"BACKOFF_BASE_SECONDS": "7", "BACKOFF_FACTOR": "3"})
    assert backoff_delay_seconds(1) == 7
    assert backoff_delay_seconds(2) == 21
    assert backoff_delay_seconds(3) == 63


def test_factor_one_means_constant_delay():
    config.load({"BACKOFF_BASE_SECONDS": "10", "BACKOFF_FACTOR": "1"})
    assert [backoff_delay_seconds(n) for n in (1, 2, 3)] == [10, 10, 10]
