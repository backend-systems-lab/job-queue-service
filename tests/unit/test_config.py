"""Unit tests for configuration loading and validation."""

import pytest

from jobqueue import config


@pytest.fixture(autouse=True)
def restore_config():
    """Isolation: snapshot before, restore the exact pre-test state after.

    Fixture teardown runs even when the test fails, so a failing test can
    never leak configuration into the next one.
    """
    saved = config.snapshot()
    yield
    config.restore(saved)


def test_defaults_load_and_validate():
    config.load({})
    config.validate()
    assert config.MAX_ATTEMPTS == 3
    assert config.LEASE_SECONDS == 30
    assert config.LEASE_RENEW_SECONDS == 5
    assert config.WEBHOOK_FAILURE_RATE == 0.2
    assert config.PAGE_SIZE_DEFAULT == 20
    assert config.LOG_LEVEL == "INFO"


def test_env_overrides_are_parsed_with_correct_types():
    config.load(
        {
            "LEASE_SECONDS": "60",
            "PUBLISH_INTERVAL_SECONDS": "0.5",
            "DATABASE_URL": "postgresql+psycopg://u:p@localhost:5432/db",
        }
    )
    assert config.LEASE_SECONDS == 60 and isinstance(config.LEASE_SECONDS, int)
    assert config.PUBLISH_INTERVAL_SECONDS == 0.5
    assert config.DATABASE_URL.endswith("/db")
    config.validate()


def test_unset_variables_keep_defaults():
    config.load({"LEASE_SECONDS": "60"})
    assert config.LEASE_SECONDS == 60
    assert config.LEASE_RENEW_SECONDS == 5  # untouched default


def test_non_numeric_integer_is_rejected_with_variable_name():
    with pytest.raises(ValueError, match="LEASE_SECONDS.*'abc'"):
        config.load({"LEASE_SECONDS": "abc"})


def test_float_string_is_rejected_for_integer_variable():
    with pytest.raises(ValueError, match="MAX_ATTEMPTS"):
        config.load({"MAX_ATTEMPTS": "1.5"})


@pytest.mark.parametrize("raw", ["nan", "inf", "-inf"])
def test_non_finite_numbers_are_rejected(raw):
    with pytest.raises(ValueError, match="WEBHOOK_FAILURE_RATE.*finite"):
        config.load({"WEBHOOK_FAILURE_RATE": raw})


def test_load_reports_all_invalid_variables_at_once():
    with pytest.raises(ValueError) as excinfo:
        config.load({"LEASE_SECONDS": "abc", "MAX_ATTEMPTS": "xyz"})
    message = str(excinfo.value)
    assert "LEASE_SECONDS" in message and "MAX_ATTEMPTS" in message


def test_renewal_must_be_under_a_third_of_the_lease():
    config.load({"LEASE_SECONDS": "3", "LEASE_RENEW_SECONDS": "1"})
    with pytest.raises(ValueError, match="LEASE_RENEW_SECONDS"):
        config.validate()
    # the corrected compressed-test pair passes: 1 < 6/3
    config.load({"LEASE_SECONDS": "6", "LEASE_RENEW_SECONDS": "1"})
    config.validate()


@pytest.mark.parametrize(
    ("overrides", "expected_in_message"),
    [
        ({"LEASE_SECONDS": "-5"}, "LEASE_SECONDS"),
        ({"MAX_ATTEMPTS": "0"}, "MAX_ATTEMPTS"),
        ({"WEBHOOK_FAILURE_RATE": "1.5"}, "WEBHOOK_FAILURE_RATE"),
        ({"PAGE_SIZE_DEFAULT": "50", "PAGE_SIZE_MAX": "10"}, "PAGE_SIZE_MAX"),
        ({"SCHEDULE_HORIZON_DAYS": "0"}, "SCHEDULE_HORIZON_DAYS"),
        ({"BATCH_PROGRESS_STEP_PERCENT": "0"}, "BATCH_PROGRESS_STEP_PERCENT"),
        ({"LOG_LEVEL": "VERBOSE"}, "LOG_LEVEL"),
    ],
)
def test_out_of_range_values_are_rejected(overrides, expected_in_message):
    config.load(overrides)
    with pytest.raises(ValueError, match=expected_in_message):
        config.validate()


def test_snapshot_restore_returns_the_exact_prior_state():
    """Regression: restoration brings back the pre-change values, not the
    machine environment."""
    config.load({"LEASE_SECONDS": "60", "LOG_LEVEL": "DEBUG"})
    saved = config.snapshot()
    config.load({"LEASE_SECONDS": "90", "LOG_LEVEL": "ERROR", "MAX_ATTEMPTS": "7"})
    assert config.LEASE_SECONDS == 90 and config.MAX_ATTEMPTS == 7
    config.restore(saved)
    assert config.LEASE_SECONDS == 60
    assert config.LOG_LEVEL == "DEBUG"
    assert config.MAX_ATTEMPTS == 3  # back to the value inside the snapshot


def test_validate_reports_all_violations_at_once():
    config.load({"LEASE_SECONDS": "-1", "MAX_ATTEMPTS": "0"})
    with pytest.raises(ValueError) as excinfo:
        config.validate()
    message = str(excinfo.value)
    assert "LEASE_SECONDS" in message and "MAX_ATTEMPTS" in message
