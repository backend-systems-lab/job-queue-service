"""API integration tests: submit, get, health — against the migrated test
database through the real ASGI stack (body-limit wrapper included)."""

import concurrent.futures
import json

import pytest
from sqlalchemy import text
from starlette.testclient import TestClient

from jobqueue import config, db
from jobqueue.api import BODY_LIMIT_BYTES, app

EMAIL = {"to": "a@example.com", "subject": "hello", "body": "world"}


@pytest.fixture()
def client(migrated_db):
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture(autouse=True)
def clean_tables(migrated_db, migration_runner):
    """Each test starts from empty job tables — in the test database only
    (migration_runner's guard semantics; re-verified here by name)."""
    with db.new_session() as session, session.begin():
        name = session.execute(text("SELECT current_database()")).scalar()
        assert name == "jobqueue_test"
        session.execute(text(
            "TRUNCATE job_logs, job_attempts, jobs RESTART IDENTITY CASCADE"))
    yield


def _submit(client, **overrides):
    body = {"type": "email", "payload": EMAIL, **overrides}
    return client.post("/api/v1/jobs", json=body)


def test_submit_creates_pending_job_with_log(client):
    response = _submit(client)
    assert response.status_code == 202
    data = response.json()
    assert data["status"] == "pending"
    assert data["max_attempts"] == config.MAX_ATTEMPTS
    assert data["payload"] == EMAIL
    assert response.headers["Location"] == f"/api/v1/jobs/{data['job_id']}"

    with db.new_session() as session:
        sequence, log_count = session.execute(text(
            "SELECT ready_sequence, "
            "(SELECT count(*) FROM job_logs WHERE message = 'job submitted') "
            "FROM jobs")).one()
    assert sequence is not None
    assert log_count == 1


def _db_relative_iso(days: int) -> str:
    from jobqueue import lifecycle
    with db.new_session() as session:
        now = lifecycle.db_now(session)
    from datetime import timedelta
    return (now + timedelta(days=days)).isoformat()


def test_submit_scheduled_job(client):
    response = _submit(client, scheduled_at=_db_relative_iso(days=1))
    assert response.status_code == 202
    assert response.json()["status"] == "scheduled"
    with db.new_session() as session:
        sequence = session.execute(
            text("SELECT ready_sequence FROM jobs")).scalar()
    assert sequence is None  # allocated only on promotion to PENDING


def test_scheduled_past_time_becomes_pending(client):
    response = _submit(client, scheduled_at="2020-01-01T00:00:00+00:00")
    assert response.status_code == 202
    assert response.json()["status"] == "pending"


def test_scheduling_horizon_rejected(client):
    response = _submit(
        client,
        scheduled_at=_db_relative_iso(days=config.SCHEDULE_HORIZON_DAYS + 2))
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


def test_idempotent_replay_returns_original_without_new_rows(client):
    first = _submit(client, idempotency_key="key-1")
    assert first.status_code == 202
    replay = _submit(client, idempotency_key="key-1",
                     payload={"to": "b@example.com", "subject": "different",
                              "body": "payload"})
    assert replay.status_code == 200
    assert replay.json()["job_id"] == first.json()["job_id"]
    assert replay.json()["payload"] == EMAIL  # the original, kept

    with db.new_session() as session:
        jobs, logs = session.execute(text(
            "SELECT (SELECT count(*) FROM jobs), "
            "(SELECT count(*) FROM job_logs)")).one()
    assert jobs == 1 and logs == 1


def test_concurrent_same_key_submissions_create_exactly_one_job(client):
    def submit_once(_):
        return _submit(client, idempotency_key="race-key").status_code

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        statuses = list(pool.map(submit_once, range(8)))

    assert statuses.count(202) == 1, statuses
    assert statuses.count(200) == 7, statuses
    with db.new_session() as session:
        assert session.execute(text("SELECT count(*) FROM jobs")).scalar() == 1


def test_get_job_and_not_found(client):
    job_id = _submit(client).json()["job_id"]
    found = client.get(f"/api/v1/jobs/{job_id}")
    assert found.status_code == 200
    assert found.json()["job_id"] == job_id

    missing = client.get("/api/v1/jobs/00000000-0000-0000-0000-000000000000")
    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "not_found"

    bad = client.get("/api/v1/jobs/not-a-uuid")
    assert bad.status_code == 422


def test_validation_errors_are_sanitized(client):
    response = client.post("/api/v1/jobs", json={
        "type": "email",
        "payload": EMAIL,
        "idempotency_key": "x" * 200,
    })
    assert response.status_code == 422
    body = response.text
    assert "x" * 200 not in body  # submitted values never echo back
    details = response.json()["error"]["details"]
    assert all(set(item) == {"loc", "msg", "type"} for item in details)


def test_unknown_field_names_are_never_echoed(client):
    # Field NAMES are user input too: a sensitive unknown key must not appear
    # in the error details — neither top-level nor inside the payload.
    top = client.post("/api/v1/jobs", json={
        "type": "email", "payload": EMAIL, "secret_token_abc123": "x"})
    assert top.status_code == 422
    assert "secret_token_abc123" not in top.text
    assert "<unknown-field>" in top.text

    nested = client.post("/api/v1/jobs", json={
        "type": "email",
        "payload": {**EMAIL, "ssn_765_43_2109": "x"}})
    assert nested.status_code == 422
    assert "ssn_765_43_2109" not in nested.text
    assert "<unknown-field>" in nested.text


def test_validation_messages_are_static_even_for_email_errors(client):
    # email-validator messages can describe the offending input; the API
    # replaces every message with a fixed one per error type.
    response = client.post("/api/v1/jobs", json={
        "type": "email",
        "payload": {"to": "secret-user@@internal", "subject": "s",
                    "body": "b"}})
    assert response.status_code == 422
    assert "secret-user" not in response.text
    assert "internal" not in response.text


def test_actual_null_character_in_payload_is_a_clean_422(client):
    response = client.post("/api/v1/jobs", json={
        "type": "email",
        "payload": {"to": "a@example.com", "subject": "s",
                    "body": "data\u0000with-nul"}})  # real \x00 character
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"
    assert "null characters" in response.json()["error"]["message"]


def test_literal_backslash_u0000_text_is_valid_data(client):
    # The six-character TEXT "\\u0000" is not a NUL and must be accepted
    # (the old serialized-JSON search would have rejected it).
    response = client.post("/api/v1/jobs", json={
        "type": "email",
        "payload": {"to": "a@example.com", "subject": "s",
                    "body": "literal \\u0000 text"}})
    assert response.status_code == 202
    assert response.json()["payload"]["body"] == "literal \\u0000 text"


def test_nul_character_in_idempotency_key_rejected(client):
    response = _submit(client, idempotency_key="key\u0000x")
    assert response.status_code == 422
    assert "key\u0000x" not in response.text


def test_oldest_pending_age_uses_updated_at_not_created_at(client):
    _submit(client)
    with db.new_session() as session, session.begin():
        session.execute(text(
            "UPDATE jobs SET created_at = now() - interval '1 hour', "
            "updated_at = now() - interval '5 seconds'"))
    age = client.get("/health").json()["queue"]["oldest_pending_age_seconds"]
    assert 4 <= age < 60, age  # measured from updated_at, not the 1 h ago


def test_submit_and_get_return_503_envelope_when_database_down(client,
                                                               monkeypatch):
    from sqlalchemy import create_engine
    bad_engine = create_engine(
        "postgresql+psycopg://u:p@127.0.0.1:1/none",
        connect_args={"connect_timeout": 1})
    monkeypatch.setattr(db, "_engine", bad_engine)

    submit = _submit(client)
    assert submit.status_code == 503
    assert submit.json()["error"]["code"] == "service_unavailable"

    got = client.get("/api/v1/jobs/00000000-0000-0000-0000-000000000000")
    assert got.status_code == 503
    assert got.json()["error"]["code"] == "service_unavailable"


def test_invalid_payload_for_type_gives_sanitized_422(client):
    response = client.post("/api/v1/jobs", json={
        "type": "email",
        "payload": {"to": "not-an-email", "subject": "s", "body": "topsecret"},
    })
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"
    assert "topsecret" not in response.text


def test_oversized_payload_rejected_at_endpoint(client):
    # Exercises the PAYLOAD cap (1 MiB), not the body cap: payload JSON lands
    # a few KiB over the payload limit while the whole request body stays
    # inside the body limit's 16 KiB envelope margin.
    items = ["x" * 2_000] * 528  # ~1 MiB + ~9 KiB of payload JSON
    response = client.post("/api/v1/jobs", json={"type": "batch",
                                                 "payload": {"items": items}})
    assert response.status_code == 413
    assert response.json()["error"]["code"] == "payload_too_large"


def test_oversized_body_rejected_by_middleware_with_content_length(client):
    raw = b"x" * (BODY_LIMIT_BYTES + 1)
    response = client.post("/api/v1/jobs", content=raw,
                           headers={"Content-Type": "application/json"})
    assert response.status_code == 413
    assert response.json()["error"]["code"] == "payload_too_large"


def test_oversized_chunked_body_rejected_without_content_length(client):
    def chunks():
        for _ in range(18):  # 18 * 64 KiB > 1 MiB + 16 KiB, no Content-Length
            yield b"y" * 65_536

    response = client.post("/api/v1/jobs", content=chunks(),
                           headers={"Content-Type": "application/json"})
    assert response.status_code == 413


def test_multi_chunk_body_under_the_limit_is_accepted(client):
    body = json.dumps({"type": "email", "payload": EMAIL}).encode()

    def chunks():
        for i in range(0, len(body), 10):
            yield body[i:i + 10]

    response = client.post("/api/v1/jobs", content=chunks(),
                           headers={"Content-Type": "application/json"})
    assert response.status_code == 202


def test_health_ok_with_queue_statistics(client):
    _submit(client)
    response = client.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "ok"
    assert data["database"] == "ok" and data["redis"] == "ok"
    assert data["queue"]["status_counts"]["pending"] == 1
    for key in ("overdue_scheduled", "expired_leases",
                "oldest_pending_age_seconds"):
        assert key in data["queue"]


def test_health_degraded_when_redis_unreachable(client, monkeypatch):
    monkeypatch.setattr(config, "REDIS_URL", "redis://127.0.0.1:1/0")
    response = client.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "degraded"
    assert data["redis"] == "unreachable"
    assert data["database"] == "ok"


def test_health_503_when_database_unreachable(client, monkeypatch):
    from sqlalchemy import create_engine
    bad_engine = create_engine(
        "postgresql+psycopg://u:p@127.0.0.1:1/none",
        connect_args={"connect_timeout": 1})
    monkeypatch.setattr(db, "_engine", bad_engine)
    response = client.get("/health")
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "service_unavailable"
