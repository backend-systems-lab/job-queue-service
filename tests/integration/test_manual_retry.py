"""Manual retry: reset semantics with preserved history, the configured cap,
and the concurrent-retry race (one 202, one 409)."""

import threading

import pytest
from sqlalchemy import text
from starlette.testclient import TestClient

import _helpers as H
from jobqueue import config, db, lifecycle
from jobqueue.api import app


@pytest.fixture(autouse=True)
def _clean(clean_db):
    yield


@pytest.fixture()
def client(migrated_db):
    with TestClient(app) as test_client:
        yield test_client


def _failed_job():
    """Submit -> claim -> permanent failure: a FAILED job with one attempt."""
    job_id = H.submit()
    claim = H.claim(job_id)
    with db.new_session() as session, session.begin():
        lifecycle.fail_job(session, job_id=job_id,
                           lease_token=claim["lease_token"],
                           outcome="permanent_failure",
                           error={"type": "PermanentJobError", "message": "x"})
    return job_id


def _retry(client, job_id):
    return client.post(f"/api/v1/jobs/{job_id}/retry")


def test_retry_resets_cycle_fields_and_preserves_history(client):
    job_id = _failed_job()
    old_sequence = H.row(job_id, "ready_sequence")[0]

    response = _retry(client, job_id)
    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "pending"
    assert body["attempt_count"] == 0 and body["progress"] == 0
    assert body["manual_retry_count"] == 1
    assert body["error"] is None and body["result"] is None
    assert body["scheduled_at"] is None
    assert body["started_at"] is None and body["completed_at"] is None
    assert body["job_id"] == str(job_id)  # same job, same id

    new_sequence = H.row(job_id, "ready_sequence")[0]
    assert new_sequence is not None and new_sequence != old_sequence

    with db.new_session() as session:
        history = session.execute(text(
            "SELECT cycle, attempt_no, outcome FROM job_attempts "
            "WHERE job_id = :id ORDER BY cycle, attempt_no"),
            {"id": job_id}).all()
    assert history == [(0, 1, "permanent_failure")]  # fully preserved


def test_new_cycle_claims_and_records_attempts_uniquely(client):
    job_id = _failed_job()
    assert _retry(client, job_id).status_code == 202
    claim = H.claim(job_id, worker_id="cycle-two")
    assert claim is not None
    assert claim["cycle"] == 1 and claim["attempt_no"] == 1
    with db.new_session() as session:
        rows = session.execute(text(
            "SELECT cycle, attempt_no FROM job_attempts WHERE job_id = :id "
            "ORDER BY cycle, attempt_no"), {"id": job_id}).all()
    assert rows == [(0, 1), (1, 1)]  # unique across cycles


def test_retry_non_failed_job_409(client):
    job_id = H.submit()
    response = _retry(client, job_id)
    assert response.status_code == 409
    assert response.json()["error"]["message"] == \
        "only failed jobs can be retried"


def test_retry_missing_job_404(client):
    import uuid
    assert _retry(client, uuid.uuid4()).status_code == 404


def test_retry_cap_is_enforced_from_config(client):
    job_id = _failed_job()
    with db.new_session() as session, session.begin():
        session.execute(text(
            "UPDATE jobs SET manual_retry_count = :cap WHERE id = :id"),
            {"cap": config.MAX_MANUAL_RETRIES, "id": job_id})
    response = _retry(client, job_id)
    assert response.status_code == 409
    assert "manual retry limit" in response.json()["error"]["message"]


def test_concurrent_retries_one_202_one_409(client):
    job_id = _failed_job()
    barrier = threading.Barrier(2)
    codes = []

    def retrier():
        with TestClient(app) as own_client:
            barrier.wait()
            codes.append(own_client.post(
                f"/api/v1/jobs/{job_id}/retry").status_code)

    threads = [threading.Thread(target=retrier) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert sorted(codes) == [202, 409]
    assert H.row(job_id, "manual_retry_count")[0] == 1  # exactly one cycle
