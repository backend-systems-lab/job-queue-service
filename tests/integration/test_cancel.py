"""Cancellation: guarded transitions through the real API, idempotent repeats,
the cancel-vs-claim race, and the stale-member story after a cancel."""

import threading

import pytest
from starlette.testclient import TestClient

import _helpers as H
from jobqueue import background, db, lifecycle, queue
from jobqueue.api import app


@pytest.fixture(autouse=True)
def _clean(clean_db):
    yield


@pytest.fixture()
def client(migrated_db):
    with TestClient(app) as test_client:
        yield test_client


def _cancel(client, job_id):
    return client.post(f"/api/v1/jobs/{job_id}/cancel")


def test_cancel_pending_job(client):
    job_id = H.submit()
    response = _cancel(client, job_id)
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "cancelled" and body["completed_at"] is not None
    assert H.row(job_id, "status")[0] == "cancelled"


def test_cancel_scheduled_job(client):
    from datetime import timedelta
    with db.new_session() as session:
        future = lifecycle.db_now(session) + timedelta(days=1)
    job_id = H.submit(scheduled_at=future)
    assert _cancel(client, job_id).status_code == 200


def test_repeat_cancel_is_idempotent_200(client):
    job_id = H.submit()
    assert _cancel(client, job_id).status_code == 200
    second = _cancel(client, job_id)
    assert second.status_code == 200
    assert second.json()["status"] == "cancelled"


def test_cancel_missing_job_404(client):
    import uuid
    response = _cancel(client, uuid.uuid4())
    assert response.status_code == 404
    assert response.json()["error"]["message"] == "job not found"


def test_cancel_processing_job_409(client):
    job_id = H.submit()
    H.claim(job_id)
    response = _cancel(client, job_id)
    assert response.status_code == 409
    assert "processing" in response.json()["error"]["message"]


def test_cancel_completed_job_409(client):
    job_id = H.submit()
    claim = H.claim(job_id)
    with db.new_session() as session, session.begin():
        lifecycle.complete_job(session, job_id=job_id,
                               lease_token=claim["lease_token"],
                               result={"message_id": "done"})
    assert _cancel(client, job_id).status_code == 409


def test_concurrent_cancel_vs_claim_exactly_one_wins(client):
    job_id = H.submit()
    seq = H.ready_sequence(job_id)
    barrier = threading.Barrier(2)
    outcome = {}

    def claimer():
        import uuid
        barrier.wait()
        with db.new_session() as session, session.begin():
            outcome["claim"] = lifecycle.claim_job(
                session, job_id=job_id, ready_sequence=seq,
                worker_id="racer", lease_token=uuid.uuid4())

    def canceller():
        barrier.wait()
        outcome["cancel"] = _cancel(client, job_id).status_code

    threads = [threading.Thread(target=claimer),
               threading.Thread(target=canceller)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    status = H.row(job_id, "status")[0]
    if outcome["claim"] is not None:   # claim won the row lock
        assert outcome["cancel"] == 409 and status == "processing"
    else:                              # cancel won
        assert outcome["cancel"] == 200 and status == "cancelled"


def test_cancelled_jobs_queue_member_self_rejects(client):
    job_id = H.submit()
    redis_client = queue.new_client()
    try:
        redis_client.delete(queue.READY_SET)
        background.publisher_tick(redis_client)
        assert _cancel(client, job_id).status_code == 200
        popped = queue.pop(redis_client)  # the member is still in Redis
        assert popped[1] == job_id
        assert H.claim(job_id, seq=popped[0]) is None  # status guard refuses
        assert H.row(job_id, "status")[0] == "cancelled"
    finally:
        redis_client.delete(queue.READY_SET)
        redis_client.close()
