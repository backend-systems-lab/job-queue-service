"""The list endpoint: filters, pagination, stable ordering, and the
summary-only shape (payload/result/error never leave PostgreSQL)."""

import pytest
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


def _population():
    """Two pending emails, one completed email, one failed webhook."""
    jobs = {"pending": [H.submit(), H.submit()]}
    completed = H.submit()
    claim = H.claim(completed)
    with db.new_session() as session, session.begin():
        lifecycle.complete_job(session, job_id=completed,
                               lease_token=claim["lease_token"],
                               result={"message_id": "m"})
    failed = H.submit(job_type="webhook",
                      payload={"url": "https://example.com/h"})
    claim = H.claim(failed)
    with db.new_session() as session, session.begin():
        lifecycle.fail_job(session, job_id=failed,
                           lease_token=claim["lease_token"],
                           outcome="permanent_failure",
                           error={"type": "PermanentJobError", "message": "x"})
    jobs["completed"] = [completed]
    jobs["failed"] = [failed]
    return jobs


def test_list_all_newest_first_with_stable_order(client):
    jobs = _population()
    response = client.get("/api/v1/jobs")
    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 4 and len(body["items"]) == 4
    listed = [item["job_id"] for item in body["items"]]
    submitted = [str(j) for js in (jobs["pending"], jobs["completed"],
                                   jobs["failed"]) for j in js]
    assert set(listed) == set(submitted)
    # Newest first; equal created_at ties are broken by id DESC (stable).
    pairs = [(item["created_at"], item["job_id"]) for item in body["items"]]
    assert pairs == sorted(pairs, reverse=True)


def test_status_filter(client):
    jobs = _population()
    body = client.get("/api/v1/jobs", params={"status": "failed"}).json()
    assert body["total"] == 1
    assert body["items"][0]["job_id"] == str(jobs["failed"][0])


def test_type_filter_and_combined_filters(client):
    jobs = _population()
    body = client.get("/api/v1/jobs", params={"type": "email"}).json()
    assert body["total"] == 3
    body = client.get("/api/v1/jobs",
                      params={"type": "email", "status": "pending"}).json()
    assert body["total"] == 2
    assert {item["job_id"] for item in body["items"]} == \
        {str(j) for j in jobs["pending"]}


def test_pagination_pages_do_not_overlap_and_total_is_constant(client):
    _population()
    first = client.get("/api/v1/jobs",
                       params={"limit": 2, "offset": 0}).json()
    second = client.get("/api/v1/jobs",
                        params={"limit": 2, "offset": 2}).json()
    assert first["total"] == second["total"] == 4
    page_one = {item["job_id"] for item in first["items"]}
    page_two = {item["job_id"] for item in second["items"]}
    assert len(page_one) == 2 and len(page_two) == 2
    assert page_one.isdisjoint(page_two)


def test_default_page_size_applies(client):
    for _ in range(config.PAGE_SIZE_DEFAULT + 1):
        H.submit()
    body = client.get("/api/v1/jobs").json()
    assert body["total"] == config.PAGE_SIZE_DEFAULT + 1
    assert len(body["items"]) == config.PAGE_SIZE_DEFAULT


def test_limit_and_filter_validation(client):
    assert client.get("/api/v1/jobs", params={
        "limit": config.PAGE_SIZE_MAX + 1}).status_code == 422
    assert client.get("/api/v1/jobs", params={"limit": 0}).status_code == 422
    assert client.get("/api/v1/jobs", params={"offset": -1}).status_code == 422
    response = client.get("/api/v1/jobs", params={"status": "sneaky-value"})
    assert response.status_code == 422
    assert "sneaky-value" not in response.text  # never echo filter values
    assert client.get("/api/v1/jobs",
                      params={"type": "nonsense"}).status_code == 422


def test_summary_excludes_payload_result_and_error(client):
    _population()
    body = client.get("/api/v1/jobs").json()
    for item in body["items"]:
        assert "payload" not in item
        assert "result" not in item
        assert "error" not in item
        assert item["job_id"] and item["status"]
