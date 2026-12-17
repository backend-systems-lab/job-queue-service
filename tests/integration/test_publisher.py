"""Publisher/reconciler integration tests against the isolated test Redis and
database: eligible publication, NX idempotence, bounded traversal, rebuild
after Redis loss, and stale-member rejection at the claim."""

import pytest

import _helpers as H
from jobqueue import background, config, queue


@pytest.fixture(autouse=True)
def _clean(clean_db):
    client = queue.new_client()
    client.delete(queue.READY_SET)
    yield client
    client.delete(queue.READY_SET)
    client.close()


@pytest.fixture()
def client(_clean):
    return _clean


def test_publishes_pending_with_priority_scores_and_fifo_members(client):
    low = H.submit(priority=2)
    high = H.submit(priority=9)
    added = background.publisher_tick(client)
    assert added == 2
    # Highest priority pops first; the member encodes the sequence.
    seq, job_id = queue.pop(client)
    assert job_id == high and seq == H.ready_sequence(high)
    seq, job_id = queue.pop(client)
    assert job_id == low


def test_equal_priority_pops_fifo(client):
    first = H.submit(priority=5)
    second = H.submit(priority=5)
    background.publisher_tick(client)
    assert queue.pop(client)[1] == first
    assert queue.pop(client)[1] == second


def test_republication_is_idempotent(client):
    H.submit()
    assert background.publisher_tick(client) == 1
    assert background.publisher_tick(client) == 0  # ZADD NX: nothing added
    assert queue.ready_count(client) == 1


def test_scheduled_jobs_are_not_published(client):
    H.submit(scheduled_at=None)  # pending
    from datetime import timedelta

    from jobqueue import db, lifecycle
    with db.new_session() as session:
        future = lifecycle.db_now(session) + timedelta(days=1)
    H.submit(scheduled_at=future)  # scheduled
    assert background.publisher_tick(client) == 1


def test_bounded_traversal_covers_all_batches(client, monkeypatch):
    monkeypatch.setattr(config, "BATCH_SCAN_LIMIT", 2)
    jobs = [H.submit() for _ in range(5)]
    assert background.publisher_tick(client) == 5  # 3 batches, one cycle
    assert queue.ready_count(client) == 5
    popped = [queue.pop(client)[1] for _ in range(5)]
    assert popped == jobs  # FIFO across batch boundaries


def test_rebuild_after_redis_loss(client):
    H.submit()
    H.submit()
    background.publisher_tick(client)
    client.delete(queue.READY_SET)  # simulated Redis data loss (ephemeral)
    assert background.publisher_tick(client) == 2  # rebuilt from PostgreSQL


def test_republished_stale_member_is_rejected_at_claim(client):
    job_id = H.submit()
    background.publisher_tick(client)
    popped = queue.pop(client)
    # The publisher reinserts before the pop winner claims (still PENDING):
    background.publisher_tick(client)
    assert queue.ready_count(client) == 1

    claim = H.claim(job_id, seq=popped[0])
    assert claim is not None  # the pop winner claims normally

    # The duplicate member now points at a PROCESSING job: claim refuses.
    stale = queue.pop(client)
    assert stale == popped
    assert H.claim(job_id, seq=stale[0]) is None
