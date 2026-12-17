"""The Redis dispatch queue — one sorted set, ``jobs:ready``.

Score = priority (1–10), member = zero-padded *inverted* ready_sequence +
job id, so BZPOPMAX yields the highest priority first and, among equal
priorities, the lowest sequence (FIFO): a lower sequence inverts to a larger
string, and Redis breaks score ties by taking the lexicographically largest
member.

PostgreSQL stays the sole authority — everything here is disposable dispatch
state the publisher can rebuild from PENDING rows at any time.  Role split
(invariant): the **publisher adds** members, **workers remove** them via
BZPOPMAX, **health reads** statistics.  The API never touches Redis.
"""

import uuid

import redis

from jobqueue import config

READY_SET = "jobs:ready"
MAX_BIGINT = 2**63 - 1  # inverted sequences stay within 19 decimal digits


def new_client() -> redis.Redis:
    """A Redis client with finite socket timeouts: the read timeout leaves
    headroom above the blocking-pop timeout so BZPOPMAX can return normally,
    while a dead connection still fails in bounded time."""
    return redis.Redis.from_url(
        config.REDIS_URL,
        socket_connect_timeout=2,
        socket_timeout=config.BZPOPMAX_TIMEOUT_SECONDS + 3,
    )


def member(ready_sequence: int, job_id) -> str:
    return f"{MAX_BIGINT - ready_sequence:019d}:{job_id}"


def parse_member(raw: str) -> tuple[int, uuid.UUID]:
    """(ready_sequence, job_id) from a member string; raises ValueError on a
    malformed member (the caller discards it)."""
    inverted, _, job_id = raw.partition(":")
    return MAX_BIGINT - int(inverted), uuid.UUID(job_id)


def publish(client: redis.Redis, entries) -> int:
    """ZADD NX a batch of (ready_sequence, job_id, priority); returns how many
    members were actually added (already-present members are left untouched —
    republication is expected traffic, not an error)."""
    mapping = {member(seq, job_id): priority
               for seq, job_id, priority in entries}
    if not mapping:
        return 0
    return int(client.zadd(READY_SET, mapping, nx=True))


def pop(client: redis.Redis) -> tuple[int, uuid.UUID] | None:
    """Blocking pop of the best member (highest priority, then FIFO); None on
    timeout — the short timeout is the worker's shutdown check, not busy
    polling."""
    got = client.bzpopmax(READY_SET, timeout=config.BZPOPMAX_TIMEOUT_SECONDS)
    if got is None:
        return None
    _key, raw, _score = got
    return parse_member(raw.decode() if isinstance(raw, bytes) else raw)


def ready_count(client: redis.Redis) -> int:
    return int(client.zcard(READY_SET))
