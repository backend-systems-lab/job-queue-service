"""Redis connectivity smoke against the dedicated test instance."""

import redis as redis_lib

from jobqueue import config

TEST_KEY = "jobqueue:test:connectivity"


def test_ping_and_sorted_set_round_trip():
    # Finite client-side timeouts: the server-side BZPOPMAX timeout alone does
    # not protect against connection/network failures.  The socket timeout
    # leaves headroom above the blocking-pop timeout (2 s).
    client = redis_lib.Redis.from_url(
        config.REDIS_URL,
        decode_responses=True,
        socket_connect_timeout=2,
        socket_timeout=5,
    )
    try:
        assert client.ping()
        client.delete(TEST_KEY)
        added = client.zadd(TEST_KEY, {"member-1": 5}, nx=True)
        assert added == 1
        # short, finite timeout — never blocks the suite
        popped = client.bzpopmax(TEST_KEY, timeout=2)
        assert popped == (TEST_KEY, "member-1", 5.0)
    finally:
        client.delete(TEST_KEY)
        client.close()
