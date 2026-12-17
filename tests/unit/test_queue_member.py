"""The queue member codec: priority is the score, FIFO comes from the
inverted, zero-padded ready_sequence (lower sequence = lexicographically
larger member = popped first among equal priorities)."""

import uuid

import pytest

from jobqueue import queue


def test_member_round_trip():
    job_id = uuid.uuid4()
    seq, parsed_id = queue.parse_member(queue.member(42, job_id))
    assert (seq, parsed_id) == (42, job_id)


def test_lower_sequence_sorts_lexicographically_larger():
    job_id = uuid.uuid4()
    first, second = queue.member(1, job_id), queue.member(2, job_id)
    assert first > second  # ZPOPMAX ties pick the largest member: FIFO


def test_member_width_is_constant():
    job_id = uuid.uuid4()
    small = queue.member(1, job_id)
    large = queue.member(queue.MAX_BIGINT - 1, job_id)
    assert len(small) == len(large)
    assert small.split(":")[0].isdigit() and len(small.split(":")[0]) == 19


def test_parse_member_rejects_garbage():
    with pytest.raises(ValueError):
        queue.parse_member("not-a-member")
    with pytest.raises(ValueError):
        queue.parse_member("123:not-a-uuid")
