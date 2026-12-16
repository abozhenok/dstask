from unittest.mock import Mock

import pytest
from redis import Redis

from dstask import CodecError, MemoryBackend, RedisBackend
from dstask.queue import RedisQueue


@pytest.fixture
def queue():
    client = Mock(spec=Redis)
    client.get_encoder.return_value.decode_responses = False
    queue = RedisQueue(RedisBackend(client=client), "orders/{α}")
    client.reset_mock()
    return queue


def test_requires_sync_redis():
    with pytest.raises(TypeError, match="RedisBackend"):
        RedisQueue(MemoryBackend(), "jobs")


def test_rejects_decoded_responses_before_writing():
    with (
        Redis(decode_responses=True) as client,
        pytest.raises(ValueError, match="binary"),
    ):
        RedisQueue(RedisBackend(client=client), "jobs")


@pytest.mark.parametrize("data", [{}, ["job"], {" ": 1}, {0: 1}])
def test_invalid_job_does_not_write(queue, data):
    with pytest.raises(ValueError):
        queue.send(data)
    queue.backend.redis.eval.assert_not_called()


def test_serialization_before_publish(queue):
    with pytest.raises(CodecError):
        queue.send({"valid": 1, "invalid": object()})
    queue.backend.redis.eval.assert_not_called()


def test_invalid_inputs_fail_before_io(queue):
    with pytest.raises(ValueError):
        queue.send({"job": 1}, workflow_id="")
    with pytest.raises(ValueError):
        queue.receive(" ")
    with pytest.raises(ValueError, match="block_ms"):
        queue.receive("worker", block_ms=0)
    with pytest.raises(ValueError, match="min_idle_ms"):
        queue.reclaim("worker", min_idle_ms=-1)
    with pytest.raises(ValueError, match="count"):
        queue.audit(count=False)
    assert not queue.backend.redis.mock_calls


def test_wire_format_and_key_escaping(queue):
    redis = queue.backend.redis
    redis.eval.return_value = b"123-1"
    assert queue.send({"a:b/%": "test"}, workflow_id="run:1") == "123-1"
    assert redis.eval.call_args.args[1:] == (
        2,
        "dstask:v1:queue:{orders%2F%7B%CE%B1%7D}:messages",
        "dstask:v1:queue:{orders%2F%7B%CE%B1%7D}:audit",
        "workers",
        "run:1",
        "data:a%3Ab%2F%25",
        b'dstask:1:json:"test"',
    )


@pytest.mark.parametrize("legacy_resp3", [True, False])
def test_resp3_delivery(queue, legacy_resp3):
    entries = [(b"100-0", {b"data:item": queue.backend.to_bytes(42)})]
    queue.backend.redis.xreadgroup.return_value = {
        queue.stream.encode(): [entries] if legacy_resp3 else entries
    }
    message = queue.receive("worker")
    assert message.data == {"item": 42}
    assert message.workflow_id is None


def test_reclaim_continues_past_empty_page(queue):
    client = queue.backend.redis
    client.xautoclaim.side_effect = [
        [b"900-0", [], [b"800-0"]],
        [b"0-0", [(b"901-0", {b"data:item": queue.backend.to_bytes(42)})]],
    ]
    message = queue.reclaim("other", min_idle_ms=500)
    assert message.id == "901-0"
    assert client.xautoclaim.call_args.kwargs["start_id"] == b"900-0"


@pytest.mark.parametrize("fields", [{b"workflow_id": b"job"}, {b"undeclared": b"1"}])
def test_invalid_delivery_is_never_acknowledged(queue, fields):
    client = queue.backend.redis
    client.xreadgroup.return_value = [[queue.stream.encode(), [(b"100-0", fields)]]]
    with pytest.raises(ValueError, match="100-0"):
        queue.receive("worker")
    client.eval.assert_not_called()
    client.xack.assert_not_called()
