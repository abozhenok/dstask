"""Use isolated Redis Streams. Delete only the two keys owned by each test."""

import os
from uuid import uuid4

import pytest
from redis.exceptions import ResponseError

from dstask import CodecError, RedisBackend
from dstask.queue import RedisQueue

pytestmark = pytest.mark.integration


@pytest.fixture
def queue():
    url = os.getenv("DSTASK_REDIS_URL")
    if not url:
        pytest.skip("Set DSTASK_REDIS_URL to run Redis Queue integration tests")
    backend = RedisBackend(url=url, ttl=30)
    jobs = RedisQueue(backend, uuid4().hex)
    try:
        yield jobs
    finally:
        try:
            backend.redis.delete(jobs.stream, jobs.audit_stream)
        finally:
            backend.teardown()


def test_send_before_group_creation_and_share_between_clients(queue):
    import pandas as pd

    frame = pd.DataFrame({"sku": ["A", "B"], "quantity": [8, 5]}).set_index("sku")
    job_id = queue.send(
        {"order:α": frame, "note": "sensitive", "cost": None}, workflow_id="run:α"
    )
    reader = RedisBackend(url=os.environ["DSTASK_REDIS_URL"])
    try:
        worker = RedisQueue(reader, queue.name)
        job = worker.receive("worker-a", block_ms=100)
        assert job.id == job_id
        assert job.workflow_id == "run:α"
        assert job.data["note"] == "sensitive"
        assert job.data["cost"] is None
        pd.testing.assert_frame_equal(job.data["order:α"], frame)
        assert worker.ack(job)
        assert not worker.ack(job)
    finally:
        reader.teardown()

    events = queue.audit()
    assert [row["event"] for row in events] == ["sent", "received", "acknowledged"]
    assert [row["consumer"] for row in events] == ["", "worker-a", "worker-a"]
    for row in events:
        assert set(row) == {
            "event_id",
            "time_ms",
            "event",
            "message_id",
            "consumer",
            "group",
            "workflow_id",
            "field_count",
        }
        assert row["group"] == "workers"
        assert row["message_id"] == job_id
        assert row["time_ms"] == int(row["event_id"].split("-")[0])
        assert row["workflow_id"] == "run:α"
        assert row["field_count"] == 3
    assert "sensitive" not in repr(events)
    assert queue.audit(start="(" + events[0]["event_id"], count=1) == events[1:2]
    assert queue.backend.redis.ttl(queue.stream) == -1
    assert queue.backend.redis.ttl(queue.audit_stream) == -1


def test_reclaim_failed_job_and_reject_stale_ack(queue):
    assert queue.receive("first", block_ms=10) is None
    job_id = queue.send({"request": b"\xff"})
    first = queue.receive("first")
    second_worker = RedisQueue(queue.backend, queue.name)
    assert second_worker.receive("second") is None
    assert second_worker.reclaim("second", min_idle_ms=60000) is None

    retry = second_worker.reclaim("second", min_idle_ms=0)
    assert retry.id == first.id == job_id
    assert retry.consumer == "second"
    assert retry.data == {"request": b"\xff"}
    assert not queue.ack(first)
    assert second_worker.ack(retry)
    assert second_worker.reclaim("third", min_idle_ms=0) is None
    assert [row["event"] for row in queue.audit()] == [
        "sent",
        "received",
        "reclaimed",
        "acknowledged",
    ]


def test_groups_process_independently(queue):
    other = RedisQueue(queue.backend, queue.name, group="billing")
    ids = [queue.send({"order": i}) for i in range(2)]
    for id_ in ids:
        job = queue.receive("a")
        assert job.id == id_
        assert queue.ack(job)
    billing = other.receive("a")
    assert billing.id == ids[0]
    with pytest.raises(ValueError, match="different queue or group"):
        queue.ack(billing)
    assert other.ack(billing)
    assert queue.audit()[-1]["group"] == "billing"


def test_unreadable_payload_remains_pending(queue):
    client = queue.backend.redis
    client.xadd(queue.stream, {"data:invalid": b"bad payload"})
    with pytest.raises(CodecError):
        queue.receive("worker")
    assert client.xpending(queue.stream, queue.group)["pending"] == 1
    assert [row["event"] for row in queue.audit()] == ["received"]


def test_wrong_audit_type_prevents_send_and_ack(queue):
    client = queue.backend.redis
    client.set(queue.audit_stream, b"wrongtype")
    with pytest.raises(ResponseError, match="WRONGTYPE"):
        queue.send({"job": 1})
    assert not client.exists(queue.stream)
    client.delete(queue.audit_stream)
    queue.send({"job": 2})
    job = queue.receive("worker")
    client.set(queue.audit_stream, b"wrongtype")
    with pytest.raises(ResponseError, match="WRONGTYPE"):
        queue.ack(job)
    assert client.xpending(queue.stream, queue.group)["pending"] == 1


def test_group_creation_propagates_non_busy_errors(queue):
    queue.backend.redis.set(queue.stream, b"wrongtype")
    with pytest.raises(ResponseError, match="WRONGTYPE"):
        queue.receive("worker")
