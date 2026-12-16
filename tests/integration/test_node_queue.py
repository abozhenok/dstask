"""Python and Node share a Redis consumer group, pending list and audit stream."""

import os
import subprocess
from pathlib import Path
from uuid import uuid4

import pytest

from dstask import RedisBackend, RedisQueue


@pytest.mark.integration
def test_node_worker_receives_reclaims_and_sends():
    url = os.getenv("DSTASK_REDIS_URL")
    if os.getenv("DSTASK_NODE_TESTS") != "1" or not url:
        pytest.skip("Set DSTASK_NODE_TESTS=1 and DSTASK_REDIS_URL to test Node")

    import pandas as pd

    cache = RedisBackend(url=url)
    queue = RedisQueue(cache, f"node:queue/{uuid4().hex}")
    orders = pd.DataFrame({"units": [2, 3]})
    try:
        queue.send({"retry": True})
        abandoned = queue.receive("python")
        first = queue.send({"orders": orders, "unit price": 4}, workflow_id="run:東京")
        subprocess.run(
            ["node", "queue-interop.js", queue.name],
            cwd=Path(__file__).resolve().parents[2] / "clients" / "node",
            check=True,
            timeout=30,
        )
        assert not queue.ack(abandoned)
        reply = queue.receive("python")
        assert reply.workflow_id == "run:東京"
        assert reply.data["revenue"] == 20
        assert reply.data["note"] == b"\xff"
        pd.testing.assert_frame_equal(reply.data["orders"], orders)
        assert queue.ack(reply)
        events = queue.audit()
        assert [e["event"] for e in events if e["message_id"] == first] == [
            "sent",
            "received",
            "acknowledged",
        ]
        assert [e["event"] for e in events if e["message_id"] == abandoned.id] == [
            "sent",
            "received",
            "reclaimed",
            "acknowledged",
        ]
    finally:
        cache.redis.delete(queue.stream, queue.audit_stream)
        cache.teardown()
