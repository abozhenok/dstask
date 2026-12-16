"""Exercise the Node client in a separate process joined only by Redis."""

import os
import subprocess
from pathlib import Path
from uuid import uuid4

import pytest

pytestmark = pytest.mark.integration


def test_python_node_redis_exchange():
    url = os.getenv("DSTASK_REDIS_URL")
    if os.getenv("DSTASK_NODE_TESTS") != "1" or not url:
        pytest.skip("Set DSTASK_NODE_TESTS=1 and DSTASK_REDIS_URL to test Node")

    import pandas as pd

    from dstask import Exchange, RedisBackend, XCom

    run = f"node/{uuid4().hex}:✓"
    backend = RedisBackend(url=url, ttl=60)
    direct = Exchange(backend)
    scoped = XCom(backend, run, "東京 /:!*'()")
    orders = pd.DataFrame({"qty": [3, 5]}, index=pd.Index(["A", "B"], name="sku"))
    metadata = {"values": [True, None, 0.125, "東京", 2**70 + 7, b"\x00\xff"]}
    try:
        direct.put(run, b"\x00\xff\x01")
        scoped.put_many({"orders": orders, "metadata": metadata})
        subprocess.run(
            ["node", "interop.js", run],
            cwd=Path(__file__).resolve().parents[2] / "clients" / "node",
            check=True,
            timeout=30,
        )

        assert direct.get(run) == b"\x01\xff\x00"
        result = scoped.get_many(["reply", "echoed", "totals"])
        assert result["reply"] == {"from": "node", "metadata": metadata}
        pd.testing.assert_frame_equal(result["echoed"], orders)
        pd.testing.assert_frame_equal(
            result["totals"], pd.DataFrame({"total": [6, 10]}, dtype="int32")
        )
        with pytest.raises(KeyError):
            scoped.get("metadata")
    finally:
        backend.teardown()


def test_compressed_node_exchange_and_queue():
    url = os.getenv("DSTASK_REDIS_URL")
    if os.getenv("DSTASK_NODE_TESTS") != "1" or not url:
        pytest.skip("Set DSTASK_NODE_TESTS=1 and DSTASK_REDIS_URL to test Node")

    import pandas as pd

    from dstask import RedisBackend, RedisQueue, TransferCodec, XCom

    run = f"transfer-{uuid4().hex}"
    backend = RedisBackend(url=url, ttl=60, codec=TransferCodec())
    cache = XCom(backend, run)
    queue = RedisQueue(backend, run)
    orders = pd.DataFrame({"units": range(100000), "label": ["東"] * 100000})
    blob = bytes([23]) * 250000
    items = [12] * 80000
    try:
        cache.put_many({"orders": orders, "blob": blob})
        queue.send({"orders": orders, "items": items})
        subprocess.run(
            ["node", "transfer-interop.js", run],
            cwd=Path(__file__).resolve().parents[2] / "clients" / "node",
            check=True,
            timeout=30,
        )
        assert backend.redis.get(cache._key("reply")).startswith(b"dstask:1:zlib:")
        assert backend.redis.get(cache._key("returned")).startswith(b"dstask:1:zlib:")
        assert cache.get("returned") == blob
        pd.testing.assert_frame_equal(cache.get("reply"), orders)
        message = queue.receive("python")
        pd.testing.assert_frame_equal(message.data["orders"], orders)
        assert message.data["items"] == items
        assert message.data["price"] == 4
        assert queue.ack(message)
        assert [row["event"] for row in queue.audit()] == [
            "sent",
            "received",
            "acknowledged",
        ] * 2
    finally:
        backend.redis.delete(queue.stream, queue.audit_stream)
        backend.teardown()
