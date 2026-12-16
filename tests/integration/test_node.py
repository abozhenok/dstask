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
