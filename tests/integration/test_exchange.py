"""Exchange values through real services, using only per-test keys with a TTL."""

import multiprocessing
import os
import time
from functools import partial
from uuid import uuid4

import pytest

from dstask import (
    AsyncRedisBackend,
    AsyncXCom,
    MemcachedBackend,
    RedisBackend,
    XCom,
    ds_task,
)

pytestmark = pytest.mark.integration


def _configured(name):
    value = os.getenv(name)
    if not value:
        pytest.skip(f"Set {name} to run these integration tests")
    return value


@pytest.fixture(params=["redis", "memcached"])
def backend_factory(request):
    if request.param == "redis":
        return partial(RedisBackend, url=_configured("DSTASK_REDIS_URL"))
    return partial(
        MemcachedBackend,
        host=_configured("DSTASK_MEMCACHED_HOST"),
        port=int(os.getenv("DSTASK_MEMCACHED_PORT", "11211")),
    )


@pytest.fixture
def exchange(backend_factory):
    scope = XCom(backend_factory(ttl=60), uuid4().hex, "batch")
    try:
        yield scope
    finally:
        scope.clean_up()


def _sales():
    import pandas as pd

    return pd.DataFrame({"units": [4, 7]}, index=pd.Index(["A", "B"], name="sku"))


def _produce(backend_factory, workflow_id, task_id):
    @ds_task(
        backend=backend_factory(ttl=60),
        workflow_id=workflow_id,
        task_id=task_id,
        last_task=True,
    )
    def publish():
        return {"sales": _sales(), "price": 3}

    publish()


def test_worker_handoff(backend_factory, exchange):
    # Spawn a clean interpreter so the workers cannot share Python objects.
    worker = multiprocessing.get_context("spawn").Process(
        target=_produce,
        args=(backend_factory, exchange.workflow_id, exchange.task_id),
    )
    worker.start()
    worker.join(timeout=30)
    if worker.is_alive():
        worker.kill()
        worker.join()
        pytest.fail("Producer did not finish within 30 seconds")
    assert worker.exitcode == 0

    @ds_task(
        backend=exchange.backend,
        workflow_id=exchange.workflow_id,
        task_id=exchange.task_id,
    )
    def consume(sales, price):
        import pandas as pd

        pd.testing.assert_frame_equal(sales, _sales())
        return {"total": int(sales["units"].sum()) * price}

    consume()
    assert exchange.get("total") == 33


def test_isolation_misses_and_deletion(exchange):
    exchange.put("value", None)
    assert exchange.get("value") is None
    for other in (
        XCom(exchange.backend, exchange.workflow_id, "other"),
        XCom(exchange.backend, uuid4().hex, exchange.task_id),
    ):
        with pytest.raises(KeyError):
            other.get("value")
    assert exchange.delete("value") is True
    with pytest.raises(KeyError):
        exchange.get("value")
    assert exchange.delete("value") is False


def test_expiration(backend_factory, exchange):
    writer = XCom(backend_factory(ttl=2), exchange.workflow_id, exchange.task_id)
    try:
        writer.put("temp", 42)
    finally:
        writer.clean_up()
    assert exchange.get("temp") == 42
    deadline = time.monotonic() + 6
    while time.monotonic() < deadline:
        try:
            exchange.get("temp")
        except KeyError:
            return
        time.sleep(0.1)
    pytest.fail("Cache entry outlived its TTL")


@pytest.mark.asyncio
async def test_sync_and_async_redis_interoperate():
    url = _configured("DSTASK_REDIS_URL")
    run = uuid4().hex
    sync = XCom(RedisBackend(url=url, ttl=60), run, "batch")
    peer = AsyncXCom(AsyncRedisBackend(url=url, ttl=60), run, "batch")

    @ds_task(backend=peer.backend, workflow_id=run, task_id="batch")
    async def double(value):
        return {"result": value * 2}

    try:
        sync.put("value", 21)
        await double()
        assert sync.get("result") == 42
        assert await peer.delete("result") is True
        with pytest.raises(KeyError):
            sync.get("result")
    finally:
        await peer.clean_up()
        sync.clean_up()
