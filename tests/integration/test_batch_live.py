"""Exercise batch driver calls against real caches and independent readers."""

import os
import time
from uuid import uuid4

import pytest

from dstask.backend import (
    AsyncRedisBackend,
    MemcachedBackend,
    RedisBackend,
    SQLiteBackend,
)

pytestmark = pytest.mark.integration


def _configured(name):
    if not os.getenv(name):
        pytest.skip(f"Set {name} to run this integration test")
    return os.environ[name]


@pytest.mark.parametrize("driver", ["redis", "memcached", "sqlite"])
def test_batch_shared_between_clients_and_expires(driver, tmp_path):
    if driver == "redis":
        backend = RedisBackend
        options = {"url": _configured("DSTASK_REDIS_URL")}
    elif driver == "memcached":
        backend = MemcachedBackend
        options = {
            "host": _configured("DSTASK_MEMCACHED_HOST"),
            "port": int(os.getenv("DSTASK_MEMCACHED_PORT", "11211")),
        }
    else:
        backend = SQLiteBackend
        options = {"path": tmp_path / "cache.db"}

    keys = [f"dstask:test:{uuid4().hex}" for _ in range(2)]
    payload = {keys[0]: None, keys[1]: (b"\x00\xff", 42)}
    writer = backend(**options, ttl=2)
    try:
        writer.push_many(payload)
    finally:
        writer.teardown()

    reader = backend(**options)
    try:
        assert reader.pull_many(reversed(keys)) == payload
        assert reader.pull(keys[1]) == (b"\x00\xff", 42)
        assert reader.delete(keys[1]) is True
        with pytest.raises(KeyError, match=keys[1]):
            reader.pull_many(keys)
        deadline = time.monotonic() + 6
        while time.monotonic() < deadline:
            try:
                reader.pull_many([keys[0]])
            except KeyError:
                return
            time.sleep(0.1)
        pytest.fail("Batch write outlived its TTL")
    finally:
        reader.teardown()


@pytest.mark.asyncio
async def test_redis_batches_are_interoperable():
    url = _configured("DSTASK_REDIS_URL")
    sync = RedisBackend(url=url, ttl=60)
    peer = AsyncRedisBackend(url=url, ttl=60)
    keys = [f"dstask:test:{uuid4().hex}" for _ in range(2)]
    data = {keys[0]: [1, 2], keys[1]: None}
    try:
        await peer.push_many(data)
        assert sync.pull_many(keys) == data
        assert all(0 < sync.redis.ttl(key) <= 60 for key in keys)
        sync.push_many({keys[0]: 3})
        assert await peer.pull_many(keys) == {keys[0]: 3, keys[1]: None}
        assert sync.delete(keys[1]) is True
        with pytest.raises(KeyError, match=keys[1]):
            await peer.pull_many(keys)
    finally:
        sync.teardown()
        await peer.teardown()
