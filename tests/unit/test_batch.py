import sqlite3
from unittest.mock import AsyncMock, MagicMock, Mock, call

import pytest

from dstask.backend import (
    AsyncCacheBackend,
    AsyncRedisBackend,
    CacheBackend,
    MemcachedBackend,
    MemoryBackend,
    RedisBackend,
    SQLiteBackend,
    XcomBackend,
)
from dstask.codec import Codec, CodecError


@pytest.mark.parametrize("backend", [MemoryBackend, lambda: SQLiteBackend(":memory:")])
def test_local_batch_snapshot_order_overwrite_and_missing_values(backend):
    cache = backend()
    try:
        cache.push_many({})
        assert cache.pull_many([]) == {}
        original = {"x": [1], "y": None}
        cache.push_many(original)
        original["x"].append(2)
        actual = cache.pull_many(iter(["y", "x", "y"]))
        assert list(actual) == ["y", "x"]
        assert actual == {"x": [1], "y": None}
        with pytest.raises(CodecError):
            cache.push_many({"x": 99, "bad": object()})
        assert cache.pull("x") == [1]
        cache.push_many({"x": 3})
        assert cache.pull("x") == 3
        assert cache.delete("y") is True
        with pytest.raises(KeyError, match="y"):
            cache.pull_many(["x", "y"])
    finally:
        cache.teardown()


def test_sqlite_writer_sets_lifetime_and_expired_values_are_reclaimed(
    tmp_path, monkeypatch
):
    path = tmp_path / "cache.db"
    clock = Mock(return_value=100)
    monkeypatch.setattr("dstask.backend.sqlite.time", clock)
    writer = SQLiteBackend(path, ttl=10)
    reader = SQLiteBackend(path)
    try:
        writer.push_many({"x": 0, "y": 1})
        clock.return_value = 105
        writer.push("x", 2)
        clock.return_value = 110
        assert reader.pull("x") == 2
        with pytest.raises(KeyError, match="y"):
            reader.pull("y")
        assert reader.delete("y") is False
        reader.push("persistent", 3)
        clock.return_value = 115
        with pytest.raises(KeyError, match="x"):
            reader.pull("x")
        assert writer.pull("persistent") == 3
        # Rewinding the clock cannot resurrect keys swept during the last write.
        clock.return_value = 100
        with pytest.raises(KeyError, match="y"):
            reader.pull("y")
    finally:
        writer.teardown()
        reader.teardown()


def test_sqlite_batches_above_sql_parameter_limit():
    cache = SQLiteBackend(":memory:")
    try:
        values = {str(i): i for i in range(1100)}
        values["quoted ' ?"] = 1
        cache.push_many(values)
        assert cache.pull_many(iter(values)) == values
    finally:
        cache.teardown()


def test_sqlite_rejects_invalid_file(tmp_path):
    path = tmp_path / "bad.db"
    path.write_bytes(b"This file is not a SQLite database")
    with pytest.raises(sqlite3.DatabaseError):
        SQLiteBackend(path)


def test_cache_callbacks_wrap_a_mapping_and_use_fallback_batches():
    values = {}
    cache = CacheBackend(
        get=values.get,
        set=values.__setitem__,
        delete=lambda key: values.pop(key, None) is not None,
    )
    cache.push_many({"a": 1, "b": None})
    assert values == {"a": Codec.dumps(1), "b": Codec.dumps(None)}
    assert cache.pull_many(iter(["a", "b"])) == {"a": 1, "b": None}
    assert cache.delete("a") is True
    assert cache.delete("a") is False
    with pytest.raises(KeyError, match="a"):
        cache.pull("a")


def test_cache_client_uses_requested_ttl_parameter_and_does_not_take_ownership():
    client = Mock()
    cache = CacheBackend(client, ttl=20, ttl_keyword="expire")
    cache.push("a", 1)
    client.set.assert_called_once_with("a", Codec.dumps(1), expire=20)
    client.set.return_value = False
    with pytest.raises(RuntimeError, match="did not store"):
        CacheBackend(client, ttl=30).push("b", 2)
    client.set.assert_called_with("b", Codec.dumps(2), timeout=30)
    cache.teardown()
    client.close.assert_not_called()


@pytest.mark.parametrize("client", [{}, AsyncMock()])
def test_cache_rejects_incomplete_or_async_interfaces(client):
    with pytest.raises(TypeError, match="synchronous"):
        CacheBackend(client)


def test_cache_rejects_callbacks_returning_coroutines_and_other_awaitables():
    client = Mock()
    coroutine = AsyncMock()()
    client.set.return_value = coroutine
    cache = CacheBackend(client)
    with pytest.raises(TypeError, match="synchronous"):
        cache.push("key", 1)
    assert coroutine.cr_frame is None

    class Awaitable:
        def __await__(self):
            yield

    client.delete.return_value = Awaitable()
    with pytest.raises(TypeError, match="synchronous"):
        cache.delete("key")


@pytest.mark.asyncio
async def test_async_cache_awaits_callbacks_and_checks_replies():
    client = AsyncMock()
    client.set.side_effect = [None, False]
    cache = AsyncCacheBackend(client, ttl=15, ttl_keyword="expire")
    await cache.push("x", None)
    client.set.assert_awaited_once_with("x", Codec.dumps(None), expire=15)
    with pytest.raises(RuntimeError, match="did not store"):
        await cache.push("x", 1)
    client.get.side_effect = [Codec.dumps(None), None]
    assert await cache.pull("x") is None
    with pytest.raises(KeyError, match="missing"):
        await cache.pull("missing")
    client.delete.return_value = 1
    assert await cache.delete("x") is True
    client.delete.assert_awaited_once_with("x")
    await cache.teardown()
    client.aclose.assert_not_called()


@pytest.mark.asyncio
async def test_async_cache_supports_wrappers_returning_coroutines_and_batches():
    values = {}
    get = AsyncMock(side_effect=values.get)
    put = AsyncMock(side_effect=values.__setitem__)
    remove = AsyncMock(side_effect=lambda key: values.pop(key, None) is not None)
    cache = AsyncCacheBackend(
        get=lambda key: get(key),
        set=lambda key, data: put(key, data),
        delete=lambda key: remove(key),
    )
    await cache.push_many({"x": 1, "y": 2})
    assert values == {"x": Codec.dumps(1), "y": Codec.dumps(2)}
    assert await cache.pull_many(iter(["x", "y", "x"])) == {"x": 1, "y": 2}
    assert get.await_count == 2
    assert await cache.delete("x") is True
    assert await cache.delete("x") is False


@pytest.mark.asyncio
async def test_custom_async_backend_inherits_batch_fallback():
    class CustomBackend(XcomBackend):
        async def push(self, key, value):
            stored[key] = value

        async def pull(self, key):
            return stored[key]

    stored = {}
    cache = CustomBackend()
    await cache.push_many({"x": 1, "y": 2})
    assert await cache.pull_many(["y", "x"]) == {"y": 2, "x": 1}


def test_redis_batch_queues_sets_and_uses_one_mget():
    client = MagicMock()
    cache = RedisBackend(client=client, ttl=15)
    cache.push_many({})
    assert cache.pull_many([]) == {}
    client.pipeline.assert_not_called()
    client.mget.assert_not_called()
    pipeline = client.pipeline.return_value.__enter__.return_value
    pipeline.execute.return_value = [True, True]
    cache.push_many({"a": 1, "b": None})
    client.pipeline.assert_called_once_with(transaction=False)
    assert pipeline.set.call_args_list == [
        call("a", Codec.dumps(1), ex=15),
        call("b", Codec.dumps(None), ex=15),
    ]
    pipeline.execute.assert_called_once_with()
    client.mget.return_value = [Codec.dumps(None), Codec.dumps(1)]
    assert cache.pull_many(iter(["b", "a", "b"])) == {"b": None, "a": 1}
    client.mget.assert_called_once_with(["b", "a"])
    client.mget.return_value = [Codec.dumps(1), None]
    with pytest.raises(KeyError, match="b"):
        cache.pull_many(["a", "b"])
    client.mget.return_value = [Codec.dumps(1)]
    with pytest.raises(ValueError):
        cache.pull_many(["a", "b"])


@pytest.mark.parametrize("replies", [[True], [True, False], [True, Exception()]])
def test_redis_checks_every_reply(replies):
    client = MagicMock()
    cache = RedisBackend(client=client)
    pipeline = client.pipeline.return_value.__enter__.return_value
    pipeline.execute.return_value = replies
    with pytest.raises(RuntimeError, match="acknowledge"):
        cache.push_many({"a": 1, "b": 2})


@pytest.mark.asyncio
async def test_async_redis_awaits_one_pipeline_and_mget():
    client = MagicMock()
    client.mget = AsyncMock(return_value=[Codec.dumps(1), Codec.dumps(2)])
    pipeline = client.pipeline.return_value.__aenter__.return_value = Mock()
    pipeline.execute = AsyncMock(return_value=[True, True])
    cache = AsyncRedisBackend(client=client, ttl=60)
    await cache.push_many({})
    assert await cache.pull_many([]) == {}
    client.pipeline.assert_not_called()
    client.mget.assert_not_called()
    await cache.push_many({"a": 1, "b": 2})
    client.pipeline.assert_called_once_with(transaction=False)
    assert pipeline.set.call_args_list == [
        call("a", Codec.dumps(1), ex=60),
        call("b", Codec.dumps(2), ex=60),
    ]
    pipeline.execute.assert_awaited_once_with()
    assert await cache.pull_many(iter(["a", "b"])) == {"a": 1, "b": 2}
    client.mget.assert_awaited_once_with(["a", "b"])
    pipeline.execute.return_value = [False]
    with pytest.raises(RuntimeError, match="acknowledge"):
        await cache.push_many({"a": 2})


def test_memcached_batch_requires_replies_and_reports_missing_keys():
    client = Mock()
    cache = MemcachedBackend(client=client, ttl=15)
    cache.push_many({})
    assert cache.pull_many([]) == {}
    client.set_many.assert_not_called()
    client.get_many.assert_not_called()
    client.set_many.return_value = []
    cache.push_many({"a": 1, "b": None})
    encoded = {"a": Codec.dumps(1), "b": Codec.dumps(None)}
    client.set_many.assert_called_once_with(encoded, expire=15, noreply=False)
    client.get_many.return_value = encoded
    data = cache.pull_many(iter(["b", "a", "b"]))
    assert list(data) == ["b", "a"]
    assert data == {"a": 1, "b": None}
    client.get_many.assert_called_once_with(["b", "a"])
    with pytest.raises(KeyError, match="missing"):
        cache.pull_many(["a", "missing"])
    client.set_many.return_value = ["denied"]
    with pytest.raises(RuntimeError, match="denied"):
        cache.push_many({"a": 1, "denied": 2})
