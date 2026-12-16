import sys
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import AsyncMock, Mock, patch

import pytest

from dstask.backend import (
    AsyncRedisBackend,
    MemcachedBackend,
    MemoryBackend,
    RedisBackend,
    XcomBackend,
)
from dstask.codec import Codec, CodecError


@pytest.mark.parametrize("ttl", [0, -1, True, 1.5, "60"])
def test_ttl_must_be_positive_integer_seconds(ttl):
    with pytest.raises(ValueError, match="ttl"):
        MemoryBackend(ttl=ttl)


def test_memory_values_are_snapshots_and_reads_are_non_destructive():
    cache = MemoryBackend()
    original = {"names": ["Ada"]}
    cache.push("key", original)
    original["names"].append("Grace")
    cache.pull("key")["names"].clear()
    with pytest.raises(CodecError):
        cache.push("key", object())
    cache.teardown()
    assert cache.pull("key") == {"names": ["Ada"]}
    assert cache.delete("key") is True
    assert cache.delete("key") is False
    with pytest.raises(KeyError, match="key"):
        cache.pull("key")


def test_memory_overwrite_refreshes_ttl_and_expiration_is_inclusive(monkeypatch):
    clock = Mock(return_value=100)
    monkeypatch.setattr("dstask.backend.memory.monotonic", clock)
    cache = MemoryBackend(ttl=10)
    cache.push("a", 1)
    cache.push("b", 2)
    clock.return_value = 105
    cache.push("a", 3)
    clock.return_value = 110
    with pytest.raises(KeyError, match="b"):
        cache.pull("b")
    assert cache.pull("a") == 3
    clock.return_value = 115
    assert cache.delete("a") is False


def test_memory_shared_between_threads():
    cache = MemoryBackend(ttl=60)

    def exchange(index):
        key = str(index)
        cache.push(key, index)
        return cache.pull(key)

    with ThreadPoolExecutor(max_workers=4) as workers:
        assert list(workers.map(exchange, range(100))) == list(range(100))


def test_custom_codec_can_store_empty_bytes():
    codec = Mock()
    codec.dumps.return_value = b""
    codec.loads.return_value = None
    client = Mock()
    cache = RedisBackend(client=client, codec=codec)
    cache.push("key", None)
    codec.dumps.assert_called_once_with(None)
    client.set.assert_called_once_with("key", b"", ex=None)
    client.get.return_value = b""
    assert cache.pull("key") is None
    codec.loads.assert_called_once_with(b"")


def test_legacy_backend_only_needs_push_and_pull():
    class CustomBackend(XcomBackend):
        def push(self, key, value):
            self.value = self.to_bytes(value)

        def pull(self, key):
            return self.from_bytes(self.value)

    custom = CustomBackend()
    custom.push("key", 42)
    assert custom.pull("key") == 42
    custom.teardown()
    with pytest.raises(NotImplementedError):
        custom.delete("key")


@pytest.mark.parametrize(
    "args, expected",
    [
        ((), {"host": "localhost", "port": 6379, "db": 0}),
        (("example", 6380, "2"), {"host": "example", "port": 6380, "db": "2"}),
    ],
)
def test_redis_endpoint_and_owned_client(args, expected):
    with patch("dstask.backend.redis.Redis") as redis:
        cache = RedisBackend(*args)
        redis.assert_called_once_with(**expected)
        cache.teardown()
        redis.return_value.close.assert_called_once_with()


@pytest.mark.parametrize("backend", [RedisBackend, AsyncRedisBackend])
def test_redis_rejects_conflicting_configuration(backend):
    with pytest.raises(ValueError, match="Choose one"):
        backend(url="redis://example", client=Mock())
    with pytest.raises(ValueError, match="Choose one"):
        backend(db=2, url="redis://example")


def test_redis_url_passed_to_driver():
    with patch("dstask.backend.redis.Redis") as redis:
        url = "rediss://cache.example:6380/2"
        cache = RedisBackend(url=url)
        redis.from_url.assert_called_once_with(url)
        cache.teardown()
        redis.from_url.return_value.close.assert_called_once_with()


@pytest.mark.parametrize("backend", [RedisBackend, MemcachedBackend])
def test_borrowed_clients_distinguish_cache_miss_and_propagate_errors(backend):
    client = Mock()
    cache = backend(client=client, ttl=15)
    cache.push("key", None)
    if backend is RedisBackend:
        client.set.assert_called_once_with("key", Codec.dumps(None), ex=15)
    else:
        client.set.assert_called_once_with(
            "key", Codec.dumps(None), expire=15, noreply=False
        )
    client.get.side_effect = [Codec.dumps(None), None, ConnectionError("offline")]
    assert cache.pull("key") is None
    with pytest.raises(KeyError, match="key"):
        cache.pull("key")
    with pytest.raises(ConnectionError, match="offline"):
        cache.pull("key")
    client.set.return_value = False
    with pytest.raises(RuntimeError, match="did not store"):
        cache.push("key", 42)
    client.delete.side_effect = [1, 0]
    assert cache.delete("key") is True
    assert cache.delete("key") is False
    if backend is MemcachedBackend:
        client.delete.assert_called_with("key", noreply=False)
    cache.teardown()
    client.close.assert_not_called()


@pytest.mark.asyncio
async def test_async_redis_awaits_commands_and_respects_client_ownership():
    client = AsyncMock()
    cache = AsyncRedisBackend(client=client, ttl=15)
    await cache.push("key", 42)
    client.set.assert_awaited_once_with("key", Codec.dumps(42), ex=15)
    client.get.side_effect = [Codec.dumps(42), None]
    assert await cache.pull("key") == 42
    with pytest.raises(KeyError, match="key"):
        await cache.pull("key")
    client.set.return_value = False
    with pytest.raises(RuntimeError, match="did not store"):
        await cache.push("key", 42)
    client.delete.side_effect = [1, 0]
    assert await cache.delete("key") is True
    assert await cache.delete("key") is False
    await cache.teardown()
    client.aclose.assert_not_awaited()


@pytest.mark.asyncio
async def test_async_redis_url_owns_client():
    with patch("dstask.backend.async_redis.AsyncRedis") as redis:
        redis.from_url.return_value = AsyncMock()
        cache = AsyncRedisBackend(url="redis://cache/1")
        redis.from_url.assert_called_once_with("redis://cache/1")
        await cache.teardown()
        redis.from_url.return_value.aclose.assert_awaited_once_with()


def test_memcached_expiry_limit_and_no_expiry():
    client = Mock()
    month = 30 * 24 * 60 * 60
    with pytest.raises(ValueError, match="30 days"):
        MemcachedBackend(client=client, ttl=month + 1)
    for ttl in (None, month):
        cache = MemcachedBackend(client=client, ttl=ttl)
        cache.push("key", 42)
        client.set.assert_called_with(
            "key", Codec.dumps(42), expire=ttl or 0, noreply=False
        )


def test_memcached_client_created_lazily_and_closed():
    pytest.importorskip("pymemcache")
    with patch("pymemcache.client.base.PooledClient") as factory:
        cache = MemcachedBackend("example", 11311)
        assert factory.call_args.args == (("example", 11311),)
        cache.teardown()
        factory.return_value.close.assert_called_once_with()


def test_memcached_dependency_error_is_actionable(monkeypatch):
    monkeypatch.setitem(sys.modules, "pymemcache.client.base", None)
    with pytest.raises(ImportError, match=r"dstask\[memcached\]"):
        MemcachedBackend()
