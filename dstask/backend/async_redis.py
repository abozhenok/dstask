from collections.abc import Iterable, Mapping
from typing import Any

from redis.asyncio import Redis as AsyncRedis

from .redis import _check_writes, _redis_client
from .xcom_backend import XcomBackend


class AsyncRedisBackend(XcomBackend):
    """Async Redis in binary mode. Await teardown to close owned clients."""

    def __init__(
        self,
        host: str | None = None,
        port: int | None = None,
        db: int | str | None = None,
        *,
        url: str | None = None,
        client: AsyncRedis | None = None,
        ttl: int | None = None,
        codec=None,
    ):
        super().__init__(ttl=ttl, codec=codec)
        self._owns_client = client is None
        self.redis = _redis_client(AsyncRedis, host, port, db, url, client)

    async def push(self, key: str, value: Any) -> None:
        if not await self.redis.set(key, self.to_bytes(value), ex=self.ttl):
            raise RuntimeError(f"Redis did not store {key!r}")

    async def pull(self, key: str) -> Any:
        return self._decode(key, await self.redis.get(key))

    async def push_many(self, mapping: Mapping[str, Any]) -> None:
        if not mapping:
            return
        async with self.redis.pipeline(transaction=False) as pipeline:
            for key, value in mapping.items():
                pipeline.set(key, self.to_bytes(value), ex=self.ttl)
            _check_writes(await pipeline.execute(), len(mapping))

    async def pull_many(self, keys: Iterable[str]) -> dict[str, Any]:
        names = list(dict.fromkeys(keys))
        if not names:
            return {}
        values = await self.redis.mget(names)
        return {
            key: self._decode(key, data)
            for key, data in zip(names, values, strict=True)
        }

    async def delete(self, key: str) -> bool:
        return bool(await self.redis.delete(key))

    async def teardown(self) -> None:
        if self._owns_client:
            await self.redis.aclose()
