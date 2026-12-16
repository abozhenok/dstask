from collections.abc import Iterable, Mapping
from typing import Any

from redis import Redis

from .xcom_backend import XcomBackend


def _redis_client(factory, host, port, db, url, client):
    if url is not None or client is not None:
        if any(option is not None for option in (host, port, db)) or (
            url is not None and client is not None
        ):
            raise ValueError("Choose one of host/port/db, url, or client")
        return client if client is not None else factory.from_url(url)
    return factory(
        host="localhost" if host is None else host,
        port=6379 if port is None else port,
        db=0 if db is None else db,
    )


def _check_writes(replies, count):
    if len(replies) != count or not all(reply is True for reply in replies):
        raise RuntimeError("Redis did not acknowledge every write")


class RedisBackend(XcomBackend):
    """Use Redis in binary mode. An injected client remains caller-owned."""

    def __init__(
        self,
        host: str | None = None,
        port: int | None = None,
        db: int | str | None = None,
        *,
        url: str | None = None,
        client: Redis | None = None,
        ttl: int | None = None,
        codec=None,
    ):
        super().__init__(ttl=ttl, codec=codec)
        self._owns_client = client is None
        self.redis = _redis_client(Redis, host, port, db, url, client)

    def push(self, key: str, value: Any) -> None:
        if not self.redis.set(key, self.to_bytes(value), ex=self.ttl):
            raise RuntimeError(f"Redis did not store {key!r}")

    def pull(self, key: str) -> Any:
        return self._decode(key, self.redis.get(key))

    def push_many(self, mapping: Mapping[str, Any]) -> None:
        if not mapping:
            return
        with self.redis.pipeline(transaction=False) as pipeline:
            for key, value in mapping.items():
                pipeline.set(key, self.to_bytes(value), ex=self.ttl)
            _check_writes(pipeline.execute(), len(mapping))

    def pull_many(self, keys: Iterable[str]) -> dict[str, Any]:
        names = list(dict.fromkeys(keys))
        if not names:
            return {}
        values = self.redis.mget(names)
        return {
            key: self._decode(key, data)
            for key, data in zip(names, values, strict=True)
        }

    def delete(self, key: str) -> bool:
        return bool(self.redis.delete(key))

    def teardown(self) -> None:
        if self._owns_client:
            self.redis.close()
