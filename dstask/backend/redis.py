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

    def delete(self, key: str) -> bool:
        return bool(self.redis.delete(key))

    def teardown(self) -> None:
        if self._owns_client:
            self.redis.close()
