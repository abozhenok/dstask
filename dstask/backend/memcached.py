from typing import Any

from .xcom_backend import XcomBackend


class MemcachedBackend(XcomBackend):
    """A pooled Memcached client with acknowledged writes and deletes."""

    def __init__(
        self,
        host: str = "localhost",
        port: int = 11211,
        *,
        client=None,
        ttl: int | None = None,
        codec=None,
    ):
        super().__init__(ttl=ttl, codec=codec)
        # Memcached interprets larger expiration values as absolute timestamps.
        if ttl is not None and ttl > 30 * 24 * 60 * 60:
            raise ValueError("Memcached ttl cannot exceed 30 days")
        self._owns_client = client is None
        if client is None:
            try:
                from pymemcache.client.base import PooledClient
            except ImportError as exc:
                raise ImportError("Install 'dstask[memcached]' for Memcached") from exc
            client = PooledClient((host, port), connect_timeout=5, timeout=5)
        self.client = client

    def push(self, key: str, value: Any) -> None:
        stored = self.client.set(
            key, self.to_bytes(value), expire=self.ttl or 0, noreply=False
        )
        if not stored:
            raise RuntimeError(f"Memcached did not store {key!r}")

    def pull(self, key: str) -> Any:
        return self._decode(key, self.client.get(key))

    def delete(self, key: str) -> bool:
        return bool(self.client.delete(key, noreply=False))

    def teardown(self) -> None:
        if self._owns_client:
            self.client.close()
