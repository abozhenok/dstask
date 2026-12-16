from collections import OrderedDict
from threading import Lock
from time import monotonic
from typing import Any

from .xcom_backend import XcomBackend


class MemoryBackend(XcomBackend):
    """Thread-safe cache local to this instance, useful for tests and examples."""

    def __init__(self, *, ttl: int | None = None, codec=None):
        super().__init__(ttl=ttl, codec=codec)
        self._entries: OrderedDict[str, tuple[float | None, bytes]] = OrderedDict()
        self._lock = Lock()

    def _expire(self, now: float) -> None:
        # A single TTL puts entries in expiration order, including overwrites.
        while self._entries:
            expires, _ = next(iter(self._entries.values()))
            if expires is None or expires > now:
                break
            self._entries.popitem(last=False)

    def push(self, key: str, value: Any) -> None:
        data = self.to_bytes(value)
        with self._lock:
            now = monotonic()
            self._expire(now)
            expires = None if self.ttl is None else now + self.ttl
            self._entries[key] = (expires, data)
            self._entries.move_to_end(key)

    def pull(self, key: str) -> Any:
        with self._lock:
            self._expire(monotonic())
            _, data = self._entries[key]
        return self.from_bytes(data)

    def delete(self, key: str) -> bool:
        with self._lock:
            self._expire(monotonic())
            return self._entries.pop(key, None) is not None
