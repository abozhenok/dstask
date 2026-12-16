from inspect import isawaitable, iscoroutine, iscoroutinefunction
from typing import Any

from .xcom_backend import XcomBackend


def _synchronous(result):
    # Some async drivers expose ordinary functions returning coroutines.
    if isawaitable(result):
        if iscoroutine(result):
            result.close()
        raise TypeError("CacheBackend requires a synchronous client")
    return result


class _CacheAdapter(XcomBackend):
    _async = False

    def __init__(
        self,
        client=None,
        *,
        get=None,
        set=None,
        delete=None,
        ttl: int | None = None,
        ttl_keyword: str = "timeout",
        codec=None,
    ):
        super().__init__(ttl=ttl, codec=codec)
        self._get = get if get is not None else getattr(client, "get", None)
        self._set = set if set is not None else getattr(client, "set", None)
        self._delete = delete if delete is not None else getattr(client, "delete", None)
        for method in (self._get, self._set, self._delete):
            if not callable(method) or (
                not self._async and iscoroutinefunction(method)
            ):
                mode = "asynchronous" if self._async else "synchronous"
                raise TypeError(f"Provide {mode} get, set and delete methods")
        self._options = {} if ttl is None else {ttl_keyword: ttl}


class CacheBackend(_CacheAdapter):
    """Adapt a caller-owned cache or three synchronous binary callbacks.

    get(key) must return bytes or None on a miss. set(key, data) may return
    None on success or False on rejection. delete(key) returns a boolean.
    With no TTL the client's own expiration policy applies.
    """

    def push(self, key: str, value: Any) -> None:
        result = self._set(key, self.to_bytes(value), **self._options)
        if _synchronous(result) is False:
            raise RuntimeError(f"Cache did not store {key!r}")

    def pull(self, key: str) -> Any:
        return self._decode(key, _synchronous(self._get(key)))

    def delete(self, key: str) -> bool:
        return bool(_synchronous(self._delete(key)))


class AsyncCacheBackend(_CacheAdapter):
    """Adapt caller-owned async callbacks with the same contract as CacheBackend."""

    _async = True

    async def push(self, key: str, value: Any) -> None:
        result = await self._set(key, self.to_bytes(value), **self._options)
        if result is False:
            raise RuntimeError(f"Cache did not store {key!r}")

    async def pull(self, key: str) -> Any:
        return self._decode(key, await self._get(key))

    async def delete(self, key: str) -> bool:
        return bool(await self._delete(key))

    async def teardown(self) -> None:
        """The caller keeps ownership of the client."""
