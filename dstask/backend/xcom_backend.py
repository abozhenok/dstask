from abc import ABC, abstractmethod
from collections.abc import Awaitable, Iterable, Mapping
from inspect import iscoroutinefunction
from typing import Any

from ..codec import Codec


class XcomBackend(ABC):
    """Cache interface. Missing keys raise KeyError, even when None is storable."""

    # Keep the default converters callable on the class for existing backends.
    to_bytes = staticmethod(Codec.dumps)
    from_bytes = staticmethod(Codec.loads)

    def __init__(self, *, ttl: int | None = None, codec=None):
        if ttl is not None and (type(ttl) is not int or ttl <= 0):
            raise ValueError("ttl must be a positive integer in seconds or None")
        self._ttl = ttl
        if codec is not None:
            self.to_bytes = codec.dumps
            self.from_bytes = codec.loads

    @property
    def ttl(self) -> int | None:
        """Lifetime of new entries, in seconds. None disables expiration."""
        return self._ttl

    def _encode_many(self, mapping: Mapping[str, Any]) -> dict[str, bytes]:
        return {key: self.to_bytes(value) for key, value in mapping.items()}

    def _decode(self, key: str, data: bytes | None) -> Any:
        if data is None:
            raise KeyError(key)
        return self.from_bytes(data)

    @abstractmethod
    def push(self, key: str, value: Any) -> None | Awaitable[None]:
        """Store a value, replacing the previous value and its expiration."""

    @abstractmethod
    def pull(self, key: str) -> Any:
        """Retrieve a value without removing it."""

    def push_many(self, mapping: Mapping[str, Any]) -> None | Awaitable[None]:
        """Write each value. Network backends can override this to batch requests."""
        if iscoroutinefunction(self.push):
            return self._push_many_async(mapping)
        for key, value in mapping.items():
            self.push(key, value)

    async def _push_many_async(self, mapping):
        for key, value in mapping.items():
            await self.push(key, value)

    def pull_many(
        self, keys: Iterable[str]
    ) -> dict[str, Any] | Awaitable[dict[str, Any]]:
        """Return distinct keys in request order. A missing key raises KeyError."""
        names = dict.fromkeys(keys)
        if iscoroutinefunction(self.pull):
            return self._pull_many_async(names)
        return {key: self.pull(key) for key in names}

    async def _pull_many_async(self, keys):
        return {key: await self.pull(key) for key in keys}

    def delete(self, key: str) -> bool | Awaitable[bool]:
        """Return whether a live entry was removed."""
        raise NotImplementedError("This backend does not support deletion")

    def teardown(self) -> None | Awaitable[None]:
        """Close owned resources without removing cached values."""
