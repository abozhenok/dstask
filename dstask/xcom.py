"""Named values scoped to a workflow run and optional parallel partition."""

import inspect
import os
from collections.abc import Iterable
from typing import Any
from urllib.parse import quote


def _component(name: str) -> str:
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Cache keys and IDs must be non-empty strings")
    # Escape delimiters and whitespace so identifiers cannot overlap.
    return quote(name, safe="")


def _check_backend(backend, is_async: bool) -> None:
    for method in (backend.push, backend.pull):
        if inspect.iscoroutinefunction(method) != is_async:
            raise TypeError("Caller and backend must both be synchronous or both async")


async def _close_async(backend) -> None:
    # Custom backends may inherit XcomBackend's synchronous no-op.
    result = backend.teardown()
    if inspect.isawaitable(result):
        await result


class _Scope:
    _async = False

    def __init__(
        self, backend, workflow_id: str | None = None, task_id: str | None = None
    ):
        _check_backend(backend, self._async)
        if workflow_id is None:
            workflow_id = os.getenv("WORKFLOW_ID")
        if workflow_id is None:
            raise RuntimeError("Pass workflow_id or set WORKFLOW_ID")
        if task_id is None:
            task_id = os.getenv("TASK_ID")
        self.backend = backend
        self.workflow_id = workflow_id
        self.task_id = task_id
        self._prefix = "dstask:v1:" + _component(workflow_id)
        if task_id is not None:
            self._prefix += ":" + _component(task_id)

    def _key(self, name: str) -> str:
        return f"{self._prefix}:{_component(name)}"


class XCom(_Scope):
    """Share named values through a synchronous backend."""

    def put(self, name: str, value: Any) -> None:
        self.backend.push(self._key(name), value)

    def get(self, name: str) -> Any:
        return self.backend.pull(self._key(name))

    def delete(self, name: str) -> bool:
        return self.backend.delete(self._key(name))

    def return_data(self, /, **kwargs) -> None:
        for name, value in kwargs.items():
            self.put(name, value)

    def pull_arguments(self, keys: Iterable[str]) -> Any:
        values = tuple(self.get(name) for name in keys)
        return values[0] if len(values) == 1 else values

    def clean_up(self) -> None:
        """Close owned connections. Cached values remain until deleted or expired."""
        self.backend.teardown()


class AsyncXCom(_Scope):
    """The same interface for asynchronous backends."""

    _async = True

    async def put(self, name: str, value: Any) -> None:
        await self.backend.push(self._key(name), value)

    async def get(self, name: str) -> Any:
        return await self.backend.pull(self._key(name))

    async def delete(self, name: str) -> bool:
        return await self.backend.delete(self._key(name))

    async def return_data(self, /, **kwargs) -> None:
        for name, value in kwargs.items():
            await self.put(name, value)

    async def pull_arguments(self, keys: Iterable[str]) -> Any:
        values = [await self.get(name) for name in keys]
        return values[0] if len(values) == 1 else tuple(values)

    async def clean_up(self) -> None:
        await _close_async(self.backend)
