"""Direct and workflow-scoped exchange of named values."""

import inspect
import logging
import os
from collections.abc import Iterable, Mapping
from typing import Any
from urllib.parse import quote

_log = logging.getLogger("dstask.exchange")


def _component(name: str) -> str:
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Cache keys and IDs must be non-empty strings")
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
    _prefix = "dstask:direct:v1"

    def __init__(self, backend):
        _check_backend(backend, self._async)
        self.backend = backend

    def _workflow(self, workflow_id, task_id):
        if workflow_id is None:
            workflow_id = os.getenv("WORKFLOW_ID")
        if workflow_id is None:
            raise RuntimeError("Pass workflow_id or set WORKFLOW_ID")
        if task_id is None:
            task_id = os.getenv("TASK_ID")
        self.workflow_id = workflow_id
        self.task_id = task_id
        self._prefix = "dstask:v1:" + _component(workflow_id)
        if task_id is not None:
            self._prefix += ":" + _component(task_id)

    def _key(self, name: str) -> str:
        return f"{self._prefix}:{_component(name)}"

    def _keys(self, names):
        if isinstance(names, (str, bytes)):
            raise TypeError("Pass an iterable of names, such as ['count']")
        return {name: self._key(name) for name in names}

    def _entries(self, values):
        if not isinstance(values, Mapping):
            raise TypeError("Expected a mapping of names to values")
        return {self._key(name): value for name, value in values.items()}


class Exchange(_Scope):
    """Direct access to named values, independent of workflow environment variables."""

    def put(self, name: str, value: Any) -> None:
        key = self._key(name)
        self.backend.push(key, value)
        _log.info("put %s", key)

    def get(self, name: str) -> Any:
        key = self._key(name)
        value = self.backend.pull(key)
        _log.info("get %s", key)
        return value

    def put_many(self, values: Mapping[str, Any]) -> None:
        entries = self._entries(values)
        if len(entries) == 1:
            self.backend.push(*next(iter(entries.items())))
        elif entries:
            self.backend.push_many(entries)
        _log.info("put_many %s", entries.keys())

    def get_many(self, names: Iterable[str]) -> dict[str, Any]:
        keys = self._keys(names)
        if len(keys) == 1:
            name = next(iter(keys))
            return {name: self.get(name)}
        values = self.backend.pull_many(keys.values()) if keys else {}
        _log.info("get_many %s", keys.values())
        return {name: values[key] for name, key in keys.items()}

    def delete(self, name: str) -> bool:
        key = self._key(name)
        deleted = self.backend.delete(key)
        _log.info("delete %s removed=%s", key, deleted)
        return deleted

    def clean_up(self) -> None:
        """Close owned connections. Cached values remain until deleted or expired."""
        self.backend.teardown()


class AsyncExchange(_Scope):
    """Direct access to named values on an asynchronous backend."""

    _async = True

    async def put(self, name: str, value: Any) -> None:
        key = self._key(name)
        await self.backend.push(key, value)
        _log.info("put %s", key)

    async def get(self, name: str) -> Any:
        key = self._key(name)
        value = await self.backend.pull(key)
        _log.info("get %s", key)
        return value

    async def put_many(self, values: Mapping[str, Any]) -> None:
        entries = self._entries(values)
        if len(entries) == 1:
            await self.backend.push(*next(iter(entries.items())))
        elif entries:
            await self.backend.push_many(entries)
        _log.info("put_many %s", entries.keys())

    async def get_many(self, names: Iterable[str]) -> dict[str, Any]:
        keys = self._keys(names)
        if len(keys) == 1:
            name = next(iter(keys))
            return {name: await self.get(name)}
        values = await self.backend.pull_many(keys.values()) if keys else {}
        _log.info("get_many %s", keys.values())
        return {name: values[key] for name, key in keys.items()}

    async def delete(self, name: str) -> bool:
        key = self._key(name)
        deleted = await self.backend.delete(key)
        _log.info("delete %s removed=%s", key, deleted)
        return deleted

    async def clean_up(self) -> None:
        await _close_async(self.backend)


class XCom(Exchange):
    """Exchange values within a workflow and optional partition."""

    def __init__(
        self, backend, workflow_id: str | None = None, task_id: str | None = None
    ):
        super().__init__(backend)
        self._workflow(workflow_id, task_id)

    def return_data(self, /, **kwargs) -> None:
        self.put_many(kwargs)

    def pull_arguments(self, keys: Iterable[str]) -> Any:
        names = tuple(keys)
        values = self.get_many(names)
        return values[names[0]] if len(names) == 1 else tuple(values[k] for k in names)


class AsyncXCom(AsyncExchange):
    """Workflow-scoped exchange with asynchronous backends."""

    def __init__(
        self, backend, workflow_id: str | None = None, task_id: str | None = None
    ):
        super().__init__(backend)
        self._workflow(workflow_id, task_id)

    async def return_data(self, /, **kwargs) -> None:
        await self.put_many(kwargs)

    async def pull_arguments(self, keys: Iterable[str]) -> Any:
        names = tuple(keys)
        values = await self.get_many(names)
        return values[names[0]] if len(names) == 1 else tuple(values[k] for k in names)
