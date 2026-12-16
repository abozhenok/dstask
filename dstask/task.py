"""Supply missing task inputs by name and publish named outputs."""

import inspect
from collections.abc import Mapping
from functools import wraps

from .events import CancelTaskEvent
from .xcom import AsyncXCom, XCom, _check_backend, _close_async


def _bind(signature, args, kwargs):
    bound = signature.bind_partial(*args, **kwargs)
    missing = [
        name
        for name, param in signature.parameters.items()
        if name not in bound.arguments
        and param.default is inspect.Parameter.empty
        and param.kind not in (param.VAR_POSITIONAL, param.VAR_KEYWORD)
    ]
    return bound, missing


def _outputs(result):
    if result is None:
        return ()
    if not isinstance(result, Mapping):
        raise TypeError("Tasks must return a mapping of named outputs or None")
    if any(not isinstance(key, str) or not key.strip() for key in result):
        raise ValueError("Task output names must be non-empty strings")
    return result.items()


def ds_task(fn=None, backend=None, last_task=False, *, workflow_id=None, task_id=None):
    """Decorate a function whose required inputs and named outputs share a cache.

    Explicit arguments and function defaults take priority. IDs can also come
    from WORKFLOW_ID and TASK_ID, which are read at call time.
    """
    if backend is None:
        raise ValueError("Pass a backend to ds_task")

    def decorate(func):
        signature = inspect.signature(func)
        is_async = inspect.iscoroutinefunction(func)
        _check_backend(backend, is_async)

        @wraps(func)
        def run(*args, **kwargs):
            close = last_task
            try:
                exchange = XCom(backend, workflow_id, task_id)
                bound, missing = _bind(signature, args, kwargs)
                for name in missing:
                    bound.arguments[name] = exchange.get(name)
                result = func(*bound.args, **bound.kwargs)
                for name, value in _outputs(result):
                    exchange.put(name, value)
                return result
            except CancelTaskEvent:
                close = True
            finally:
                if close:
                    backend.teardown()

        @wraps(func)
        async def run_async(*args, **kwargs):
            close = last_task
            try:
                exchange = AsyncXCom(backend, workflow_id, task_id)
                bound, missing = _bind(signature, args, kwargs)
                for name in missing:
                    bound.arguments[name] = await exchange.get(name)
                result = await func(*bound.args, **bound.kwargs)
                for name, value in _outputs(result):
                    await exchange.put(name, value)
                return result
            except CancelTaskEvent:
                close = True
            finally:
                if close:
                    await _close_async(backend)

        return run_async if is_async else run

    return decorate if fn is None else decorate(fn)
