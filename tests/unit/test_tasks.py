import inspect
from collections import UserDict
from unittest.mock import AsyncMock, Mock

import pytest

from dstask import (
    AsyncXCom,
    CancelTaskEvent,
    CodecError,
    MemoryBackend,
    XCom,
    XcomBackend,
    ds_task,
)


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch):
    monkeypatch.delenv("WORKFLOW_ID", raising=False)
    monkeypatch.delenv("TASK_ID", raising=False)


def test_ids_are_resolved_per_call_and_isolate_partitions(monkeypatch):
    backend = MemoryBackend()

    @ds_task(backend=backend)
    def publish(count):
        return {"count": count}

    with pytest.raises(RuntimeError, match="WORKFLOW_ID"):
        publish(1)
    monkeypatch.setenv("WORKFLOW_ID", "a")
    publish(1)
    monkeypatch.setenv("TASK_ID", "b")
    publish(2)
    assert XCom(backend).get("count") == 2
    monkeypatch.setenv("WORKFLOW_ID", "c")
    with pytest.raises(KeyError):
        XCom(backend).get("count")
    assert XCom(backend, "a", "b").get("count") == 2
    monkeypatch.delenv("TASK_ID")
    assert XCom(backend, "a").get("count") == 1


def test_scope_components_are_escaped_and_distinct():
    backend = MemoryBackend()
    exchanges = [
        (XCom(backend, "run:one"), "a"),
        (XCom(backend, "run", "one"), "a"),
        (XCom(backend, "run%3Aone"), "a"),
        (XCom(backend, "run"), "one:a"),
        (XCom(backend, "r un"), "東京"),
    ]
    for i, (exchange, key) in enumerate(exchanges):
        exchange.put(key, i)
    assert [x.get(k) for x, k in exchanges] == list(range(5))
    assert backend.pull("dstask:v1:r%20un:%E6%9D%B1%E4%BA%AC") == 4


@pytest.mark.parametrize("invalid", ["", "  ", 1])
def test_empty_names_and_invalid_ids_are_rejected(invalid):
    backend = MemoryBackend()
    with pytest.raises(ValueError):
        XCom(backend, invalid)
    with pytest.raises(ValueError):
        XCom(backend, "w", invalid)
    with pytest.raises(ValueError):
        XCom(backend, "w").put(invalid, 1)


def test_direct_exchange_and_legacy_methods():
    backend = MemoryBackend()
    exchange = XCom(backend, "run")
    exchange.return_data(items=[1, 2], self=None)
    assert exchange.pull_arguments([]) == ()
    assert exchange.pull_arguments(["items"]) == [1, 2]
    assert exchange.pull_arguments(["self", "items"]) == (None, [1, 2])
    exchange.clean_up()
    assert exchange.delete("self") is True
    assert exchange.delete("self") is False
    with pytest.raises(KeyError, match="self"):
        exchange.get("self")


@pytest.mark.parametrize("value", [None, 42, "abc", [], (1, 2), {"x": 1}])
def test_one_missing_argument_is_one_value(value):
    backend = MemoryBackend()
    XCom(backend, "run").put("item", value)

    @ds_task(backend=backend, workflow_id="run")
    def consume(item):
        assert item == value

    assert consume() is None


def test_decorated_workflow_preserves_dataframe_and_multiple_outputs():
    pd = pytest.importorskip("pandas")
    pytest.importorskip("pyarrow")
    frame = pd.DataFrame({"amount": [1, 5, 2]})
    task = ds_task(backend=MemoryBackend(), workflow_id="daily")

    @task
    def load():
        return {"sales": frame}

    @task
    def total(sales):
        pd.testing.assert_frame_equal(sales, frame)
        return {"amount": int(sales.amount.sum()), "count": len(sales)}

    @task
    def report(amount, count):
        return {"summary": f"{count} orders, total {amount}"}

    load()
    total()
    assert report() == {"summary": "3 orders, total 8"}


def test_binding_respects_explicit_values_defaults_variadics_and_metadata():
    backend = MemoryBackend()
    exchange = XCom(backend, "run")
    exchange.return_data(a=10, b=20, scale=0, offset=4)

    def combine(a, /, b, *items, offset, scale=2, **extra):
        """Combine cached and local values."""
        return UserDict(result=(a + b + sum(items) + offset) * scale, extra=extra)

    task = ds_task(combine, backend, workflow_id="run")
    assert task.__doc__ == combine.__doc__
    assert inspect.signature(task) == inspect.signature(combine)
    assert task(b=2, flag=True) == {"result": 32, "extra": {"flag": True}}
    task(1, 2, 3, 4, offset=0, scale=3)
    assert exchange.get("result") == 30
    with pytest.raises(TypeError, match="multiple values"):
        task(1, 2, b=3)


def test_defaults_work_without_a_cache_entry():
    task = ds_task(backend=MemoryBackend(), workflow_id="run")

    @task
    def report(prefix="ok", *, required):
        return {"text": prefix + required}

    assert report(required="!") == {"text": "ok!"}
    with pytest.raises(KeyError, match="required"):
        report()


@pytest.mark.parametrize(
    "output, error",
    [
        (1, TypeError),
        ({"a": 1, "": 2}, ValueError),
        ({1: 2}, ValueError),
        ({"a": object()}, CodecError),
    ],
)
def test_invalid_outputs_are_rejected(output, error):
    backend = MemoryBackend()
    task = ds_task(lambda: output, backend, workflow_id="run")
    with pytest.raises(error):
        task()
    with pytest.raises(KeyError):
        XCom(backend, "run").get("a")


def test_cancellation_closes_connections_but_keeps_cached_data():
    backend = MemoryBackend()
    backend.teardown = Mock()
    exchange = XCom(backend, "run")
    exchange.put("value", 1)

    @ds_task(backend=backend, workflow_id="run")
    def cancel(value):
        raise CancelTaskEvent()

    assert cancel() is None
    backend.teardown.assert_called_once_with()
    assert exchange.get("value") == 1


def test_last_task_closes_on_lookup_and_task_failure():
    backend = MemoryBackend()
    backend.teardown = Mock()

    @ds_task(backend=backend, workflow_id="run", last_task=True)
    def fail(item):
        raise RuntimeError("failed")

    with pytest.raises(KeyError):
        fail()
    with pytest.raises(RuntimeError, match="failed"):
        fail(1)
    assert backend.teardown.call_count == 2


def test_backend_is_required_and_must_match_task():
    with pytest.raises(ValueError, match="backend"):
        ds_task()

    async def async_task():
        pass

    with pytest.raises(TypeError, match="async"):
        ds_task(async_task, MemoryBackend())
    with pytest.raises(TypeError, match="async"):
        ds_task(lambda: None, AsyncMock())
    with pytest.raises(TypeError, match="async"):
        XCom(AsyncMock(), "run")
    with pytest.raises(TypeError, match="async"):
        AsyncXCom(MemoryBackend(), "run")


@pytest.mark.asyncio
async def test_async_backend_can_inherit_default_teardown():
    class Custom(XcomBackend):
        async def push(self, key, value):
            self.value = value

        async def pull(self, key):
            return self.value

    backend = Custom()
    exchange = AsyncXCom(backend, "run")
    await exchange.put("value", 42)
    assert await exchange.get("value") == 42
    await exchange.clean_up()


@pytest.mark.asyncio
async def test_async_exchange_and_task_results():
    backend = AsyncMock()
    backend.pull_many.return_value = {"dstask:v1:run:a": 1, "dstask:v1:run:b": 2}
    backend.pull.side_effect = [3, 4]
    exchange = AsyncXCom(backend, "run")
    await exchange.return_data(a=1, b=2)
    assert await exchange.pull_arguments(["a", "b"]) == (1, 2)
    assert await exchange.pull_arguments(["a"]) == 3

    @ds_task(backend=backend, workflow_id="run", last_task=True)
    async def combine(a, *, b):
        return {"result": a + b}

    assert inspect.iscoroutinefunction(combine)
    assert await combine(b=5) == {"result": 9}
    backend.pull.assert_awaited_with("dstask:v1:run:a")
    backend.push.assert_awaited_with("dstask:v1:run:result", 9)
    backend.teardown.assert_awaited_once_with()
    await exchange.delete("a")
    backend.delete.assert_awaited_once_with("dstask:v1:run:a")
    await exchange.clean_up()
    assert backend.teardown.await_count == 2


@pytest.mark.asyncio
async def test_async_cancel_and_exception():
    backend = AsyncMock()

    @ds_task(backend=backend, workflow_id="run")
    async def fail(error):
        raise error

    with pytest.raises(ValueError):
        await fail(ValueError())
    backend.teardown.assert_not_awaited()
    assert await fail(CancelTaskEvent()) is None
    backend.teardown.assert_awaited_once_with()
    backend.push.assert_not_awaited()
