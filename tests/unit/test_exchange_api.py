import logging
from unittest.mock import AsyncMock, Mock

import pytest

from dstask import AsyncExchange, Codec, Exchange, MemoryBackend, XCom, ds_task


def test_direct_batch_is_independent_of_workflow(monkeypatch, caplog):
    monkeypatch.setenv("WORKFLOW_ID", "run")
    monkeypatch.setenv("TASK_ID", "partition")
    cache = MemoryBackend()
    direct = Exchange(cache)
    scoped = XCom(cache)
    with caplog.at_level(logging.INFO, logger="dstask.exchange"):
        direct.put_many({"a": 1, "b:c": "private payload", "missing": None})
        direct.put("single", 2)
        assert cache.pull("dstask:direct:v1:b%3Ac") == "private payload"
        assert direct.get_many(["b:c", "a", "a"]) == {"b:c": "private payload", "a": 1}
        assert direct.get_many(["missing"]) == {"missing": None}
        assert direct.get("single") == 2
        with pytest.raises(KeyError):
            scoped.get("a")
        assert direct.delete("a") is True
        with pytest.raises(KeyError):
            direct.get_many(["b:c", "a"])
    assert "dstask:direct:v1:b%3Ac" in caplog.text
    assert "private payload" not in caplog.text


def test_batch_validates_names_and_empty_batches_do_no_io():
    cache = Mock()
    direct = Exchange(cache)
    direct.put_many({})
    assert direct.get_many([]) == {}
    with pytest.raises(TypeError):
        direct.put_many([("a", 1)])
    with pytest.raises(TypeError):
        direct.get_many("ab")
    with pytest.raises(ValueError):
        direct.put_many({"good": 1, "": 2})
    assert cache.mock_calls == []


def test_task_uses_one_batch_read_and_write():
    backend = Mock(wraps=MemoryBackend())
    run = XCom(backend, "daily")
    run.return_data(a=1, b=2)
    backend.reset_mock()

    @ds_task(backend=backend, workflow_id="daily")
    def stats(a, b):
        return {"total": a + b, "min": min(a, b)}

    assert stats() == {"total": 3, "min": 1}
    backend.pull_many.assert_called_once()
    backend.push_many.assert_called_once_with(
        {"dstask:v1:daily:total": 3, "dstask:v1:daily:min": 1}
    )
    assert run.pull_arguments(["min", "min", "total"]) == (1, 1, 3)


@pytest.mark.asyncio
async def test_async_batch_and_workflow_binding():
    backend = AsyncMock()
    exchange = AsyncExchange(backend)
    await exchange.put_many({})
    assert await exchange.get_many([]) == {}
    backend.push_many.assert_not_awaited()
    backend.pull_many.assert_not_awaited()
    backend.pull_many.return_value = {"dstask:v1:run:left": 2, "dstask:v1:run:right": 3}

    @ds_task(backend=backend, workflow_id="run")
    async def stats(left, right):
        return {"sum": left + right, "product": left * right}

    assert await stats() == {"sum": 5, "product": 6}
    backend.push_many.assert_awaited_once_with(
        {"dstask:v1:run:sum": 5, "dstask:v1:run:product": 6}
    )


def test_binary_payload_skips_base64_and_reads_previous_format():
    raw = bytes(range(256))
    assert Codec.dumps(raw) == b"dstask:1:bytes:" + raw
    assert Codec.loads(Codec.dumps(raw)) == raw
    assert Codec.loads(b'dstask:1:json:["bytes","YQ=="]') == b"a"
