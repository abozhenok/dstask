import os
import sys
import zlib

import pytest

from dstask import (
    ArrowCodec,
    Codec,
    CodecError,
    Exchange,
    MemoryBackend,
    TransferCodec,
    ds_task,
)


@pytest.mark.parametrize("fmt", ["feather", "arrow", "parquet"])
@pytest.mark.parametrize("compression", ["zstd", "lz4", None])
def test_transfer_formats_preserve_pandas_metadata(fmt, compression):
    pd = pytest.importorskip("pandas")
    pa = pytest.importorskip("pyarrow")
    frame = pd.DataFrame(
        {
            "qty": pd.array([1, None, 3], dtype="Int64"),
            "time": pd.date_range("2026-01-01", periods=3, tz="UTC"),
            "state": pd.Categorical(["ny", "ny", "ca"]),
        },
        index=pd.Index([4, 5, 9], name="order"),
    )
    codec = TransferCodec(table_format=fmt, compression=compression, min_bytes=0)
    raw = codec.dumps(frame)
    header = f"dstask:1:{fmt}:".encode()
    assert raw.startswith(header)
    body = pa.BufferReader(raw[len(header) :])
    if fmt == "feather":
        from pyarrow import feather

        pd.testing.assert_frame_equal(feather.read_feather(body), frame)
    elif fmt == "parquet":
        import pyarrow.parquet as pq

        pd.testing.assert_frame_equal(pq.ParquetFile(body).read().to_pandas(), frame)
    else:
        pd.testing.assert_frame_equal(pa.ipc.open_stream(body).read_pandas(), frame)
    pd.testing.assert_frame_equal(Codec.loads(raw), frame)
    table = TransferCodec(as_arrow=True).loads(raw)
    if fmt == "parquet":
        # Parquet can narrow Arrow large_string dictionary offsets to string.
        pd.testing.assert_frame_equal(table.to_pandas(), frame)
    else:
        assert table.equals(pa.Table.from_pandas(frame))
    pd.testing.assert_frame_equal(codec.loads(codec.dumps(table)), frame)
    pd.testing.assert_frame_equal(
        codec.loads(codec.dumps(frame.iloc[:0])), frame.iloc[:0]
    )
    with pytest.raises(CodecError):
        codec.loads(raw[:-9])


def test_threshold_and_multi_batch_transfer():
    pa = pytest.importorskip("pyarrow")
    table = pa.table({"code": [42] * 150_000})
    codec = TransferCodec(as_arrow=True)
    raw = codec.dumps(table)
    assert raw.startswith(b"dstask:1:feather:") and len(raw) < table.nbytes / 10
    decoded = codec.loads(raw)
    assert decoded.column(0).num_chunks == 3
    assert decoded.equals(table)
    tiny = table.slice(0, 2)
    assert codec.dumps(tiny) == ArrowCodec.dumps(tiny)
    assert codec.loads(ArrowCodec.dumps(table)).equals(table)


def test_invalid_table_inputs():
    pd = pytest.importorskip("pandas")
    with pytest.raises(CodecError, match="Cannot encode"):
        TransferCodec().dumps(pd.DataFrame({"invalid": [object()]}))
    with pytest.raises(CodecError, match="without columns"):
        TransferCodec(table_format="parquet", min_bytes=0).dumps(
            pd.DataFrame(index=range(3))
        )


@pytest.mark.parametrize(
    "options",
    [
        {"table_format": "csv"},
        {"compression": "no"},
        {"min_bytes": False},
        {"min_bytes": -1},
    ],
)
def test_transfer_options(options):
    with pytest.raises(ValueError):
        TransferCodec(**options)


def test_binary_and_json_without_arrow(monkeypatch):
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    codec = TransferCodec()
    for value in [b"a" * 200_000, {"a": ["x" * 70000, (1, b"abc")]}]:
        raw = codec.dumps(value)
        assert raw.startswith(b"dstask:1:zlib:") and len(raw) < 2000
        assert Codec.loads(raw) == value
        assert TransferCodec(compress_values=False).dumps(value) == Codec.dumps(value)
    for value in [42, b"x" * 1024, os.urandom(90000)]:
        assert codec.dumps(value) == Codec.dumps(value)
    assert codec.loads(Codec.dumps({"old": None})) == {"old": None}


def test_zlib_rejects_truncation_corruption_trailing_and_nested_frames():
    header = b"dstask:1:zlib:"
    raw = TransferCodec().dumps(b"y" * 70000)
    body = raw[len(header) + 4 :]

    def frame(n, data=body):
        return header + n.to_bytes(4, "big") + data

    for invalid in [
        header,
        frame(2**32 - 1),
        frame(1),
        frame(100000),
        raw[:-1],
        raw + b"x",
        frame(1, b"invalid"),
        frame(len(raw), zlib.compress(raw)),
    ]:
        with pytest.raises(CodecError, match="zlib"):
            Codec.loads(invalid)


def test_workflow_and_direct_exchange_share_codec():
    backend = MemoryBackend(codec=TransferCodec())
    task = ds_task(backend=backend, workflow_id="demo")
    data = b"sensor" * 50000

    @task
    def producer():
        return {"blob": data, "unit": "m"}

    @task
    def consumer(blob, unit):
        return {"received": (len(blob), unit)}

    producer()
    assert consumer()["received"] == (len(data), "m")
    values = Exchange(backend)
    values.put_many({"binary": data, "flag": False})
    assert values.get_many(["binary", "flag"]) == {"binary": data, "flag": False}
