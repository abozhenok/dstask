import math
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from uuid import UUID

import pytest

from dstask.codec import ArrowCodec, Codec, CodecError


@pytest.mark.parametrize(
    "value",
    [
        None,
        False,
        0,
        2**100,
        1.23,
        float("inf"),
        float("-inf"),
        "2026-03-19",
        "2026-03-19T08:00:00+00:00",
        "東京",
        b"\x00\xff",
        date(2026, 3, 19),
        datetime(2026, 3, 19, 8, 0, 0, 42),
        datetime(2026, 3, 19, tzinfo=timezone(timedelta(hours=4))),
        Decimal("7.10000"),
        UUID(int=42),
        (),
        [],
        {},
    ],
)
def test_round_trip_preserves_type(value):
    result = Codec.loads(Codec.dumps(value))
    assert type(result) is type(value)
    assert result == value


def test_nested_types_do_not_collide_with_tags():
    data = {
        "tuple": [(b"bytes", Decimal("1.05"), date(2026, 3, 19)), None],
        "bytes": ["datetime", "2026-03-19T08:00:00"],
        "nested": {"tag": ["bytes", "SGVsbG8="], "count": 1},
    }
    assert Codec.loads(Codec.dumps(data)) == data


def test_json_wire_format_is_versioned():
    data = {"x": [1, (False, None), b"a"]}
    payload = (
        b'dstask:1:json:{"x":["list",[1,["tuple",[false,null]],["bytes","YQ=="]]]}'
    )
    assert Codec.dumps(data) == payload
    assert Codec.loads(payload) == data


def test_nan_is_explicitly_tagged():
    payload = Codec.dumps(float("nan"))
    assert payload == b'dstask:1:json:["float","nan"]'
    assert math.isnan(Codec.loads(payload))


def test_unsupported_types_and_non_string_keys_raise():
    with pytest.raises(CodecError, match="Unsupported value type: set"):
        Codec.dumps({"data": [{1, 2}]})
    with pytest.raises(CodecError, match="keys must be strings"):
        Codec.dumps({1: "one", "1": "uno"})


@pytest.mark.parametrize(
    "raw",
    [
        None,
        "dstask:1:json:42",
        b"",
        b"\x80\x04N.",  # Legacy pickle for None
        b"dstask:2:json:0",
        b"dstask:1:unknown:0",
        b"dstask:1:json:{",
        b"dstask:1:json:\xff",
        b"dstask:1:json:Infinity",
        b"dstask:1:json:[]",
        b'dstask:1:json:["unknown","1"]',
        b'dstask:1:json:["bytes","??"]',
        b'dstask:1:json:["date","nope"]',
        b'dstask:1:json:["decimal","nope"]',
        b'dstask:1:json:["tuple","nope"]',
        b'dstask:1:json:["float","3.14"]',
        b'dstask:1:json:["timestamp","now"]',
        b'dstask:1:json:["uuid",42]',
        b'dstask:1:json:[[],"42"]',
    ],
)
def test_bad_payloads_raise_codec_error(raw):
    with pytest.raises(CodecError):
        Codec.loads(raw)


def test_frames_optional(monkeypatch):
    monkeypatch.setitem(sys.modules, "pandas", None)
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    assert Codec.loads(Codec.dumps({"ok": True})) == {"ok": True}
    with pytest.raises(CodecError, match=r"dstask\[frames\]"):
        Codec.loads(b"dstask:1:arrow:...")
    with pytest.raises(CodecError, match=r"dstask\[frames\]"):
        Codec.loads(b'dstask:1:json:["timestamp","NaT"]')


def test_dataframe_scalars_preserve_timestamps_and_normalize_numeric_types():
    pd = pytest.importorskip("pandas")
    np = pytest.importorskip("numpy")
    ts = pd.Timestamp("2025-01-01T00:00:00.123456789+04:00")
    values = (ts, pd.NaT, pd.Series([2, 3]).sum(), np.float32(1.25), np.bool_(True))
    result = Codec.loads(Codec.dumps(values))
    assert result[0] == ts and isinstance(result[0], pd.Timestamp)
    assert result[1] is pd.NaT
    assert result[2:] == (5, 1.25, True)
    assert tuple(map(type, result[2:])) == (int, float, bool)
    assert Codec.loads(Codec.dumps(np.float32("inf"))) == math.inf
    with pytest.raises(CodecError):
        Codec.dumps(np.complex128(1j))


def test_dataframe_with_index_nullable_and_timestamp_columns():
    pd = pytest.importorskip("pandas")
    pa = pytest.importorskip("pyarrow")
    frame = pd.DataFrame(
        {
            "counts": pd.array([1, None], dtype="Int64"),
            "when": pd.date_range("2026-03-19", periods=2, tz="UTC"),
        },
        index=pd.Index(["a", "b"], name="group"),
    )
    payload = Codec.dumps(frame)
    assert payload.startswith(b"dstask:1:arrow:")
    with pa.ipc.open_stream(payload[len(b"dstask:1:arrow:") :]) as reader:
        assert reader.read_all().num_rows == 2
    pd.testing.assert_frame_equal(Codec.loads(payload), frame)
    pd.testing.assert_frame_equal(
        Codec.loads(Codec.dumps(pd.DataFrame())), pd.DataFrame()
    )


def test_arrow_failures_are_not_retried_as_another_format():
    pd = pytest.importorskip("pandas")
    pytest.importorskip("pyarrow")
    with pytest.raises(CodecError, match="Cannot encode DataFrame"):
        Codec.dumps(pd.DataFrame({"item": [object()]}))
    with pytest.raises(CodecError, match="Invalid dstask Arrow"):
        Codec.loads(b"dstask:1:arrow:123")
    payload = Codec.dumps(pd.DataFrame({"value": [1, 2]}))
    header = b"dstask:1:arrow:"
    schema_size = int.from_bytes(payload[len(header) + 4 : len(header) + 8], "little")
    with pytest.raises(CodecError, match="Invalid dstask Arrow"):
        Codec.loads(payload[: len(header) + 8 + schema_size])


def test_bad_arrow_metadata_raises_codec_error():
    pytest.importorskip("pandas")
    pa = pytest.importorskip("pyarrow")
    table = pa.table({"x": [1]}).replace_schema_metadata({b"pandas": b"{}"})
    output = pa.BufferOutputStream()
    with pa.ipc.new_stream(output, table.schema) as writer:
        writer.write_table(table)
    with pytest.raises(CodecError, match="Invalid dstask Arrow"):
        Codec.loads(b"dstask:1:arrow:" + output.getvalue())


def test_arrow_workers_keep_schema_and_skip_conversion(monkeypatch):
    pd = pytest.importorskip("pandas")
    pa = pytest.importorskip("pyarrow")
    frame = pd.DataFrame({"points": [5, 8]}, index=pd.Index(["x", "y"], name="id"))
    table = ArrowCodec.loads(Codec.dumps(frame))
    assert isinstance(table, pa.Table)
    assert table.equals(pa.Table.from_pandas(frame), check_metadata=True)
    pd.testing.assert_frame_equal(Codec.loads(ArrowCodec.dumps(table)), frame)
    assert ArrowCodec.loads(ArrowCodec.dumps({"a": 1})) == {"a": 1}

    def fail(*args):
        raise OSError("writer failure")

    monkeypatch.setattr(pa.ipc, "new_stream", fail)
    with pytest.raises(CodecError, match="Cannot encode Arrow table"):
        ArrowCodec.dumps(table)
