"""Versioned cache payloads. A prefix selects exactly one decoder."""

import base64
import math
import re
import sys
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from msgspec import DecodeError, EncodeError, json

_JSON = b"dstask:1:json:"
_ARROW = b"dstask:1:arrow:"
_BYTES = b"dstask:1:bytes:"


class CodecError(ValueError):
    """A value cannot be encoded or a cache payload cannot be decoded."""


def _encode(value: Any) -> Any:
    if value is None or type(value) in (str, int, bool):
        return value
    if type(value) is float:
        return value if math.isfinite(value) else ["float", str(value)]
    # Common reductions (e.g. Series.sum) return NumPy scalars.
    if (
        isinstance(value, getattr(sys.modules.get("numpy"), "generic", ()))
        and value.dtype.kind in "biuf"
    ):
        value = value.item()
    # Every array is tagged, so a user's list or dictionary cannot mimic a tag.
    if isinstance(value, dict):
        if not all(isinstance(key, str) for key in value):
            raise TypeError("Dictionary keys must be strings")
        return {key: _encode(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        tag = "list" if isinstance(value, list) else "tuple"
        return [tag, [_encode(item) for item in value]]
    if isinstance(value, bytes):
        return ["bytes", base64.b64encode(value).decode("ascii")]
    if isinstance(value, datetime):
        # Pandas timestamps may have nanosecond precision. NaT is also
        # a datetime subclass and cannot be read by datetime.fromisoformat.
        pd = sys.modules.get("pandas")
        if pd is not None and (value is pd.NaT or isinstance(value, pd.Timestamp)):
            return ["timestamp", value.isoformat()]
        return ["datetime", value.isoformat()]
    if isinstance(value, date):
        return ["date", value.isoformat()]
    if isinstance(value, Decimal):
        return ["decimal", str(value)]
    if isinstance(value, UUID):
        return ["uuid", str(value)]
    if isinstance(value, float) and not math.isfinite(value):
        return ["float", str(value)]
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    raise TypeError(f"Unsupported value type: {type(value).__name__}")


_DECODERS = {
    "bytes": lambda text: base64.b64decode(text, validate=True),
    "datetime": datetime.fromisoformat,
    "date": date.fromisoformat,
    "decimal": Decimal,
    "uuid": UUID,
}


def _decode(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _decode(item) for key, item in value.items()}
    if not isinstance(value, list):
        return value
    tag, payload = value
    if tag in ("list", "tuple") and isinstance(payload, list):
        items = [_decode(item) for item in payload]
        return items if tag == "list" else tuple(items)
    if tag == "float" and payload in ("inf", "-inf", "nan"):
        return float(payload)
    if tag == "timestamp" and isinstance(payload, str):
        if payload != "NaT" and not re.fullmatch(
            r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})?",
            payload,
        ):
            raise ValueError("Expected an ISO timestamp or NaT")
        try:
            import pandas as pd
        except ImportError as exc:
            raise CodecError("Install 'dstask[frames]' for pandas timestamps") from exc
        return pd.Timestamp(payload)
    if isinstance(payload, str) and tag in _DECODERS:
        return _DECODERS[tag](payload)
    raise ValueError("Invalid type tag or payload")


def _arrow():
    try:
        import pandas  # noqa: F401 - needed by Arrow for decoding
        import pyarrow
    except ImportError as exc:
        raise CodecError("Install 'dstask[frames]' to exchange DataFrames") from exc
    return pyarrow


class Codec:
    """Encode a DataFrame as Arrow IPC, raw bytes as binary or a value as tagged JSON."""

    @staticmethod
    def dumps(value: Any) -> bytes:
        if isinstance(value, bytes):
            return _BYTES + value
        # A DataFrame implies pandas is already loaded. Keep scalar tasks light.
        frame_type = getattr(sys.modules.get("pandas"), "DataFrame", ())
        if isinstance(value, frame_type):
            pa = _arrow()
            try:
                return _ARROW + pa.ipc.serialize_pandas(value)
            except (pa.ArrowException, ValueError, TypeError, OverflowError) as exc:
                raise CodecError(f"Cannot encode DataFrame: {exc}") from exc
        try:
            return _JSON + json.encode(_encode(value))
        except (
            EncodeError,
            ValueError,
            TypeError,
            RecursionError,
            OverflowError,
        ) as exc:
            raise CodecError(str(exc)) from exc

    @staticmethod
    def _read_table(pa, body):
        return pa.ipc.deserialize_pandas(body)

    @classmethod
    def loads(cls, data: bytes) -> Any:
        if not isinstance(data, bytes):
            raise CodecError("Expected bytes from cache")
        if data.startswith(_BYTES):
            return data[len(_BYTES) :]
        if data.startswith(_JSON):
            try:
                return _decode(json.decode(memoryview(data)[len(_JSON) :]))
            except CodecError:
                raise
            except (
                DecodeError,
                ValueError,
                TypeError,
                ArithmeticError,
                RecursionError,
            ) as exc:
                raise CodecError("Invalid dstask JSON payload") from exc
        if data.startswith(_ARROW):
            pa = _arrow()
            # Without the final marker Arrow may interpret a truncated
            # stream containing just the schema as an empty table.
            if (
                len(data) < len(_ARROW) + 16
                or not data.startswith(b"\xff" * 4, len(_ARROW))
                or not data.endswith(b"\xff" * 4 + b"\x00" * 4)
            ):
                raise CodecError("Invalid dstask Arrow stream")
            try:
                return cls._read_table(pa, memoryview(data)[len(_ARROW) :])
            except (pa.ArrowException, ValueError, TypeError, OSError, KeyError) as exc:
                raise CodecError("Invalid dstask Arrow payload") from exc
        raise CodecError("Unknown dstask payload format or version")


class ArrowCodec(Codec):
    """Keep tables in Arrow format on workers that don't need pandas conversion."""

    @staticmethod
    def dumps(value: Any) -> bytes:
        pa = sys.modules.get("pyarrow")
        if not isinstance(value, getattr(pa, "Table", ())):
            return Codec.dumps(value)
        try:
            output = pa.BufferOutputStream()
            with pa.ipc.new_stream(output, value.schema) as writer:
                writer.write_table(value)
            return _ARROW + output.getvalue()
        except (pa.ArrowException, ValueError, TypeError, OSError) as exc:
            raise CodecError(f"Cannot encode Arrow table: {exc}") from exc

    @staticmethod
    def _read_table(pa, body):
        with pa.ipc.open_stream(body) as reader:
            return reader.read_all()
