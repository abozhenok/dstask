"""Versioned cache payloads. A prefix selects exactly one decoder."""

import base64
import json
import math
import sys
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

_JSON = b"dstask:1:json:"
_ARROW = b"dstask:1:arrow:"


class CodecError(ValueError):
    """A value cannot be encoded or a cache payload cannot be decoded."""


def _encode(value: Any) -> Any:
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
    "float": float,
}


def _decode(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _decode(item) for key, item in value.items()}
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("Non-finite floats require a type tag")
    if not isinstance(value, list):
        return value
    tag, payload = value
    if tag in ("list", "tuple") and isinstance(payload, list):
        items = [_decode(item) for item in payload]
        return items if tag == "list" else tuple(items)
    if tag == "timestamp" and isinstance(payload, str):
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
    """Encode a pandas DataFrame as Arrow IPC or a value as tagged JSON."""

    @staticmethod
    def dumps(value: Any) -> bytes:
        # A DataFrame implies pandas is already loaded. Keep scalar tasks light.
        frame_type = getattr(sys.modules.get("pandas"), "DataFrame", ())
        if isinstance(value, frame_type):
            pa = _arrow()
            try:
                return _ARROW + pa.ipc.serialize_pandas(value)
            except (pa.ArrowException, ValueError, TypeError, OverflowError) as exc:
                raise CodecError(f"Cannot encode DataFrame: {exc}") from exc
        try:
            return _JSON + json.dumps(_encode(value), separators=(",", ":")).encode()
        except (ValueError, TypeError, RecursionError) as exc:
            raise CodecError(str(exc)) from exc

    @staticmethod
    def loads(data: bytes) -> Any:
        if not isinstance(data, bytes):
            raise CodecError("Expected bytes from cache")
        if data.startswith(_JSON):
            try:
                return _decode(json.loads(data[len(_JSON) :]))
            except CodecError:
                raise
            except (ValueError, TypeError, ArithmeticError, RecursionError) as exc:
                raise CodecError("Invalid dstask JSON payload") from exc
        if data.startswith(_ARROW):
            pa = _arrow()
            try:
                return pa.ipc.deserialize_pandas(memoryview(data)[len(_ARROW) :])
            except (pa.ArrowException, ValueError, TypeError, OSError, KeyError) as exc:
                raise CodecError("Invalid dstask Arrow payload") from exc
        raise CodecError("Unknown dstask payload format or version")
