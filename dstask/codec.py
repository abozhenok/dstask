"""Versioned cache payloads. A prefix selects exactly one decoder."""

import base64
import math
import re
import sys
import zlib
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from msgspec import DecodeError, EncodeError, json

_JSON = b"dstask:1:json:"
_ARROW = b"dstask:1:arrow:"
_BYTES = b"dstask:1:bytes:"
_FEATHER = b"dstask:1:feather:"
_PARQUET = b"dstask:1:parquet:"
_ZLIB = b"dstask:1:zlib:"
_MAX_INFLATED = 512 * 1024 * 1024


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


def _inflate(data):
    offset = len(_ZLIB)
    size = int.from_bytes(data[offset : offset + 4], "big")
    if not 0 < size <= _MAX_INFLATED:
        raise CodecError("Invalid zlib size")
    stream = zlib.decompressobj()
    try:
        raw = stream.decompress(memoryview(data)[offset + 4 :], size + 1)
    except zlib.error as exc:
        raise CodecError("Invalid zlib stream") from exc
    if (
        len(raw) != size
        or not stream.eof
        or stream.unused_data
        or not raw.startswith((_JSON, _BYTES, _ARROW, _FEATHER))
    ):
        raise CodecError("Invalid zlib payload")
    return raw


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

    _as_arrow = False

    @classmethod
    def _read_table(cls, data):
        pa = _arrow()
        try:
            if data.startswith(_FEATHER):
                with pa.ipc.open_file(memoryview(data)[len(_FEATHER) :]) as reader:
                    table = reader.read_all()
            elif data.startswith(_PARQUET):
                import pyarrow.parquet as pq

                source = pa.BufferReader(memoryview(data)[len(_PARQUET) :])
                table = pq.ParquetFile(source).read()
            else:
                # Arrow may otherwise treat a truncated stream as an empty table.
                if (
                    len(data) < len(_ARROW) + 16
                    or not data.startswith(b"\xff" * 4, len(_ARROW))
                    or not data.endswith(b"\xff" * 4 + b"\x00" * 4)
                ):
                    raise ValueError("missing IPC markers")
                with pa.ipc.open_stream(memoryview(data)[len(_ARROW) :]) as reader:
                    table = reader.read_all()
            return table if cls._as_arrow else table.to_pandas()
        except (
            pa.ArrowException,
            ValueError,
            TypeError,
            OSError,
            KeyError,
            OverflowError,
        ) as exc:
            raise CodecError("Invalid dstask Arrow or Parquet payload") from exc

    @classmethod
    def loads(cls, data: bytes) -> Any:
        if not isinstance(data, bytes):
            raise CodecError("Expected bytes from cache")
        if data.startswith(_ZLIB):
            data = _inflate(data)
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
        if data.startswith((_ARROW, _FEATHER, _PARQUET)):
            return cls._read_table(data)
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

    _as_arrow = True


class TransferCodec:
    """Opt into compressed transfers. Readers detect the format of each value.

    Large tables use Feather V2, Arrow streams or Parquet. Large JSON and bytes
    use fast zlib only when it saves space. Smaller values keep the v1 encoding.
    """

    def __init__(
        self,
        *,
        table_format: str = "feather",
        compression: str | None = "zstd",
        min_bytes: int = 65536,
        as_arrow: bool = False,
        compress_values: bool = True,
    ):
        if table_format not in ("feather", "arrow", "parquet"):
            raise ValueError("table_format must be feather, arrow or parquet")
        if compression not in ("zstd", "lz4", None):
            raise ValueError("compression must be zstd, lz4 or None")
        if type(min_bytes) is not int or min_bytes < 0:
            raise ValueError("min_bytes must be a non-negative integer")
        self.table_format = table_format
        self.compression = compression
        self.min_bytes = min_bytes
        self.compress_values = compress_values
        self.loads = ArrowCodec.loads if as_arrow else Codec.loads

    def dumps(self, value: Any) -> bytes:
        if isinstance(
            value,
            (
                getattr(sys.modules.get("pandas"), "DataFrame", ()),
                getattr(sys.modules.get("pyarrow"), "Table", ()),
            ),
        ):
            return self._table(value)

        raw = Codec.dumps(value)
        size = len(raw)
        if self.compress_values and self.min_bytes <= size <= _MAX_INFLATED:
            compressed = zlib.compress(raw, level=1)
            if len(compressed) + len(_ZLIB) + 4 < size:
                return _ZLIB + size.to_bytes(4, "big") + compressed
        return raw

    def _table(self, value):
        pa = _arrow()
        try:
            table = (
                value if isinstance(value, pa.Table) else pa.Table.from_pandas(value)
            )
            # An empty dictionary column still carries category labels. Parquet
            # and write_table with zero batches would silently drop them.
            if not table.num_rows and any(
                pa.types.is_dictionary(f.type) for f in table.schema
            ):
                arrays = [
                    col.chunk(0) if col.num_chunks else pa.array([], type=col.type)
                    for col in table.columns
                ]
                output = pa.BufferOutputStream()
                with pa.ipc.new_stream(output, table.schema) as sink:
                    sink.write_batch(
                        pa.RecordBatch.from_arrays(arrays, schema=table.schema)
                    )
                return _ARROW + output.getvalue()
            if table.nbytes < self.min_bytes:
                return ArrowCodec.dumps(table)

            output = pa.BufferOutputStream()
            if self.table_format == "parquet":
                import pyarrow.parquet as pq

                if table.num_rows and not table.num_columns:
                    raise ValueError("Parquet cannot preserve rows without columns")
                pq.write_table(
                    table, output, compression=self.compression, version="2.6"
                )
                return _PARQUET + output.getvalue()

            # Feather V2 is the Arrow IPC file format. Compress each column
            # buffer in the native writer, without building a second raw file.
            options = pa.ipc.IpcWriteOptions(compression=self.compression)
            feather = self.table_format == "feather"
            writer = pa.ipc.new_file if feather else pa.ipc.new_stream
            with writer(output, table.schema, options=options) as sink:
                sink.write_table(table, max_chunksize=65536)
            return (_FEATHER if feather else _ARROW) + output.getvalue()
        except (
            pa.ArrowException,
            TypeError,
            ValueError,
            OSError,
            OverflowError,
        ) as exc:
            raise CodecError(f"Cannot encode {self.table_format} table: {exc}") from exc
