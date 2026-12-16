"""Compare DataFrame round trips. Run with python -m benchmarks.frames."""

import argparse
import gc
import json
import platform
import tempfile
from importlib.metadata import version
from pathlib import Path
from statistics import median
from timeit import repeat

import msgspec
import numpy as np
import pandas as pd
import pyarrow as pa

from dstask import Codec, TransferCodec


def orders(rows):
    """Default RangeIndex and simple, losslessly representable columns."""
    i = np.arange(rows, dtype=np.int64)
    return pd.DataFrame(
        {
            "order_id": 1_000_000 + i,
            "units": 1 + i % 12,
            "price": (i % 400) / 4,
            "paid": i % 3 != 0,
            "region": np.take(["east", "west", "north", "south"], i % 4),
        }
    )


def column_codec(module):
    def encode(frame):
        return module.encode(frame.to_dict(orient="list"))

    def decode(payload):
        return pd.DataFrame(module.decode(payload))

    return encode, decode


FORMATS = {
    "dstask Arrow IPC": (Codec.dumps, Codec.loads),
    "JSON": column_codec(msgspec.json),
    "MessagePack": column_codec(msgspec.msgpack),
}


BASELINES = tuple(FORMATS)
for fmt, label in [
    ("feather", "Feather V2"),
    ("arrow", "IPC stream"),
    ("parquet", "Parquet"),
]:
    for compression in ("zstd", "lz4"):
        codec = TransferCodec(table_format=fmt, compression=compression, min_bytes=0)
        FORMATS[f"{label} + {compression.upper()}"] = (codec.dumps, codec.loads)
TRANSFERS = ("dstask Arrow IPC", *tuple(FORMATS)[len(BASELINES) :])


def peak_bytes(operation):
    """Measure a single, warmed operation outside the time trials."""
    import memray

    with tempfile.TemporaryDirectory() as directory:
        trace = Path(directory) / "allocations.bin"
        gc.collect()
        with memray.Tracker(trace, trace_python_allocators=True):
            result = operation()
        del result
        with memray.FileReader(trace) as reader:
            return reader.metadata.peak_memory


def measure(frame, name, trials, memory):
    encode, decode = FORMATS[name]
    data = encode(frame)
    pd.testing.assert_frame_equal(frame, decode(data), check_exact=True)
    loops = max(1, min(100, 100_000 // len(frame)))
    result = {"rows": len(frame), "format": name, "bytes": len(data), "loops": loops}
    for action, operation in [
        ("encode", lambda: encode(frame)),
        ("decode", lambda: decode(data)),
    ]:
        operation()
        times = repeat(operation, number=loops, repeat=trials)
        samples = [round(t * 1e6 / loops, 3) for t in times]
        result[action + "_us"] = median(samples)
        result[action + "_samples_us"] = samples
        if memory:
            result[action + "_peak_bytes"] = peak_bytes(operation)
    return result


def render(report):
    print(
        "| Rows | Format | Bytes | Encode ms | Decode ms | Encode peak KiB | Decode peak KiB |"
    )
    print("|---:|:---|---:|---:|---:|---:|---:|")
    for row in report["results"]:
        peaks = [
            f"{row[k] / 1024:,.1f}" if k in row else "—"
            for k in ("encode_peak_bytes", "decode_peak_bytes")
        ]
        print(
            f"| {row['rows']:,} | {row['format']} | {row['bytes']:,} | "
            f"{row['encode_us'] / 1_000:,.3f} | {row['decode_us'] / 1_000:,.3f} | "
            f"{peaks[0]} | {peaks[1]} |"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", nargs="+", type=int, default=[100, 10_000, 100_000])
    parser.add_argument("--trials", type=int, default=7)
    parser.add_argument(
        "--output", type=Path, help="Write raw timings and environment as JSON"
    )
    parser.add_argument(
        "--memory", action="store_true", help="Track peak allocations with Memray"
    )
    parser.add_argument(
        "--transfers",
        action="store_true",
        help="Compare compressed table formats with the uncompressed stream",
    )
    args = parser.parse_args()
    if min(*args.rows, args.trials) < 1:
        parser.error("rows and trials must be positive")
    packages = ["pandas", "numpy", "pyarrow", "msgspec"]
    if args.memory:
        if pa.default_memory_pool().backend_name != "system":
            parser.error(
                "set ARROW_DEFAULT_MEMORY_POOL=system before running with --memory"
            )
        packages.append("memray")
    report = {
        "platform": platform.platform(),
        "python": platform.python_version(),
        "versions": {key: version(key) for key in packages},
        "arrow_pool": pa.default_memory_pool().backend_name,
        "trials": args.trials,
        "results": [],
    }
    for size in args.rows:
        frame = orders(size)
        for name in TRANSFERS if args.transfers else BASELINES:
            report["results"].append(measure(frame, name, args.trials, args.memory))
    render(report)
    if args.output:
        args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
