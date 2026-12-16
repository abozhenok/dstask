"""Run with python -m benchmarks.codec from the repository root."""

from statistics import median
from timeit import repeat

from dstask import ArrowCodec, Codec


def measure(codec, name, value, number):
    payload = codec.dumps(value)
    codec.loads(payload)

    def microseconds(operation):
        return median(repeat(operation, number=number, repeat=5)) * 1_000_000 / number

    encode = microseconds(lambda: codec.dumps(value))
    decode = microseconds(lambda: codec.loads(payload))
    print(f"{name:16} {len(payload):>10,} {encode:>12.2f} {decode:>12.2f}")


def benchmark(codec=Codec):
    print(f"{'value':16} {'bytes':>10} {'encode (us)':>12} {'decode (us)':>12}")
    measure(codec, "integer", 42, 25000)
    measure(codec, "metadata", {"sku": "pen", "price": 4, "active": True}, 10000)
    measure(codec, "1k integers", list(range(1000)), 200)
    measure(codec, "256 KiB binary", bytes(range(256)) * 1024, 100)
    try:
        import pandas as pd
        import pyarrow as pa
    except ImportError:
        return
    frame = pd.DataFrame({"a": range(10000), "b": range(1, 10001)})
    measure(codec, "10k rows", frame, 100)
    measure(ArrowCodec, "10k Arrow rows", pa.Table.from_pandas(frame), 100)


if __name__ == "__main__":
    benchmark()
