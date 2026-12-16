# DataFrame serialization benchmarks

On a 100,000-row orders table, dstask's Arrow path took **1.295 ms to encode**
and **0.654 ms to decode**. MessagePack used **41% fewer bytes** than Arrow.
At 100 rows JSON decoded fastest. If the network or a cache entry limit is
the bottleneck, check the byte count before choosing a representation.

## Results

| Rows | Format | Bytes | Encode µs | Decode µs | Encode peak KiB | Decode peak KiB |
|---:|:---|---:|---:|---:|---:|---:|
| 100 | dstask Arrow IPC | 5,327 | 106.3 | 113.3 | 31.6 | 24.1 |
| 100 | JSON | 2,872 | 115.2 | 81.7 | 24.0 | 27.6 |
| 100 | MessagePack | 2,199 | 113.0 | 88.9 | 23.6 | 27.6 |
| 10,000 | dstask Arrow IPC | 367,911 | 273.7 | 130.3 | 880.1 | 265.7 |
| 10,000 | JSON | 284,887 | 4,742.0 | 2,786.2 | 1,734.4 | 2,373.5 |
| 10,000 | MessagePack | 215,049 | 4,720.0 | 2,718.3 | 1,698.7 | 2,373.8 |
| 100,000 | dstask Arrow IPC | 3,664,159 | 1,295.0 | 654.3 | 7,683.1 | 2,463.8 |
| 100,000 | JSON | 2,848,387 | 49,506.0 | 26,071.0 | 17,472.7 | 23,290.6 |
| 100,000 | MessagePack | 2,150,059 | 45,841.5 | 23,974.9 | 16,104.7 | 23,290.6 |

Measured with dstask 0.2.1 on an Apple M3, macOS 15.6.1 arm64, CPython 3.12.13.
See the [individual timings, peak bytes and library versions](results.json).

## Reproduce

From the repository root on macOS or Linux, use a fresh Python 3.12 environment.

```sh
python3.12 -m venv .venv-bench
. .venv-bench/bin/activate
python -m pip install -r benchmarks/requirements.txt
ARROW_DEFAULT_MEMORY_POOL=system python -m benchmarks.frames --memory --output local-results.json
```

For a quick timing check with only `dstask[frames]` installed, run
`python -m benchmarks.frames --rows 100 10000 --trials 3`. Omit `--memory`
to skip Memray. The separate `python -m benchmarks.codec` command covers
scalars, binary data and Arrow-native inputs.

## What the numbers include

- [The benchmark](frames.py) creates the same deterministic pandas DataFrame for
  each format. It contains two int64 columns, quarter-unit float prices, a
  boolean, four repeated region strings and a default RangeIndex. Every
  round trip must preserve values, column order and dtypes.
- Arrow uses the actual `dstask.Codec` including its prefix and schema.
  The JSON and MessagePack baselines use msgspec, with a dictionary of
  column lists to avoid repeating every key per row. Encoding includes
  converting from pandas and decoding includes rebuilding the DataFrame.
  These baselines do not carry a pandas schema. MessagePack is a comparison
  format only. The benchmark does not change the dstask protocol.
- Each time is the median of seven warmed trials per operation, in
  microseconds per call. Each trial averages 100, 10 or 1 calls for the
  three sizes respectively. Payloads are uncompressed. Measurements exclude
  data generation, cache I/O, network latency and queue operations.
- Each peak is the maximum live allocation size that Memray observed during
  one separate warmed call, including the returned result. Inputs already
  exist. Python allocator tracing and Arrow's system memory pool make native
  and Python allocations visible. Total process RSS also includes memory
  outside the call. Allocator reuse and untracked memory can affect the peaks.

Results depend on hardware, versions, column types, cardinality and row
count. Test representative data before extrapolating these timings.
