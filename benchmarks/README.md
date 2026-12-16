# DataFrame serialization benchmarks

On a 100,000-row orders table, dstask's Arrow path took **1.295 ms to encode**
and **0.654 ms to decode**. MessagePack used **41% fewer bytes** than Arrow.
At 100 rows JSON decoded fastest. If the network or a cache entry limit is
the bottleneck, check the byte count before choosing a representation.

## Arrow, JSON and MessagePack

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

## Compression

This second comparison uses dstask 0.3.0, the same five-column order generator,
Apple M3 and CPython 3.12.13. The uncompressed Arrow IPC baseline was measured
again in this run. Timings are medians of seven trials with one call per trial.
The two peak columns measure separate calls with Memray. All formats must pass
an exact pandas round trip before timing.

| Rows | Format | Bytes | Encode µs | Decode µs | Encode peak KiB | Decode peak KiB |
|---:|:---|---:|---:|---:|---:|---:|
| 100,000 | dstask Arrow IPC | 3,664,159 | 1,060.1 | 480.4 | 7,692.5 | 2,463.6 |
| 100,000 | Feather V2 + ZSTD | 282,875 | 1,782.0 | 1,486.1 | 4,664.1 | 6,042.2 |
| 100,000 | Feather V2 + LZ4 | 825,419 | 1,877.9 | 781.9 | 2,293.5 | 6,041.8 |
| 100,000 | IPC stream + ZSTD | 281,527 | 1,920.3 | 1,142.7 | 5,227.5 | 6,042.0 |
| 100,000 | IPC stream + LZ4 | 824,071 | 1,648.0 | 729.7 | 2,294.4 | 6,042.0 |
| 100,000 | Parquet + ZSTD | 306,802 | 10,083.7 | 1,387.2 | 9,204.7 | 8,303.7 |
| 100,000 | Parquet + LZ4 | 615,721 | 9,362.2 | 1,433.3 | 9,213.0 | 7,949.2 |
| 1,000,000 | dstask Arrow IPC | 36,626,655 | 11,422.6 | 3,026.6 | 101,313.5 | 24,435.7 |
| 1,000,000 | Feather V2 + ZSTD | 2,801,827 | 18,511.8 | 11,716.2 | 10,079.5 | 60,234.9 |
| 1,000,000 | Feather V2 + LZ4 | 8,215,123 | 16,836.4 | 7,653.0 | 16,350.8 | 60,234.4 |
| 1,000,000 | IPC stream + ZSTD | 2,800,143 | 17,515.0 | 11,490.4 | 9,373.9 | 60,234.7 |
| 1,000,000 | IPC stream + LZ4 | 8,213,439 | 15,975.3 | 7,852.8 | 16,349.1 | 60,235.2 |
| 1,000,000 | Parquet + ZSTD | 1,345,122 | 69,924.2 | 13,690.5 | 33,341.4 | 65,479.4 |
| 1,000,000 | Parquet + LZ4 | 4,348,805 | 64,247.8 | 12,986.6 | 33,352.5 | 64,365.6 |

Feather V2 with Zstandard saved 33.82 MB at one million rows and added about
15.8 ms to the sum of the median encode and decode times. Faster local transfers
can favor uncompressed Arrow. Measure your own data and network, especially for
already compressed columns. The results exclude Redis and network time.

[Compression samples and dependency versions](transfers.json) · [Codec selection](../docs/transfers.md)

## Reproduce

From the repository root on macOS or Linux, use a fresh Python 3.12 environment.

```sh
python3.12 -m venv .venv-bench
. .venv-bench/bin/activate
python -m pip install -r benchmarks/requirements.txt
ARROW_DEFAULT_MEMORY_POOL=system python -m benchmarks.frames --memory --output local-results.json
ARROW_DEFAULT_MEMORY_POOL=system python -m benchmarks.frames --memory --transfers --rows 100000 1000000 --output local-transfers.json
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
  three sizes respectively. The first comparison uses uncompressed payloads. Measurements exclude
  data generation, cache I/O, network latency and queue operations.
- Each peak is the maximum live allocation size that Memray observed during
  one separate warmed call, including the returned result. Inputs already
  exist. Python allocator tracing and Arrow's system memory pool make native
  and Python allocations visible. Total process RSS also includes memory
  outside the call. Allocator reuse and untracked memory can affect the peaks.

Results depend on hardware, versions, column types, cardinality and row
count. Test representative data before extrapolating these timings.
