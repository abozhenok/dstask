# Sending large values

Start with `TransferCodec()` when the network or cache capacity limits your
workload. Keep the default `Codec` for low-latency transfers on a fast local
connection. Compressing a table uses CPU and can increase memory on the reader.

## Python

Install `python -m pip install 'dstask[frames]>=0.3'` on each Python worker.
Upgrade all readers before enabling compressed writes. Version 0.3 readers
recognize the format of each field automatically. Older readers can still
read the unchanged default writes.

```python
import pandas as pd
from dstask import Exchange, RedisBackend, RedisQueue, TransferCodec

backend = RedisBackend(ttl=300, codec=TransferCodec())
orders = pd.DataFrame({"units": range(100_000)})
try:
    cache = Exchange(backend)
    cache.put_many({"orders": orders, "price": 4})
    assert cache.get("orders").equals(orders)

    jobs = RedisQueue(backend, "warehouse")
    jobs.send({"orders": orders, "price": 4})
finally:
    backend.teardown()
```

A Python 0.3 reader can use a regular `RedisBackend()` on the same database.
Use `codec=TransferCodec(as_arrow=True)` to receive a `pyarrow.Table` and
avoid converting back to pandas. Attach the codec to any built-in backend.
Workflows, batches, async exchanges and queues use that backend's codec.
Encoding is synchronous even if the cache connection is asynchronous.

## Choose a table format

| Writer option | Use it for | Built-in readers |
| --- | --- | --- |
| `TransferCodec()` | Feather V2 with Zstandard for a small payload | Python and Node.js with Zstandard |
| `TransferCodec(compression="lz4")` | Feather V2 with faster decompression on the test data | Python |
| `TransferCodec(table_format="arrow")` | Compressed IPC streams | Python and Node.js with Zstandard |
| `TransferCodec(table_format="parquet")` | Dictionary encoding and compact storage for repeated columns | Python |
| `TransferCodec(compression=None)` | Uncompressed Feather V2 files | Python and Node.js |

The three table formats support `"zstd"`, `"lz4"` and `None` on Python.
Use IPC when exact Arrow schema fidelity matters. Parquet can change physical
representations such as string offset widths. A nonempty table without
columns cannot be written to Parquet. Empty dictionary columns are sent
as an explicit IPC stream batch to preserve the category labels.

The default `min_bytes=65536` applies independently to each value. Tables
below the threshold use uncompressed IPC. Python estimates table size using
Arrow's in-memory byte count. Set `min_bytes=0` to force the requested table
format even for tiny tables. Compressed IPC uses batches of up to 65,536 rows
inside a single stored value.

Top-level bytes and tagged JSON use zlib level 1 when the encoded value
reaches the threshold and the result saves space. Use `compress_values=False`
for JPEGs, ZIPs or other precompressed data. The base Python install supports
zlib without pandas or PyArrow.

## Node.js

For Python-to-Node transfers, use Node.js 22.15+ or 24+ with native Zstandard
and the dstask 0.3 client. Use uncompressed IPC or Feather if native Zstandard
is unavailable. The stock Node client does not support Parquet or LZ4.
Node writes Feather or stream payloads using whole-message zlib so Python
can read them. Either client can read zlib-compressed JSON and binary values.

```js
import { Redis } from "ioredis";
import { Exchange } from "dstask";

const redis = new Redis();
const cache = new Exchange(redis, { ttl: 300, transfer: { minBytes: 65536 } });
try {
  const { orders, price } = await cache.getMany(["orders", "price"]);
  await cache.putMany({ forwarded: orders, price });
} finally {
  redis.disconnect();
}
```

Use the same `transfer` setting on `XCom` or `RedisQueue`. Omit it to keep
the original writes. With it, `tableFormat` defaults to `"feather"` and also
accepts `"arrow"`. Set `compression: null` for uncompressed tables and
`compressValues: false` for uncompressed JSON and binary values.

## Sizing and limits

Each value is still one cache item or stream field. Size the service for
the largest **encoded** item and each receiving worker for the expanded data.
Use `len(codec.dumps(value))` to measure representative items offline.
For values larger than the configured service limits, transfer a reference
and checksum to a durable file. A backend TTL does not trim Redis Streams.

Only accept payloads from trusted writers. The zlib wrapper caps expansion
at 512 MiB per encoded value and rejects invalid sizes. Values over that
limit skip zlib. Native Arrow and Parquet files have their own memory demands
and do not use the wrapper limit. A single table can need substantially more
memory than its compressed length.

[Benchmarks and methodology](../benchmarks/README.md) · [Wire format](protocol.md) · [Queue retention](queue.md)
