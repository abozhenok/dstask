![dstask courier bird carrying a parcel](https://raw.githubusercontent.com/abozhenok/dstask/main/docs/assets/dstask.png)

# dstask

[![CI](https://github.com/abozhenok/dstask/actions/workflows/ci.yml/badge.svg)](https://github.com/abozhenok/dstask/actions/workflows/ci.yml)
[![Python test coverage](https://raw.githubusercontent.com/abozhenok/dstask/coverage/coverage.svg)](https://github.com/abozhenok/dstask/blob/coverage/README.md)
[![MIT License](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/abozhenok/dstask/blob/main/LICENSE)

Share pandas DataFrames, binary data and variables between Python and Node.js
workers. Use a cache for the latest values or a Redis Streams queue for jobs
that need acknowledgements, retries and an audit trail. Tables travel as
Apache Arrow IPC streams.

| Use case | Interface | Behavior |
| --- | --- | --- |
| Read the latest values | `Exchange` | Write and read one or many names |
| Pass outputs to the next task | `@ds_task` or `XCom` | Separate each workflow run and partition |
| Process every submission | `RedisQueue` | Deliver jobs to workers, track acknowledgements and audit events |

## Try it in Python

Install with Python 3.10 or later.

```sh
python -m pip install dstask
```

For DataFrames, install `python -m pip install 'dstask[frames]'`.
For Memcached, use `'dstask[memcached]'` or `'dstask[frames,memcached]'`.

```python
from dstask import Exchange, MemoryBackend

cache = MemoryBackend(ttl=300)
values = Exchange(cache)
values.put_many({"units": 5, "price": 4})
print(values.get_many(["units", "price"]))  # {'units': 5, 'price': 4}
```

For a workflow, return a dictionary. The next task asks for values by name.

```python
import pandas as pd
from dstask import MemoryBackend, ds_task

task = ds_task(backend=MemoryBackend(), workflow_id="orders-42")


@task
def load():
    return {"orders": pd.DataFrame({"units": [2, 3]}), "price": 4}


@task
def total(orders, price):
    return {"revenue": int(orders["units"].sum()) * price}


load()
print(total())  # {'revenue': 20}
print(total(price=5))  # {'revenue': 25}
```

## Connect separate workers

Replace `MemoryBackend()` with `RedisBackend(url=redis_url, ttl=3600)` from
`dstask` on each worker. Use the same cache and, for workflows, the same
unique run ID. Start the producer first. Expired or missing values raise
`KeyError`. See the [two-worker walkthrough](https://github.com/abozhenok/dstask/blob/main/docs/README.md)
or the [Python and Node.js example](https://github.com/abozhenok/dstask/blob/main/clients/node/README.md).

When each submission needs its own ID and history, use a queue on Redis or Valkey.

```python
from dstask import RedisBackend, RedisQueue

cache = RedisBackend()  # localhost:6379
jobs = RedisQueue(cache, "orders")
jobs.send({"units": 5, "price": 4})

job = jobs.receive("worker-1")
if job is not None:
    print(job.data["units"] * job.data["price"])
    jobs.ack(job)  # Only after processing succeeds
print(jobs.audit())
cache.teardown()
```

Queue delivery is at least once. [Plan retries and retention](https://github.com/abozhenok/dstask/blob/main/docs/queue.md)
before using it in production.

## Node.js

With Node.js 22 or later, install the versioned client archive and Redis driver.

```sh
npm install https://github.com/abozhenok/dstask/releases/download/v0.2.1/dstask-0.2.1.tgz ioredis
```

Import `Exchange` and `XCom` from `dstask` and `RedisQueue` from
`dstask/queue.js`. The [Node.js client guide](https://github.com/abozhenok/dstask/tree/main/clients/node#readme)
shows how to read a Python DataFrame as an Arrow table.

## Performance

For **100,000 rows**, dstask's Arrow IPC path took **1.295 ms to encode**
and **0.654 ms to decode** a pandas DataFrame. JSON took 49.506 ms and
26.071 ms respectively. MessagePack used **41% fewer bytes** than Arrow
at this size. At 100 rows, JSON decoded fastest.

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

We measured dstask 0.2.1 on an Apple M3 with CPython 3.12.13. Each format
preserved the values and types of the same five-column orders table.
The JSON and MessagePack comparisons include converting
the columns to lists and rebuilding the DataFrame.

Times are medians of seven warmed trials in microseconds (µs), excluding
cache, queue and network I/O. Bytes count the uncompressed payload. Each
peak shows the live memory allocated during one separately profiled call,
including the result.

[Reproduce the benchmark](https://github.com/abozhenok/dstask/tree/v0.2.1/benchmarks#reproduce)
· [Raw measurements and library versions](https://github.com/abozhenok/dstask/blob/v0.2.1/benchmarks/results.json)

## Guides

- [Redis, Valkey, Memcached, SQLite, memory and custom cache clients](https://github.com/abozhenok/dstask/blob/main/docs/api.md)
- [Cross-language keys and wire format](https://github.com/abozhenok/dstask/blob/main/docs/protocol.md)
- [Tests, benchmarks and releases](https://github.com/abozhenok/dstask/blob/main/docs/development.md)
- [Upgrading older workers](https://github.com/abozhenok/dstask/blob/main/docs/api.md#upgrading-older-workers)

## License

The Python package and Node.js client are available under the
[MIT License](https://github.com/abozhenok/dstask/blob/main/LICENSE).
