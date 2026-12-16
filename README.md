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

## Guides

- [Redis, Valkey, Memcached, SQLite, memory and custom cache clients](https://github.com/abozhenok/dstask/blob/main/docs/api.md)
- [Cross-language keys and wire format](https://github.com/abozhenok/dstask/blob/main/docs/protocol.md)
- [Tests, benchmarks and releases](https://github.com/abozhenok/dstask/blob/main/docs/development.md)
- [Upgrading older workers](https://github.com/abozhenok/dstask/blob/main/docs/api.md#upgrading-older-workers)

## License

The Python package and Node.js client are available under the
[MIT License](https://github.com/abozhenok/dstask/blob/main/LICENSE).
