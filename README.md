# dstask

[![CI](https://github.com/abozhenok/dstask/actions/workflows/ci.yml/badge.svg)](https://github.com/abozhenok/dstask/actions/workflows/ci.yml)

Share variables, binary data and DataFrames between Python and Node.js workers.
Pick how the receiver should get the data.

| Use case | Interface | Behavior |
| --- | --- | --- |
| Read the latest values | `Exchange` | Write and read one or many names |
| Pass outputs to the next task | `@ds_task` or `XCom` | Separate each workflow run and partition |
| Process every submission | `RedisQueue` | Deliver jobs to workers, track acknowledgements and audit events |

## Try it in Python

From a checkout with Python 3.10+, run `python -m pip install '.[frames]'`.
For plain values, `python -m pip install .` is enough.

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
`KeyError`. See the [two-worker walkthrough](docs/README.md) or the
[Python and Node.js example](clients/node/README.md).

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

Queue delivery is at least once. [Plan retries and retention](docs/queue.md)
before using it in production.

## Guides

- [Redis, Valkey, Memcached, SQLite, memory and custom cache clients](docs/api.md)
- [Cross-language keys and wire format](docs/protocol.md)
- [Tests, benchmarks and releases](docs/development.md)
- [Upgrading older workers](docs/api.md#upgrading-older-workers)
