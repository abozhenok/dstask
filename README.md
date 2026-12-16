# dstask

[![CI](https://github.com/abozhenok/dstask/actions/workflows/ci.yml/badge.svg)](https://github.com/abozhenok/dstask/actions/workflows/ci.yml)

Pass a pandas DataFrame or a named value from one Python task to another.
A producer returns a dictionary. A consumer asks for the values by parameter name.
You decide when and where to run each task.

## Try it locally

From this repository, with Python 3.10 or newer, run

```sh
python -m pip install '.[frames]'
```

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

## Use separate workers

Replace the `task = ...` line on both workers with

```python
import os
from dstask import RedisBackend, ds_task

cache = RedisBackend(url=os.environ["REDIS_URL"], ttl=3600)
task = ds_task(backend=cache, workflow_id=os.environ["WORKFLOW_ID"])
```

Give both workers the same Redis URL and a unique ID for this run. Call
`load()` on the first worker, then `total()` on the second. A missing or
expired input raises `KeyError`. The cache holds temporary data, so keep
durable results elsewhere.

For plain values, install with `python -m pip install .`. For Memcached,
use `'.[memcached]'` or `'.[frames,memcached]'`.

[Two-worker walkthrough](docs/README.md) ·
[Direct reads and writes, async tasks and cache options](docs/api.md) ·
[Tests and releases](docs/development.md)

**Upgrading from 0.0.1?** Upgrade all workers together and rerun producers.
Version 0.1 uses new keys and a versioned JSON or Arrow format. It never reads
old pickle payloads. See the [migration notes](docs/api.md#upgrading-from-001).
