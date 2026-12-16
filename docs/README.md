# dstask guides

- [Pass values directly or adapt a cache client](api.md)
- [Send, retry and audit jobs](queue.md)
- [Exchange tables with Node.js](../clients/node/README.md)
- [Implement the wire format in another language](protocol.md)
- [Test, benchmark and release](development.md)

## Run two workers

This walkthrough passes a small table and a price between two Python processes.
Both workers need access to the same Redis database and the same workflow ID.

### 1. Prepare a local cache

In the repository root, create a virtual environment and start a temporary
Redis container on the loopback interface. Skip the Docker command if you
already have a test server.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install '.[frames]'
docker run --rm -d --name dstask-demo -p 127.0.0.1:6379:6379 redis:7-alpine
export REDIS_URL=redis://127.0.0.1:6379/0
export WORKFLOW_ID="$(python -c 'from uuid import uuid4; print(uuid4())')"
```

Generate the ID **once per run** and pass it to every worker. Start with
`TASK_ID` unset. If you run multiple partitions in parallel, set it to the
same partition ID on both sides of each handoff.

### 2. Write the data

Save as `producer.py`.

```python
import os
import pandas as pd
from dstask import RedisBackend, ds_task

cache = RedisBackend(url=os.environ["REDIS_URL"], ttl=3600)


@ds_task(backend=cache, last_task=True)
def load():
    orders = pd.DataFrame({"item": ["pen", "pad"], "units": [2, 3]})
    return {"orders": orders, "price": 4}


load()
```

The decorator reads `WORKFLOW_ID` when you call `load()`. It writes one key
per output, with a one-hour lifetime. `last_task=True` closes this worker's
connection after the call. Other workers can still read both entries.

### 3. Read the data

Save as `consumer.py`.

```python
import os
from dstask import RedisBackend, ds_task

cache = RedisBackend(url=os.environ["REDIS_URL"], ttl=3600)


@ds_task(backend=cache, last_task=True)
def total(orders, price):
    return {"revenue": int(orders["units"].sum()) * price}


print(total())
```

Run the files in order from the same shell.

```sh
python producer.py && python consumer.py
# {'revenue': 20}
```

A scheduler can run these commands on different machines. Set `REDIS_URL` to
a shared endpoint and pass the same `WORKFLOW_ID` to each machine.
Wait for the producer to succeed before starting the consumer. Each write
is independent and a failed producer can leave some outputs in the cache.

If you started the demo container, stop it with `docker stop dstask-demo`.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| `KeyError` | Confirm the producer finished and the parameter matches its output name. Check database, workflow ID, partition, TTL and eviction. |
| `CodecError` | Use a supported value type. Install the frames extra on both workers and verify both use the same codec version. |
| A parameter kept its default | Explicit arguments and defaults win. Make the parameter required to fetch it from the cache. |
| Connection refused | Verify the endpoint from the worker. Inside a container, `localhost` refers to that container. |

[Compressed transfers](transfers.md) · [API and migration](api.md) · [Tests and releases](development.md) · [Project README](../README.md)
