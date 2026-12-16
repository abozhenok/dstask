# Exchanging values

## Direct access

Use `XCom` to share a value without decorating a function.

```python
from dstask import MemoryBackend, XCom

cache = MemoryBackend(ttl=60)
run = XCom(cache, workflow_id="import-42", task_id="west")
run.put("progress", {"rows": 100, "done": False})
assert run.get("progress")["rows"] == 100
assert run.delete("progress") is True
run.clean_up()
```

- `get(name)` leaves the value in place. A stored `None` is a value. A
  missing, expired or evicted key raises `KeyError`.
- `put(name, value)` replaces the value and resets its TTL. If several
  producers write the same name, the last write wins.
- `delete(name)` returns whether a live value was removed. `clean_up()`
  closes connections owned by the backend and leaves the data alone.
- `return_data(a=1, b=2)` writes multiple names. `pull_arguments(["a"])`
  returns a single value. Zero or multiple names return a tuple in order.

`workflow_id` identifies a run. `task_id` optionally separates partitions
within it. Set the same pair on each worker that shares data. Both `XCom`
and `ds_task` read missing IDs from `WORKFLOW_ID` and `TASK_ID`. IDs and
names must be non-blank strings. Keys start with `dstask:v1:` followed
by the run ID, optional partition and name. Each component is URL-escaped
before joining it with `:`, so `run:a` and a partition `a` of `run`
are distinct. This naming scheme does not enforce access control.

## Decorated functions

`@ds_task(backend=cache, workflow_id="run-42")` resolves inputs when you
call the function. Python positional arguments, keywords and defaults
take priority. Each unsupplied required parameter, including keyword-only
parameters, is fetched by name. Variadic arguments pass through unchanged.

Return a mapping with non-empty string keys to publish outputs. The
caller receives the mapping too. Return `None` to publish nothing.
Outputs are written individually. A multi-key write or read is not an
atomic snapshot. For coordinated updates, run consumers only after the
producer succeeds, and give retries a fresh workflow ID if necessary.

Raising `CancelTaskEvent` stops this call, closes owned connections and
returns `None`. It has no effect on other workers. Other exceptions
propagate. `last_task=True` closes connections even when the task fails.
For long-running workers, reuse a backend and call `backend.teardown()` at
shutdown.

## Cache options

| Backend | How to create it | Scope |
| --- | --- | --- |
| Memory | `MemoryBackend(ttl=60)` | Threads sharing the same instance in one process |
| Redis | `RedisBackend("localhost", 6379, 0, ttl=600)` | Workers using one Redis database |
| Async Redis | `AsyncRedisBackend(url=redis_url, ttl=600)` | Async workers, compatible with synchronous Redis keys |
| Memcached | `MemcachedBackend("localhost", 11211, ttl=600)` | Workers using the same server, requires `.[memcached]` |

`ttl` is a positive integer number of seconds set by the writer. It
defaults to `None` for no expiry. Memory reclaims expired entries on the
next cache operation. Memcached supports relative TTLs up to 30 days.
Keep its encoded key under the 250-byte limit and check the server's
item-size limit before sending large tables. For larger datasets, consider
sharing a durable object URL and checksum.

Both Redis backends accept host, port and db, a `url=` (`redis://` or
`rediss://`), or a preconfigured `client=`. Use one connection style.
Redis and Memcached accept caller-owned clients that return raw bytes.
Leave Redis response decoding disabled. Close injected clients yourself.
Use private, access-controlled cache endpoints and trusted writers,
especially when decoding Arrow data. Keep credentials out of source code.

## Async Redis

Use `async def` with an async backend and await each call. The following
function shares data with synchronous workers using the same run ID.

```python
from dstask import AsyncRedisBackend, AsyncXCom, ds_task


async def calculate(redis_url, run_id):
    cache = AsyncRedisBackend(url=redis_url, ttl=300)
    run = AsyncXCom(cache, run_id)

    @ds_task(backend=cache, workflow_id=run_id)
    async def double(count):
        return {"result": count * 2}

    try:
        await run.put("count", 21)
        await double()
        return await run.get("result")
    finally:
        await run.clean_up()
```

Network operations are asynchronous. Encoding and decoding large
DataFrames still uses the calling thread.

## Values and extensions

The default `Codec` writes tagged JSON for `None`, booleans, integers,
floats, strings, bytes, `date`, `datetime`, `Decimal`, `UUID`, tuples, lists
and dictionaries with string keys. Containers may be nested. Dates retain
their type. A datetime keeps its UTC offset, without a named time zone.
Date-like text stays text.

A pandas DataFrame must be a **top-level value**, e.g. `{"rows": frame}`
as a task result or `run.put("rows", frame)`. The frames extra uses
Arrow IPC with pandas metadata. Use Arrow-compatible columns. Common NumPy
integer, floating-point and boolean results become Python scalars.
Pandas timestamps preserve nanosecond precision and `NaT` survives a round
trip. Install the frames extra on both sides for these pandas types.
Unsupported values, malformed payloads and unknown formats raise
`CodecError`. Cache driver errors propagate.

Supply `codec=` on both sides to use a custom object with
`dumps(value) -> bytes` and `loads(data) -> value`. To add a cache, subclass
`XcomBackend`, implement `push(key, value)` and `pull(key)`, and use
`self.to_bytes` and `self.from_bytes` for conversion. Raise `KeyError`
on a miss. Implement `delete` for explicit removal and `teardown` if
you own connections. The decorator expects the same sync or async
convention on all methods.

## Upgrading from 0.0.1

1. Use Python 3.10 or newer. Install the frames extra wherever a worker
   sends or receives tables. Existing module imports remain available.
2. Finish active runs before upgrading. The new key prefix separates
   new writes from the legacy format. Recompute data with upgraded
   producers. Old pickle and untagged Arrow entries cannot be read.
   Expire or delete only your known legacy keys.
3. Check callers that relied on decorated functions always returning
   `None`, automatic date parsing or arbitrary pickled objects.
   Async Redis teardown now requires `await`. Missing inputs raise `KeyError`.

[Two-worker walkthrough](README.md) · [Tests and releases](development.md)
