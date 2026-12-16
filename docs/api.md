# Exchanging values

## Direct access

Use `Exchange` for a shared set of names. It ignores workflow environment
variables. For concurrent runs, use `XCom` with the same methods and an
explicit workflow ID.

```python
from dstask import Exchange, MemoryBackend, XCom

cache = MemoryBackend(ttl=60)
values = Exchange(cache)
values.put_many({"price": 4, "units": 5})
assert values.get_many(["price", "units"]) == {"price": 4, "units": 5}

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
- `put_many(mapping)` writes several names. `get_many(names)` returns a
  dictionary in request order and raises `KeyError` if any key is missing.
  Duplicate names are read once. Both methods accept empty batches.
- On `XCom`, `return_data(a=1, b=2)` writes multiple names. `pull_arguments(["a"])`
  returns a single value. Zero or multiple names return a tuple in order.

Enable the Python `dstask.exchange` logger at INFO to log successful
operations, including the key names but no payloads. Configure a handler
and timestamp format in your application. Keep sensitive data out of
identifiers. For per-message history and redelivery, use a
[queue](queue.md).

`workflow_id` identifies a run. `task_id` optionally separates partitions
within it. Set the same pair on each worker that shares data. Both `XCom`
and `ds_task` read missing IDs from `WORKFLOW_ID` and `TASK_ID`. IDs and
names must be non-blank strings. Workflow keys start with `dstask:v1:` followed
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
Each call batches its missing inputs and its named outputs. On
standalone Redis this uses MGET and pipelined SET commands. Memcached
uses `get_many` and `set_many`. Outputs remain separate cache entries.
A multi-key write or read is not an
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
| Valkey | `RedisBackend(url=valkey_url)` | Redis-compatible endpoint, use a redis:// or rediss:// URL |
| SQLite | `SQLiteBackend("cache.db", ttl=300)` | Processes sharing a local file |
| Custom | `CacheBackend(client)` or `AsyncCacheBackend(client)` | Binary cache clients and callbacks |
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

SQLite keeps values on disk across process restarts. Open one backend per
process. Expired keys become invisible immediately and are reclaimed on
a later write. Use a writable local file for this cache.

Other Redis-compatible endpoints may work if they support the required
commands and binary responses. Native Redis batch reads assume a standalone
endpoint. Keys distributed across Redis Cluster slots cannot share MGET.
Check support for Streams, scripts and consumer groups before using a queue.

### Adapt another cache

If a binary cache client exposes `get(key)`, `set(key, bytes)` and
`delete(key)`, pass it to `CacheBackend(client)`. Use
`CacheBackend(client, ttl=60, ttl_keyword="expire")` for a client that takes
`expire=60`. The default keyword is `timeout`. With no TTL, the client
applies its own default. A missing key must return `None`, a rejected write
must return `False` or raise, and deletion must indicate whether it removed
a value. For another interface, map the three operations explicitly.

```python
from dstask import CacheBackend, Exchange

store = {}
cache = CacheBackend(
    get=store.get,
    set=store.__setitem__,
    delete=lambda key: store.pop(key, None) is not None,
)
values = Exchange(cache)
values.put("items", [1, 2])
assert values.get("items") == [1, 2]
```

Use `AsyncCacheBackend` with awaitable callbacks and `AsyncExchange` or
`AsyncXCom`. The caller owns these clients. The adapters fall back to one
operation per value. For native batching, override `push_many` and
`pull_many` on your backend.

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

See [compressed transfers](transfers.md) for opt-in Feather V2, IPC stream,
Parquet and zlib settings for large values.

The default `Codec` writes tagged JSON for `None`, booleans, integers,
floats, strings, `date`, `datetime`, `Decimal`, `UUID`, tuples, lists
and dictionaries with string keys. Top-level bytes use a raw binary format.
Nested bytes use Base64 inside JSON. Containers may be nested. Dates retain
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

Workers that operate on Arrow tables can skip pandas conversion by passing
`codec=ArrowCodec` to the backend. They read tables as `pyarrow.Table` and
can write either a table or a DataFrame. The wire format stays compatible
with pandas and Node.js workers. This example selects columns before
returning data to a pandas consumer.

```python
from dstask import ArrowCodec, Exchange, RedisBackend

values = Exchange(RedisBackend(codec=ArrowCodec, ttl=300))
try:
    orders = values.get("orders")
    values.put("quantities", orders.select(["units"]))
finally:
    values.clean_up()
```

Supply `codec=` on both sides to use a custom object with
`dumps(value) -> bytes` and `loads(data) -> value`. To add a cache, subclass
`XcomBackend`, implement `push(key, value)` and `pull(key)`, and use
`self.to_bytes` and `self.from_bytes` for conversion. Raise `KeyError`
on a miss. Implement `delete` for explicit removal and `teardown` if
you own connections. The decorator expects the same sync or async
convention on all methods.

## Upgrading older workers

**From 0.1.0**. Upgrade readers before writers. The new raw binary prefix
is unreadable by old readers. Workflow keys and previous JSON and Arrow
entries still work. See the [wire format](protocol.md).

**From 0.0.1**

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
