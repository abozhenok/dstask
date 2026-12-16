![dstask courier bird carrying a parcel](https://raw.githubusercontent.com/abozhenok/dstask/main/docs/assets/dstask.png)

# dstask for Node.js

Pass variables and Apache Arrow tables between Node.js and Python via Redis
or Valkey. Use Redis Streams for jobs that need retries and an audit trail.

Use Node.js 22 or later. Install the client from the
[0.2.1 release](https://github.com/abozhenok/dstask/releases/tag/v0.3.0)
with npm.

```sh
npm install https://github.com/abozhenok/dstask/releases/download/v0.3.0/dstask-0.3.0.tgz ioredis
```

Save this as `example.mjs` and run `node example.mjs` with Redis on localhost
or set `DSTASK_REDIS_URL` to your Redis endpoint.

```js
import { Redis } from "ioredis";
import { Exchange } from "dstask";

const redis = new Redis(process.env.DSTASK_REDIS_URL ?? "redis://127.0.0.1:6379/0");
const cache = new Exchange(redis, { ttl: 60 });
try {
  await cache.putMany({ units: 5, price: 4 });
  const { units, price } = await cache.getMany(["units", "price"]);
  console.log(units * price); // 20
} finally {
  redis.disconnect();
}
```

## Read a DataFrame from Python

Install [Python's dstask](https://pypi.org/project/dstask/) with `python -m pip install 'dstask[frames]'`. Set `DSTASK_REDIS_URL` on both workers and run the Python producer first.

```python
import os
import pandas as pd
from dstask import Exchange, RedisBackend

cache = Exchange(RedisBackend(url=os.environ["DSTASK_REDIS_URL"], ttl=300))
try:
    cache.put_many({"orders": pd.DataFrame({"qty": [3, 5]}), "price": 2})
finally:
    cache.clean_up()
```

Save the consumer as `consumer.mjs` in your Node.js project. The caller owns the ioredis connection.

```js
import { Redis } from "ioredis";
import { Exchange } from "dstask";

const redis = new Redis(process.env.DSTASK_REDIS_URL);
const cache = new Exchange(redis, { ttl: 300 });
try {
  const { orders, price } = await cache.getMany(["orders", "price"]);
  const quantities = Array.from(orders.getChild("qty"));
  const units = quantities.reduce((sum, qty) => sum + qty, 0n);
  await cache.put("total", units * BigInt(price));
} finally {
  redis.disconnect();
}
```

Python can now read `cache.get("total")` from another `Exchange` on that database. For concurrent runs, scope the same names with `new XCom(redis, "run-42", { taskId: "east", ttl: 300 })` and Python's `XCom(backend, "run-42", "east")`. Omit the partition on both sides if unused. Node takes both IDs explicitly.

## Compressed transfers

Use Node.js 22.15+ or 24+ to read Zstandard-compressed Arrow streams and
Feather V2 files from Python. Use `new Exchange(redis, { transfer: {} })` to
write compressed values. The same `transfer` option works with `XCom` and
`RedisQueue`. Large tables use Feather V2, or set `tableFormat: "arrow"`
inside `transfer` for a stream. Node applies zlib to the whole payload only
when it saves bytes. The default `minBytes` is 65536. Choose Zstandard or
uncompressed IPC on Python writers. The stock Node client does not decode
LZ4 or Parquet. [Wire details and examples](https://github.com/abozhenok/dstask/blob/v0.3.0/docs/transfers.md).

## Behavior and supported types

- `put(name, value)` and `putMany({ name: value })` overwrite keys. The optional TTL is in seconds. A Redis pipeline can apply some writes before an error.
- `get(name)` and `getMany(["name"])` reject missing keys. A stored `null` is valid. `getMany` returns a record keyed by name. `delete(name)` returns a boolean.
- Exchange strings, booleans, numbers, `null`, arrays, plain string-keyed objects and binary values. `Buffer` and `Uint8Array` read back as `Buffer`. A top-level binary value stays raw. Inside a collection it uses Base64.
- Python integers outside the safe JavaScript range become `BigInt`. Write large integers as `BigInt`. Unsafe integer-valued `Number` inputs throw. Small integers read back as `Number`, and whole JavaScript numbers usually become Python integers.
- Use a top-level Apache Arrow `Table` for a pandas DataFrame. Both clients default to Arrow IPC streams. An explicit pandas index can appear as a column, and Arrow 64-bit integer columns yield `BigInt`. Keep the Arrow schema metadata when forwarding a table to preserve pandas index information.
- Python tuple, UUID, decimal, date, datetime and timestamp tags raise an error in Node. Convert them to lists or strings explicitly. JavaScript `Date`, `Map`, `undefined` and nested tables are unsupported.

Only share a Redis database with trusted writers. Use `rediss://` for TLS where available.

## Process queued work

The npm package bundles the queue's Lua scripts. With the same Redis
endpoint, queue name and consumer group, either language can send or
process the job.

```js
import { Redis } from "ioredis";
import { RedisQueue } from "dstask/queue.js";

const redis = new Redis(process.env.DSTASK_REDIS_URL);
const jobs = new RedisQueue(redis, "orders");
try {
  await jobs.send({ units: 5, price: 4 }, { workflowId: "orders-42" });
  const job = await jobs.receive("node-1", { blockMs: 1000 });
  if (job) {
    console.log(job.id, job.data.units * job.data.price);
    if (!await jobs.ack(job)) console.warn("Ownership changed or already acknowledged");
  }
  console.log(await jobs.audit({ count: 10 }));
} finally {
  redis.disconnect();
}
```

Use a unique consumer name per live worker. To retry a stalled delivery,
call `await jobs.reclaim("node-2", { minIdleMs: 60000 })` and process and
acknowledge the returned job. Read the [queue guide](https://github.com/abozhenok/dstask/blob/main/docs/queue.md)
for delivery guarantees, audit gaps and retention.

## Benchmarks

[Compare Arrow, JSON and MessagePack](https://github.com/abozhenok/dstask/tree/v0.3.0/benchmarks#readme)
for pandas serialization time, peak allocation and payload size. These results
measure the Python side of a DataFrame exchange.

## Tests

In the [repository](https://github.com/abozhenok/dstask), run `npm ci --ignore-scripts` and `npm test` from `clients/node` for the Node unit tests. From the repository root, use the Python development and frame extras and run the interoperability test with Redis.

```sh
DSTASK_NODE_TESTS=1 DSTASK_REDIS_URL=redis://127.0.0.1:6379/0 \
  python -m pytest tests/integration/test_node*.py
```
