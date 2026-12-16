# dstask for Node.js

Use Node.js 22+ with Redis and a Python worker on the same Redis database. From the repository root, try the self-contained [example](example.js) against a local Redis server.

```sh
cd clients/node
npm ci --ignore-scripts
export DSTASK_REDIS_URL=redis://127.0.0.1:6379/0
npm run example
```

The example creates two unique keys, prints a total of 16, and lets both keys expire after 60 seconds.

## Read a DataFrame from Python

Install Python's `dstask[frames]` extra. Run this producer first with the same `DSTASK_REDIS_URL`.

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

Save the consumer as an ES module beside `index.js`. The caller owns the ioredis connection.

```js
import { Redis } from "ioredis";
import { Exchange } from "./index.js";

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

## Behavior and supported types

- `put(name, value)` and `putMany({ name: value })` overwrite keys. The optional TTL is in seconds. A Redis pipeline can apply some writes before an error.
- `get(name)` and `getMany(["name"])` reject missing keys. A stored `null` is valid. `getMany` returns a record keyed by name. `delete(name)` returns a boolean.
- Exchange strings, booleans, numbers, `null`, arrays, plain string-keyed objects and binary values. `Buffer` and `Uint8Array` read back as `Buffer`. A top-level binary value stays raw. Inside a collection it uses Base64.
- Python integers outside the safe JavaScript range become `BigInt`. Write large integers as `BigInt`. Unsafe integer-valued `Number` inputs throw. Small integers read back as `Number`, and whole JavaScript numbers usually become Python integers.
- Use a top-level Apache Arrow `Table` for a pandas DataFrame. Both clients use Arrow IPC streams. An explicit pandas index can appear as a column, and Arrow 64-bit integer columns yield `BigInt`. Keep the Arrow schema metadata when forwarding a table to preserve pandas index information.
- Python tuple, UUID, decimal, date, datetime and timestamp tags raise an error in Node. Convert them to lists or strings explicitly. JavaScript `Date`, `Map`, `undefined` and nested tables are unsupported.

Only share a Redis database with trusted writers. Use `rediss://` for TLS where available.

## Process queued work

Run from this checkout. The queue uses the same
[Lua scripts](../../dstask/lua) as Python, so keep `dstask/lua` alongside
`clients/node` when deploying. With the same Redis endpoint, queue name and
consumer group, either language can send or process the job.

```js
import { Redis } from "ioredis";
import { RedisQueue } from "./queue.js";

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
acknowledge the returned job. Read the [queue guide](../../docs/queue.md)
for delivery guarantees, audit gaps and retention.

## Tests

Run `npm test` here for the Node unit tests. From the repository root, use the Python development and frame extras and run the interoperability test with Redis.

```sh
DSTASK_NODE_TESTS=1 DSTASK_REDIS_URL=redis://127.0.0.1:6379/0 \
  python -m pytest tests/integration/test_node*.py
```
