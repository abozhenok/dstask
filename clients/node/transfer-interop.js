import assert from "node:assert/strict";
import { Redis } from "ioredis";
import { XCom } from "./index.js";
import { RedisQueue } from "./queue.js";

const run = process.argv[2];
const redis = new Redis(process.env.DSTASK_REDIS_URL);
try {
  const cache = new XCom(redis, run, { ttl: 60, transfer: {} });
  const { orders, blob } = await cache.getMany(["orders", "blob"]);
  assert.equal(orders.numRows, 100000);
  assert.equal(orders.getChild("units").get(99999), 99999n);
  assert.equal(orders.getChild("label").get(99999), "東");
  assert.deepEqual(blob, Buffer.alloc(250000, 23));
  await cache.putMany({ reply: orders, returned: blob });

  const queue = new RedisQueue(redis, run, { transfer: { tableFormat: "arrow" } });
  const job = await queue.receive("node-1");
  assert.equal(job.data.orders.numRows, 100000);
  assert.equal(job.data.items.length, 80000);
  assert.equal(await queue.ack(job), true);
  await queue.send({ orders: job.data.orders, items: job.data.items, price: 4 });
} finally {
  redis.disconnect();
}
