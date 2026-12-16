// Copy this file into a clean consumer project with the packed dstask installed.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { Redis } from "ioredis";
import { Exchange } from "dstask";
import { RedisQueue } from "dstask/queue.js";
import { decode, encode } from "dstask/codec.js";

assert.deepEqual(decode(encode({ ok: true })), { ok: true });
assert.ok(process.env.DSTASK_REDIS_URL, "Set DSTASK_REDIS_URL to a disposable service");
const redis = new Redis(process.env.DSTASK_REDIS_URL, { maxRetriesPerRequest: 1 });
const id = randomUUID();
const queue = new RedisQueue(redis, id);
const cache = new Exchange(redis, { ttl: 60 });
try {
  await cache.put(id, { price: 2 });
  const data = await cache.get(id);
  assert.deepEqual(data, { price: 2 });
  const sent = await queue.send(data);
  const job = await queue.receive(id);
  assert.equal(job.id, sent);
  assert.deepEqual(job.data, data);
  assert.equal(await queue.ack(job), true);
  assert.deepEqual((await queue.audit()).map(row => row.event), ["sent", "received", "acknowledged"]);
  console.log("Installed dstask passed Redis exchange, delivery, acknowledgement and audit");
} finally {
  try {
    await redis.del(queue.stream, queue.auditStream, cache.key(id));
  } finally {
    redis.disconnect();
  }
}
