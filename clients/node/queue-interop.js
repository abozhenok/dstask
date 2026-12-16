import assert from "node:assert/strict";
import { Redis } from "ioredis";
import { RedisQueue } from "./queue.js";

const redis = new Redis(process.env.DSTASK_REDIS_URL);
try {
  const queue = new RedisQueue(redis, process.argv[2]);
  const job = await queue.receive("node", { blockMs: 1000 });
  assert.equal(job.workflowId, "run:東京");
  assert.equal(job.data.orders.numRows, 2);
  assert.equal(job.data["unit price"], 4);
  assert.equal(await queue.ack(job), true);
  assert.equal(await queue.ack(job), false);
  assert.equal(await queue.receive("node"), null);
  const abandoned = await queue.reclaim("node-retry", { minIdleMs: 0 });
  assert.equal(abandoned.data.retry, true);
  assert.equal(await queue.ack(abandoned), true);
  assert.equal(await queue.reclaim("node-retry", { minIdleMs: 0 }), null);
  await queue.send({ "orders": job.data.orders, "revenue": 20, "note": Buffer.of(255) },
    { workflowId: job.workflowId });
  const events = await queue.audit({ count: 2 });
  assert.deepEqual(events.map(row => row.event), ["sent", "received"]);
  const next = await queue.audit({ start: "(" + events[1].event_id, count: 1 });
  assert.equal(next[0].field_count, 2);
  assert.equal(next[0].message_id, job.id);
} finally {
  redis.disconnect();
}
