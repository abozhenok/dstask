// Invoked by tests/integration/test_node.py against a live Redis instance.
import assert from "node:assert/strict";
import { tableFromArrays } from "apache-arrow";
import { Redis } from "ioredis";
import { Exchange, XCom } from "./index.js";

const run = process.argv[2];
const redis = new Redis(process.env.DSTASK_REDIS_URL);
try {
  const direct = new Exchange(redis, { ttl: 60 });
  const raw = await direct.get(run);
  assert.deepEqual(raw, Buffer.from([0, 255, 1]));
  await direct.put(run, Buffer.from(raw).reverse());

  const scope = new XCom(redis, run, { taskId: "東京 /:!*'()", ttl: 60 });
  const { orders, metadata } = await scope.getMany(["orders", "metadata"]);
  assert.deepEqual(metadata, { values: [true, null, 0.125, "東京", 2n ** 70n + 7n, Buffer.of(0, 255)] });
  assert.equal(orders.numRows, 2);
  assert.equal(orders.getChild("sku").get(0), "A");
  assert.equal(orders.getChild("qty").get(1), 5n);

  const totals = tableFromArrays({ total: Int32Array.of(6, 10) });
  await scope.putMany({ echoed: orders, totals, reply: { from: "node", metadata } });
  assert.ok((await redis.ttl(scope.key("totals"))) > 0);
  assert.equal(await scope.delete("metadata"), true);
  await assert.rejects(scope.get("metadata"), /Missing dstask key/);
} finally {
  redis.disconnect();
}
