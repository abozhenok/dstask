import { randomUUID } from "node:crypto";
import { tableFromArrays } from "apache-arrow";
import { Redis } from "ioredis";
import { Exchange } from "./index.js";

const redis = new Redis(process.env.DSTASK_REDIS_URL ?? "redis://127.0.0.1:6379/0");
const cache = new Exchange(redis, { ttl: 60 });
const run = randomUUID();
const orders = tableFromArrays({ qty: Int32Array.of(3, 5) });
try {
  await cache.putMany({ [run]: orders, [run + "/price"]: 2 });
  const data = await cache.getMany([run, run + "/price"]);
  const units = Array.from(data[run].getChild("qty")).reduce((a, b) => a + b, 0);
  console.log("Total:", units * data[run + "/price"]); // 16
} finally {
  redis.disconnect();
}
