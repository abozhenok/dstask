import assert from "node:assert/strict";
import test from "node:test";
import { RedisQueue } from "./queue.js";

test("Invalid fields, timeouts and foreign acknowledgements fail before any Redis command", async () => {
  const queue = new RedisQueue({}, "a:b");
  assert.equal(queue.stream, "dstask:v1:queue:{a%3Ab}:messages");
  await assert.rejects(queue.send({}), TypeError);
  await assert.rejects(queue.send({ v: 1 }, { workflowId: "" }), TypeError);
  await assert.rejects(queue.receive("reader", { blockMs: 0 }), RangeError);
  await assert.rejects(queue.reclaim("reader", { minIdleMs: -1 }), RangeError);
  await assert.rejects(queue.ack({ queue: "other" }), /Wrong queue/);
});

test("npm ships the same license and Redis scripts as Python", async () => {
  const { readFile } = await import("node:fs/promises");
  const read = path => readFile(new URL(path, import.meta.url), "utf8");
  assert.equal(await read("LICENSE"), await read("../../LICENSE"));
  for (const name of ["ack", "send"]) {
    assert.equal(await read(`lua/${name}.lua`), await read(`../../dstask/lua/${name}.lua`));
  }
});
