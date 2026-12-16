// The package test checks these bundled scripts against the Python originals.
import { readFileSync } from "node:fs";
import { decode, encode, isRecord } from "./codec.js";
import { component } from "./index.js";

const script = name => readFileSync(new URL("./lua/" + name + ".lua", import.meta.url), "utf8");
const sendScript = script("send");
const ackScript = script("ack");

function milliseconds(value, minimum) {
  if (!Number.isSafeInteger(value) || value < minimum) throw new RangeError("Invalid timeout in ms");
}

export class RedisQueue {
  #ready = false;

  constructor(redis, name, { group = "workers", transfer } = {}) {
    const prefix = "dstask:v1:queue:{" + component(name) + "}";
    component(group);
    this.name = name;
    this.group = group;
    this.transfer = transfer;
    this.stream = prefix + ":messages";
    this.auditStream = prefix + ":audit";
    this.redis = redis;
  }

  async send(data, { workflowId } = {}) {
    if (!isRecord(data) || !Object.keys(data).length) throw new TypeError("Expected named values");
    if (workflowId !== undefined) component(workflowId);
    const fields = Object.entries(data).flatMap(([k, v]) => ["data:" + component(k), encode(v, this.transfer)]);
    return this.redis.eval(sendScript, 2, this.stream, this.auditStream, this.group, workflowId ?? "", ...fields);
  }

  async #ensureGroup() {
    if (this.#ready) return;
    try {
      await this.redis.xgroup("CREATE", this.stream, this.group, "0-0", "MKSTREAM");
    } catch (error) {
      if (!error.message.startsWith("BUSYGROUP")) throw error;
    }
    this.#ready = true;
  }

  async receive(consumer, { blockMs } = {}) {
    component(consumer);
    if (blockMs !== undefined) milliseconds(blockMs, 1);
    await this.#ensureGroup();
    const block = blockMs === undefined ? [] : ["BLOCK", blockMs];
    const result = await this.redis.xreadgroupBuffer(
      "GROUP", this.group, consumer, "COUNT", 1, ...block, "STREAMS", this.stream, ">"
    );
    return result ? this.#deliver("received", consumer, result[0][1][0]) : null;
  }

  async reclaim(consumer, { minIdleMs } = {}) {
    component(consumer);
    milliseconds(minIdleMs, 0);
    await this.#ensureGroup();
    let cursor = "0-0";
    do {
      const [next, entries] = await this.redis.xautoclaimBuffer(
        this.stream, this.group, consumer, minIdleMs, cursor, "COUNT", 1
      );
      if (entries.length) return this.#deliver("reclaimed", consumer, entries[0]);
      cursor = next.toString();
    } while (cursor !== "0-0");
    return null;
  }

  async #deliver(event, consumer, [rawId, fields]) {
    const id = rawId.toString();
    let workflowId;
    const pairs = [];
    for (let i = 0; i < fields.length; i += 2) {
      const key = fields[i].toString();
      if (key === "workflow_id") workflowId = fields[i + 1].toString();
      else pairs.push([key, fields[i + 1]]);
    }
    await this.redis.xadd(this.auditStream, "*", "event", event, "message_id", id,
      "workflow_id", workflowId ?? "", "group", this.group, "consumer", consumer, "field_count", pairs.length);
    if (!pairs.length) throw new Error("Empty dstask message");
    const data = Object.fromEntries(pairs.map(([key, raw]) => {
      const name = decodeURIComponent(key.slice(5));
      if ("data:" + component(name) !== key) throw new Error("Invalid dstask field");
      return [name, decode(raw)];
    }));
    return Object.freeze({ id, queue: this.name, group: this.group, consumer, workflowId, data: Object.freeze(data) });
  }

  async ack(message) {
    if (message.queue !== this.name || message.group !== this.group) throw new Error("Wrong queue or group");
    return Boolean(await this.redis.eval(ackScript, 2, this.stream, this.auditStream, this.group,
      message.consumer, message.id, message.workflowId ?? "", Object.keys(message.data).length));
  }

  async audit({ start = "-", count = 100 } = {}) {
    if (!Number.isSafeInteger(count) || count < 1) throw new RangeError("Invalid event count");
    const rows = await this.redis.xrange(this.auditStream, start, "+", "COUNT", count);
    return rows.map(([id, fields]) => {
      const row = {};
      for (let i = 0; i < fields.length; i += 2) row[fields[i]] = fields[i + 1];
      return { ...row, event_id: id, time_ms: Number(id.split("-")[0]), field_count: Number(row.field_count) };
    });
  }
}
