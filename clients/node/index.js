import { decode, encode, isRecord } from "./codec.js";

export function component(name) {
  if (typeof name !== "string" || !name.trim()) throw new TypeError("Expected a non-empty key or ID");
  // Python's urllib.parse.quote(safe="") also escapes these five characters.
  return encodeURIComponent(name).replace(/[!'()*]/g, c => "%" + c.charCodeAt(0).toString(16).toUpperCase());
}

export class Exchange {
  constructor(redis, { ttl, transfer } = {}) {
    if (ttl !== undefined && (!Number.isSafeInteger(ttl) || ttl <= 0)) {
      throw new RangeError("ttl must be a positive integer number of seconds");
    }
    this.redis = redis;
    this.ttl = ttl;
    this.transfer = transfer;
    this.prefix = "dstask:direct:v1";
  }

  key(name) {
    return this.prefix + ":" + component(name);
  }

  async put(name, value) {
    const key = this.key(name);
    await this.redis.set(key, encode(value, this.transfer), ...this.#expiry());
  }

  async get(name) {
    const data = await this.redis.getBuffer(this.key(name));
    return this.#read(name, data);
  }

  async delete(name) {
    return Boolean(await this.redis.del(this.key(name)));
  }

  async putMany(values) {
    if (!isRecord(values)) throw new TypeError("putMany expects a record of named values");
    const entries = Object.entries(values);
    if (!entries.length) return;

    const pipeline = this.redis.pipeline();
    for (const [name, value] of entries) {
      pipeline.set(this.key(name), encode(value, this.transfer), ...this.#expiry());
    }
    // Redis can reject individual commands in an otherwise successful pipeline.
    for (const [error] of await pipeline.exec()) {
      if (error) throw error;
    }
  }

  async getMany(names) {
    if (!Array.isArray(names)) throw new TypeError("getMany expects an array of names");
    if (!names.length) return {};
    const keys = Array.from(names, name => this.key(name));
    const data = await this.redis.mgetBuffer(...keys);
    return Object.fromEntries(names.map((name, i) => [name, this.#read(name, data[i])]));
  }

  #expiry() {
    return this.ttl === undefined ? [] : ["EX", this.ttl];
  }

  #read(name, data) {
    if (data === null) throw new Error("Missing dstask key: " + name);
    return decode(data);
  }
}

export class XCom extends Exchange {
  constructor(redis, workflowId, { taskId, ttl, transfer } = {}) {
    super(redis, { ttl, transfer });
    this.prefix = "dstask:v1:" + component(workflowId);
    if (taskId != null) this.prefix += ":" + component(taskId);
  }
}
