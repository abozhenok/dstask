import assert from "node:assert/strict";
import test from "node:test";
import { tableFromArrays } from "apache-arrow";
import { decode, encode } from "./codec.js";
import { Exchange, XCom } from "./index.js";

test("nested JSON values cannot masquerade as tags or prototypes", () => {
  const value = {
    ["__proto__"]: { ok: false },
    scalars: [null, true, false, -0, 1.25, NaN, Infinity, -Infinity, "東京"],
    nested: { data: [Buffer.of(255), ["bytes", "AQ=="]] },
  };
  assert.deepEqual(decode(encode(value)), value);
  assert.equal(encode([1, null]).toString(), 'dstask:1:json:["list",[1,null]]');
});

test("exact Python integers become BigInt outside the safe range", () => {
  const wire = Buffer.from("dstask:1:json:9007199254740993");
  assert.equal(decode(wire), 9007199254740993n);
  assert.deepEqual(encode(9007199254740993n), wire);
  assert.throws(() => encode(2 ** 53), /BigInt/);
});

test("binary values and tables use binary frames", () => {
  const data = new Uint8Array([0, 255]);
  const raw = encode(data);
  assert.deepEqual(raw, Buffer.from("dstask:1:bytes:\x00\xff", "latin1"));
  assert.deepEqual(decode(raw), Buffer.from(data));
  const orders = tableFromArrays({ qty: Int32Array.of(3, 5) });
  const result = decode(encode(orders));
  assert.equal(result.numRows, 2);
  assert.equal(result.getChild("qty").get(1), 5);
});

test("unsupported values, malformed payloads and unknown tags fail explicitly", () => {
  for (const value of [undefined, new Date(), new Map(), [undefined], { a: Symbol() }, { [Symbol()]: 1 }]) {
    assert.throws(() => encode(value), /Unsupported/);
  }
  for (const text of ["legacy", "dstask:1:arrow:abc", 'dstask:1:json:["date","2026-03-11"]', 'dstask:1:json:["bytes","?"]']) {
    assert.throws(() => decode(Buffer.from(text)), /dstask/);
  }
});

test("direct and scoped keys use Python percent escaping", () => {
  assert.equal(new Exchange().key("a:b"), "dstask:direct:v1:a%3Ab");
  assert.equal(new XCom(null, "r").key("~"), "dstask:v1:r:~");
  const scope = new XCom(null, "r/a", { taskId: "é:*" });
  assert.equal(scope.key("a!b'() "), "dstask:v1:r%2Fa:%C3%A9%3A%2A:a%21b%27%28%29%20");
  assert.throws(() => scope.key(" "), /non-empty/);
  assert.throws(() => new Exchange(null, { ttl: 0 }), /positive/);
});

test("batches distinguish null from missing and propagate Redis failures", async () => {
  const exchange = new Exchange({
    mgetBuffer: async () => [encode(null), null],
    pipeline: () => ({ set() {}, exec: async () => [[new Error("write failed")]] }),
  });
  assert.deepEqual(await exchange.getMany(["a"]), { a: null });
  await assert.rejects(exchange.getMany(["a", "b"]), /Missing dstask key: b/);
  await assert.rejects(exchange.putMany({ key: 1 }), /write failed/);
  assert.deepEqual(await exchange.getMany([]), {});
  await exchange.putMany({});
});

test("large values use zlib only when it saves space", () => {
  for (const value of [Buffer.alloc(80000, 123), { name: "worker".repeat(20000), id: 5 }]) {
    const raw = encode(value, {});
    assert.ok(raw.subarray(0, 14).equals(Buffer.from("dstask:1:zlib:")));
    assert.deepEqual(decode(raw), value);
    assert.deepEqual(encode(value, { compressValues: false }), encode(value));
    assert.throws(() => decode(raw.subarray(0, -1)));
    assert.throws(() => decode(Buffer.concat([raw, Buffer.of(0)])));
    raw.writeUInt32BE(0xffffffff, 14);
    assert.throws(() => decode(raw), /size/);
  }
  assert.deepEqual(encode(42, { minBytes: 0 }), encode(42));
  assert.throws(() => encode(1, { minBytes: -1 }), /minBytes/);
  assert.throws(() => encode(1, { tableFormat: "csv" }), /tableFormat/);
  assert.throws(() => encode(1, { compression: "bad" }), /compression/);
});

test("compressed Feather files and IPC streams retain Arrow types", () => {
  const orders = tableFromArrays({ units: new Int32Array(100000).fill(4) });
  for (const tableFormat of ["arrow", "feather"]) {
    const raw = encode(orders, { tableFormat });
    assert.ok(raw.length < 4000);
    assert.equal(decode(raw).getChild("units").get(99999), 4);
    assert.throws(() => decode(raw.subarray(0, -1)));
    assert.equal(decode(encode(orders, { tableFormat, compression: null })).numRows, 100000);
  }
});
