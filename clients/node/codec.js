import { Table, tableFromIPC, tableToIPC } from "apache-arrow";

const JSON_HEADER = Buffer.from("dstask:1:json:");
const BYTES_HEADER = Buffer.from("dstask:1:bytes:");
const ARROW_HEADER = Buffer.from("dstask:1:arrow:");
const utf8 = new TextDecoder("utf-8", { fatal: true });

export function isRecord(value) {
  if (value === null || typeof value !== "object") return false;
  const prototype = Object.getPrototypeOf(value);
  return (prototype === Object.prototype || prototype === null) && !Object.getOwnPropertySymbols(value).length;
}

function mapRecord(value, convert) {
  return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, convert(v)]));
}

function pack(value) {
  if (value === null || typeof value === "string" || typeof value === "boolean") return value;
  if (typeof value === "bigint") return JSON.rawJSON(value.toString());
  if (typeof value === "number") {
    if (Number.isNaN(value)) return ["float", "nan"];
    if (!Number.isFinite(value)) return ["float", value > 0 ? "inf" : "-inf"];
    if (Number.isInteger(value) && !Number.isSafeInteger(value)) {
      throw new RangeError("Unsafe integer Number. Supply a BigInt instead.");
    }
    return Object.is(value, -0) ? JSON.rawJSON("-0.0") : value;
  }
  if (value instanceof Uint8Array) return ["bytes", Buffer.from(value).toString("base64")];
  if (Array.isArray(value)) return ["list", Array.from(value, pack)];
  if (isRecord(value)) return mapRecord(value, pack);
  throw new TypeError("Unsupported dstask value. Use plain records, arrays or supported scalars.");
}

function unpack(value) {
  if (isRecord(value)) return mapRecord(value, unpack);
  if (!Array.isArray(value)) return value;
  if (value.length !== 2) throw new TypeError("Invalid dstask tag");
  const [tag, payload] = value;
  if (tag === "list" && Array.isArray(payload)) return payload.map(unpack);
  if (tag === "bytes" && typeof payload === "string") {
    const buffer = Buffer.from(payload, "base64");
    if (buffer.toString("base64") === payload) return buffer;
  }
  if (tag === "float") {
    if (payload === "nan") return NaN;
    if (payload === "inf") return Infinity;
    if (payload === "-inf") return -Infinity;
  }
  throw new TypeError("Unsupported or invalid dstask tag: " + tag);
}

// Read the original JSON token before a Python integer loses precision in JS.
function reviveNumber(key, value, context) {
  if (typeof value !== "number") return value;
  if (!Number.isSafeInteger(value) && /^-?\d+$/.test(context.source)) {
    return BigInt(context.source);
  }
  if (!Number.isFinite(value)) throw new RangeError("Non-finite JSON number");
  return value;
}

export function encode(value) {
  if (value instanceof Table) return Buffer.concat([ARROW_HEADER, tableToIPC(value, "stream")]);
  if (value instanceof Uint8Array) return Buffer.concat([BYTES_HEADER, value]);
  return Buffer.concat([JSON_HEADER, Buffer.from(JSON.stringify(pack(value)))]);
}

export function decode(data) {
  if (!Buffer.isBuffer(data)) throw new TypeError("Expected a binary Redis response");
  const startsWith = prefix => data.subarray(0, prefix.length).equals(prefix);
  if (startsWith(BYTES_HEADER)) return data.subarray(BYTES_HEADER.length);
  if (startsWith(ARROW_HEADER)) {
    const stream = data.subarray(ARROW_HEADER.length);
    // Arrow JS treats short or truncated streams as empty tables. Both clients
    // write modern IPC continuation markers and an explicit end-of-stream.
    if (stream.length < 16 || stream.readInt32LE(0) !== -1 ||
        stream.readInt32LE(stream.length - 8) !== -1 || stream.readInt32LE(stream.length - 4) !== 0) {
      throw new TypeError("Invalid dstask Arrow stream");
    }
    return tableFromIPC(stream);
  }
  if (startsWith(JSON_HEADER)) {
    return unpack(JSON.parse(utf8.decode(data.subarray(JSON_HEADER.length)), reviveNumber));
  }
  throw new TypeError("Unknown dstask payload format or version");
}
