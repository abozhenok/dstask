# Interoperability

The cache contains bytes. A worker in any language can read and write them.
Use the [Node client](../clients/node/README.md) as a reference. This page
specifies the default codec. Custom codecs require agreement between peers.

## Addressing a value

Encode each component as UTF-8. Leave ASCII letters, digits and `-._~` in
place. Encode all other bytes as uppercase `%HH`, including percent signs,
colons, slashes and spaces. For example, `west:1 / α` becomes
`west%3A1%20%2F%20%CE%B1`. Join components **after** encoding.

| Mode | Cache key |
| --- | --- |
| Direct | `dstask:direct:v1:<name>` |
| Workflow | `dstask:v1:<run>:<name>` |
| Partitioned workflow | `dstask:v1:<run>:<partition>:<name>` |

Each entry stores one value. A batch is a collection of independent keys,
so its results may reflect different writes. For a set of values that must
travel together, use a single [queue message](queue.md#retention-and-interoperability)
or one JSON object when the values are JSON-compatible. A cache miss is
different from a stored null.

## Reading and writing bytes

Match one ASCII prefix at offset zero, strip it, then decode the remaining
bytes. Reject unknown formats and versions. Avoid automatic string decoding
in the cache client.

| Prefix | Body |
| --- | --- |
| `dstask:1:json:` | UTF-8 JSON, with tagged arrays as described below |
| `dstask:1:bytes:` | Raw binary, including zero-length values |
| `dstask:1:arrow:` | One Apache Arrow IPC **stream** with schema and record batches |
| `dstask:1:feather:` | Feather V2 (Arrow IPC file) |
| `dstask:1:parquet:` | Parquet file |
| `dstask:1:zlib:` | Four-byte unsigned big-endian decoded length, followed by one RFC 1950 zlib stream |

Version 0.3 adds the last three rows and optionally compressed IPC streams.
The zlib body expands to one complete JSON, raw bytes, Arrow stream or Feather
frame including its prefix. Reject nested wrappers, trailing data, mismatched
sizes and decoded lengths over 512 MiB. IPC and Feather use their own native
per-buffer compression metadata. See [compressed transfers](transfers.md)
for reader compatibility and memory precautions.

For example, a worker using just a Redis command-line client can supply
two values to `Exchange`. Run these against a local test database.

```sh
redis-cli SET dstask:direct:v1:price 'dstask:1:json:4' EX 60
redis-cli SET dstask:direct:v1:units 'dstask:1:json:["list",[2,3]]' EX 60
```

Read them within a minute from Python.

```python
from dstask import Exchange, RedisBackend

data = Exchange(RedisBackend())
try:
    values = data.get_many(["price", "units"])
    assert values["price"] * sum(values["units"]) == 20
finally:
    data.clean_up()
```

### JSON values

Strings, null, booleans, finite numbers and string-keyed objects are JSON
primitives or objects. Decode object values recursively. Read integer tokens
with sufficient precision. A bare JSON array always means `[tag, payload]`.
List payloads contain recursively encoded elements. Here are complete JSON
bodies without their prefix.

| Value | JSON body |
| --- | --- |
| Record with a list | `{"name":"pen","counts":["list",[2,3]]}` |
| Nested bytes | `{"data":["bytes","AP8="]}` |
| Nonfinite float | `["float","nan"]`, `["float","inf"]`, `["float","-inf"]` |
| Tuple | `["tuple",[1,"hi"]]` |
| Exact decimal | `["decimal","1.200"]` |
| Date | `["date","2026-05-01"]` |
| Python datetime | `["datetime","2026-05-01T09:00:00+02:00"]` |
| pandas timestamp | `["timestamp","2026-05-01T09:00:00.123456789"]` or `["timestamp","NaT"]` |
| UUID | `["uuid","12345678-1234-5678-1234-567812345678"]` |

Use standard padded Base64 for the `bytes` tag. Python can still read old
top-level tagged bytes. The new raw bytes prefix avoids Base64 overhead.
The Node client supports the first three rows and native JSON scalars.
For other tags agree on a string or list representation with the producer.
Never silently discard unsupported type information.

### Tables

Python uses pandas metadata in the Arrow schema. A JavaScript consumer sees
an Arrow `Table`. Keep the metadata when forwarding a table, including
any explicit index columns. For data produced outside Python, choose
portable Arrow types. For the default stream, use modern Arrow IPC. Start with the four
`FF` continuation bytes and close the writer to emit the eight-byte
`FF FF FF FF 00 00 00 00` end marker. Both clients require these markers for streams.
Each table occupies its own key or message field. For data beyond your
configured cache or message size limit, send a durable object reference
and checksum instead.

### Queue messages

In Redis Streams each logical field carries its own complete encoded
payload. This allows a task to send two tables, a byte buffer and a few
scalars in one message. The [queue guide](queue.md) describes stream keys,
the audit schema, ownership and the shared Lua scripts.

[Cache API](api.md) · [Tests and benchmarks](development.md)
