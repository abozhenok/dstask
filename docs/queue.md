# Send work through Redis

Use a queue when every submission matters. Two sends create two messages, even if
they use the same field names. Workers in a group divide the work. A second group
can process the same stream independently.

Use Redis 6.2 or later and a synchronous `RedisBackend` with binary responses.
Install the [frames extra](api.md#values-and-extensions) on both sides for pandas.

## Send and receive

Run this example against a local Redis server. Use the same Redis database,
queue name and group when splitting it across processes.

```python
from dstask import RedisBackend, RedisQueue

backend = RedisBackend(url="redis://localhost:6379/0")
orders = RedisQueue(backend, "orders", group="billing")

try:
    # Producer
    job_id = orders.send({"units": 4, "price": 5}, workflow_id="sale-42")

    # Worker
    job = orders.receive("worker-1", block_ms=1000)
    if job is not None:
        print(job.workflow_id, job.data["units"] * job.data["price"])
        if not orders.ack(job):
            print("Delivery already acknowledged or reassigned", job.id)

    events = orders.audit(count=10)
    print(events)
finally:
    backend.teardown()
```

`send` accepts a nonempty mapping of named values. For a DataFrame, pass
`orders.send({"items": frame, "tax_rate": 0.05})`. Each value uses the
backend's codec. The optional workflow ID is correlation metadata. It does
not partition delivery. The default group is `workers`.

## Handle retries

- `receive(consumer)` returns one new `Message`, or `None` immediately.
  Pass a positive `block_ms` to wait for a new message. Allow extra time
  for scheduling and network latency in the client's socket timeout.
  Groups start at the beginning of the retained stream on first use.
- Give each live worker a **unique consumer name**. Commit the result before
  calling `ack(job)`. On failure, leave the job pending. An acknowledgment
  returns `False` on a repeat or after ownership passes to another consumer.
  Names identify owners, so avoid reusing a name while its previous process
  could still finish.
- Periodically call `orders.reclaim("worker-2", min_idle_ms=60000)` to take
  one unacknowledged job idle for at least a minute. Process and acknowledge
  it as usual. `None` means no eligible job was found. Set the threshold
  above normal processing time. Zero allows immediate takeover of active work.
  [XAUTOCLAIM](https://redis.io/docs/latest/commands/xautoclaim/) may scan
  the entire pending list to find a match.
- Expect **at-least-once processing**. A worker can crash after completing an
  operation but before acknowledging. Deduplicate effects using the queue,
  group and message ID, or an application ID that also survives producer
  retries. A send retried after a lost response can create a second message.
  Invalid payloads remain pending. Inspect the stream and repair the reader
  or quarantine the job before retrying. There is no automatic retry limit.

## Inspect the audit trail

`orders.audit(count=100)` reads the oldest retained events across all groups.
For the next page, call `orders.audit(start="(" + events[-1]["event_id"])`
after a nonempty page. Each event includes its Redis stream ID, timestamp
in milliseconds from that ID, message ID, workflow ID, group, consumer,
field count and action (`sent`, `received`, `reclaimed`, `acknowledged`).
Absent workflow and consumer values are empty strings. A send records the
producer's configured group, while delivery events identify the consuming
group. Payloads stay out of the audit stream. Keep identifiers free of secrets.

Sending and acknowledging each run in one [Redis script](https://redis.io/docs/latest/develop/programmability/eval-intro/)
with the corresponding audit append. Other clients cannot interleave
commands during the script. Redis does not roll back writes on a subsequent
command error. Give the client permission to run the scripts and their
commands. Receipt and reclaim append an audit event *after* Redis assigns
ownership and *before* decoding. A disconnect in between can leave pending
work without an event. A receipt records delivery, even if decoding fails.
Use [XPENDING](https://redis.io/docs/latest/commands/xpending/) to reconcile
outstanding work.

## Retention and interoperability

The queue appends to both streams. Acknowledging removes the pending record
for one group and leaves the message intact. Backend TTL settings do not
expire stream entries. Configure Redis persistence, replication and memory
limits for the durability you need. Monitor stream sizes and trim only
after all relevant groups have processed the affected entries. Trimming
pending messages or evicting a stream can lose work. Archive audit events
separately if you need long-term history or tamper resistance.

The keys are `dstask:v1:queue:{NAME}:messages` and
`dstask:v1:queue:{NAME}:audit`, available as `orders.stream` and
`orders.audit_stream`. Keep the braces and encode `NAME` and each field
name with UTF-8 percent escaping, equivalent to `urllib.parse.quote(name, safe="")`.
Each message has optional UTF-8 `workflow_id` and one binary
`data:<escaped field name>` entry per backend-encoded value. The stream
entry ID is the message ID. Other clients can reuse
[send.lua](../dstask/lua/send.lua) and [ack.lua](../dstask/lua/ack.lua)
with the documented key and argument order.

[Guides](README.md) · [Cache values](api.md)
