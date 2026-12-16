"""At-least-once delivery of named values via Redis Streams."""

from collections.abc import Mapping
from dataclasses import dataclass
from importlib.resources import files
from types import MappingProxyType
from typing import Any
from urllib.parse import unquote

from redis.exceptions import ResponseError

from .backend import RedisBackend
from .xcom import _component

_LUA = files("dstask.lua")
_SEND = _LUA.joinpath("send.lua").read_text(encoding="utf-8")
_ACK = _LUA.joinpath("ack.lua").read_text(encoding="utf-8")


@dataclass(frozen=True)
class Message:
    """One pending delivery. Pass it to RedisQueue.ack after processing succeeds."""

    id: str
    queue: str
    group: str
    consumer: str
    workflow_id: str | None
    data: Mapping[str, Any]


class RedisQueue:
    """One consumer group on a named queue. The caller owns the Redis backend."""

    def __init__(self, backend: RedisBackend, name: str, *, group: str = "workers"):
        if not isinstance(backend, RedisBackend):
            raise TypeError("RedisQueue requires a synchronous RedisBackend")
        if backend.redis.get_encoder().decode_responses:
            raise ValueError("RedisQueue needs binary Redis responses")
        prefix = "dstask:v1:queue:{" + _component(name) + "}"
        _component(group)
        self.stream = prefix + ":messages"
        self.audit_stream = prefix + ":audit"
        self.name = name
        self.group = group
        self.backend = backend
        self._redis = backend.redis
        self._group_ready = False

    def send(self, data: Mapping[str, Any], *, workflow_id: str | None = None) -> str:
        """Publish one message and return the Redis stream entry ID."""
        if not isinstance(data, Mapping) or not data:
            raise ValueError("Pass a non-empty mapping of named values")
        if workflow_id is not None:
            _component(workflow_id)
        fields = []
        for name, value in data.items():
            fields.extend(("data:" + _component(name), self.backend.to_bytes(value)))
        return self._redis.eval(
            _SEND,
            2,
            self.stream,
            self.audit_stream,
            self.group,
            workflow_id or "",
            *fields,
        ).decode()

    def _ensure_group(self):
        if self._group_ready:
            return
        try:
            self._redis.xgroup_create(self.stream, self.group, id="0-0", mkstream=True)
        except ResponseError as exc:
            if not str(exc).startswith("BUSYGROUP"):
                raise
        self._group_ready = True

    def receive(self, consumer: str, *, block_ms: int | None = None) -> Message | None:
        """Read one new job. Return immediately unless given a positive timeout."""
        _component(consumer)
        if block_ms is not None and (type(block_ms) is not int or block_ms <= 0):
            raise ValueError("block_ms must be a positive integer or None")
        self._ensure_group()
        result = self._redis.xreadgroup(
            self.group, consumer, {self.stream: ">"}, count=1, block=block_ms
        )
        if not result:
            return None
        # redis-py supports RESP2 lists and two RESP3 dictionary layouts.
        if isinstance(result, dict):
            entries = next(iter(result.values()))
            if isinstance(entries[0], list):
                entries = entries[0]
        else:
            entries = result[0][1]
        return self._deliver("received", consumer, *entries[0])

    def reclaim(self, consumer: str, *, min_idle_ms: int) -> Message | None:
        """Transfer one idle pending entry to this consumer using XAUTOCLAIM."""
        _component(consumer)
        if type(min_idle_ms) is not int or min_idle_ms < 0:
            raise ValueError("min_idle_ms must be a nonnegative integer")
        self._ensure_group()
        cursor = b"0-0"
        while True:
            cursor, entries, *_ = self._redis.xautoclaim(
                self.stream, self.group, consumer, min_idle_ms, start_id=cursor, count=1
            )
            if entries:
                return self._deliver("reclaimed", consumer, *entries[0])
            # Redis scans up to COUNT * 10 entries per call, even on an empty page.
            if cursor == b"0-0":
                return None

    def _deliver(self, event, consumer, raw_id, fields):
        message_id = raw_id.decode()
        workflow = fields.pop(b"workflow_id", b"").decode()
        self._redis.xadd(
            self.audit_stream,
            {
                "event": event,
                "message_id": message_id,
                "workflow_id": workflow,
                "group": self.group,
                "consumer": consumer,
                "field_count": len(fields),
            },
        )
        if not fields:
            raise ValueError(f"Message {message_id} has no data")
        data = {}
        for field, value in fields.items():
            key = unquote(field.removeprefix(b"data:"), errors="strict")
            if field != b"data:" + _component(key).encode():
                raise ValueError(f"Invalid field in message {message_id}")
            data[key] = self.backend.from_bytes(value)
        return Message(
            message_id,
            self.name,
            self.group,
            consumer,
            workflow or None,
            MappingProxyType(data),
        )

    def ack(self, message: Message) -> bool:
        """Acknowledge a delivery only while its consumer still owns the entry."""
        if message.queue != self.name or message.group != self.group:
            raise ValueError("Message belongs to a different queue or group")
        return bool(
            self._redis.eval(
                _ACK,
                2,
                self.stream,
                self.audit_stream,
                self.group,
                message.consumer,
                message.id,
                message.workflow_id or "",
                len(message.data),
            )
        )

    def audit(self, *, start: str = "-", count: int = 100) -> list[dict]:
        """Read audit events in order. Pass '(' + event_id for the next page."""
        if type(count) is not int or count <= 0:
            raise ValueError("count must be a positive integer")
        events = []
        for raw_id, fields in self._redis.xrange(
            self.audit_stream, min=start, count=count
        ):
            event_id = raw_id.decode()
            event = {name.decode(): value.decode() for name, value in fields.items()}
            event.update(
                event_id=event_id,
                time_ms=int(event_id.split("-", 1)[0]),
                field_count=int(event["field_count"]),
            )
            events.append(event)
        return events
