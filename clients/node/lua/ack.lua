-- KEYS: message stream, audit stream
-- ARGV: group, consumer, message ID, workflow ID or "", field count
if #ARGV ~= 5 then
    return redis.error_reply("Expected group, consumer, id, workflow and field count")
end
-- XACK alone does not check ownership. A stale worker must not ack a new owner's job.
local pending = redis.call("XPENDING", KEYS[1], ARGV[1], ARGV[3], ARGV[3], 1)
if #pending == 0 or pending[1][2] ~= ARGV[2] then
    return 0
end
local kind = redis.call("TYPE", KEYS[2]).ok
if kind ~= "none" and kind ~= "stream" then
    return redis.error_reply("WRONGTYPE Expected an audit stream")
end
local acknowledged = redis.call("XACK", KEYS[1], ARGV[1], ARGV[3])
if acknowledged == 1 then
    redis.call("XADD", KEYS[2], "*", "event", "acknowledged", "message_id", ARGV[3],
        "workflow_id", ARGV[4], "group", ARGV[1], "consumer", ARGV[2],
        "field_count", ARGV[5])
end
return acknowledged
