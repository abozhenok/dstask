-- KEYS: message stream, audit stream
-- ARGV: group, workflow ID or "", then one or more encoded field/value pairs
if #ARGV < 4 or #ARGV % 2 ~= 0 then
    return redis.error_reply("Expected one or more field/value pairs")
end
-- Redis scripts isolate operations but do not roll back on command errors.
local kind = redis.call("TYPE", KEYS[2]).ok
if kind ~= "none" and kind ~= "stream" then
    return redis.error_reply("WRONGTYPE Expected an audit stream")
end
local id
if ARGV[2] == "" then
    id = redis.call("XADD", KEYS[1], "*", unpack(ARGV, 3))
else
    id = redis.call("XADD", KEYS[1], "*", "workflow_id", ARGV[2], unpack(ARGV, 3))
end
redis.call("XADD", KEYS[2], "*", "event", "sent", "message_id", id,
    "workflow_id", ARGV[2], "group", ARGV[1], "consumer", "",
    "field_count", (#ARGV - 2) / 2)
return id
