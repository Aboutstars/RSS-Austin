-- Both modes use a single snapshot. Only a NEW result can change either key.
local function now_ms()
    local t = redis.call('TIME')
    return tonumber(t[1])*1000 + math.floor(tonumber(t[2])/1000)
end
local function integer(n)
    return type(n) == 'number' and n == math.floor(n) and n >= 1 and n <= 9007198649940991
end
local function text_int(n) return string.format('%.0f',n) end
local retention = 604800000
local index, details = KEYS[1], KEYS[2]
local mode, message = ARGV[1], ARGV[2]
local controlled = (mode == 'READ' and #ARGV == 3) or (mode == 'WRITE' and #ARGV == 4)
if #KEYS ~= 2 or index == details or not message or message == ''
    or (mode ~= 'READ' and mode ~= 'WRITE')
    or (#ARGV ~= (mode == 'READ' and 2 or 3) and not controlled) then
    return redis.error_reply('ERR invalid timeline protocol')
end
if mode == 'WRITE' then redis.replicate_commands() end
local clock = now_ms()
local now = controlled and tonumber(ARGV[#ARGV]) or clock
if not integer(now) then return redis.error_reply('ERR invalid timeline time') end

local status = {
    API = {ACCEPTED=true, REJECTED=true, UNKNOWN=true, TIMEOUT=true},
    CONSUMED = {OBSERVED=true},
    RULE = {ALLOWED=true, LIMITED=true, DAILY_LIMITED=true, COMPLETED_REPLAY=true, PROCESSING=true,
        FAILED=true, UNKNOWN=true, CONFLICT=true, ORPHAN_DUPLICATE=true, ERROR=true, RECIPIENT_NOT_ALLOWED=true},
    CHANNEL = {STARTED=true, MOCK_ACCEPTED=true, SMTP_ACCEPTED=true, FEISHU_ACCEPTED=true, FEISHU_RATE_LIMITED=true, FAILED=true, UNKNOWN=true},
    WRITEBACK = {COMPLETED=true, FAILED=true, UNKNOWN=true, ERROR=true}
}
local function decode(value)
    local v = cjson.decode(value)
    local count = 0
    for _ in pairs(v) do count = count + 1 end
    if count ~= 9 or v.version ~= 1 or v.messageId ~= message
        or type(v.eventId) ~= 'string' or #v.eventId ~= 36
        or type(v.attemptId) ~= 'string' or #v.attemptId ~= 36
        or (v.attemptKind ~= 'API' and v.attemptKind ~= 'CONSUME')
        or ((v.attemptKind == 'API') ~= (v.stage == 'API')) or not status[v.stage]
        or not status[v.stage][v.status] or not integer(v.occurredAtMs)
        or not integer(v.sequence) or v.sequence > 2147483647 then error('invalid timeline event') end
    return v
end
local function expires_at(key, expected)
    local before = now_ms()
    local ttl = redis.call('PTTL',key)
    local after = now_ms()
    return ttl > 0 and before+ttl-1 <= expected and expected <= after+ttl+1
end
local a,b = redis.call('TYPE',index).ok, redis.call('TYPE',details).ok
if not ((a == 'none' and b == 'none') or (a == 'zset' and b == 'hash')) then
    return redis.error_reply('ERR inconsistent timeline keys')
end
local count = redis.call('ZCARD',index)
if count > 512 or count ~= redis.call('HLEN',details) then
    return redis.error_reply('ERR inconsistent timeline size')
end
local members = redis.call('ZRANGE',index,0,-1,'WITHSCORES')
local values, expired, visible = {}, {}, {}
local latest
for i=1,#members,2 do
    local id, score = members[i], tonumber(members[i+1])
    local value = redis.call('HGET',details,id)
    if not value then return redis.error_reply('ERR missing event detail') end
    local event = decode(value)
    if id ~= event.eventId or score ~= event.occurredAtMs then
        return redis.error_reply('ERR inconsistent event detail')
    end
    latest = score
    values[id] = value
    if score+retention <= now then expired[#expired+1] = id
    else visible[#visible+1] = value end
end
if latest and (not expires_at(index,latest+retention) or not expires_at(details,latest+retention)) then
    return redis.error_reply('ERR inconsistent timeline expiry')
end
if mode == 'READ' then return visible end
local incoming = decode(ARGV[3])
if incoming.occurredAtMs > now + 30000 then return redis.error_reply('ERR future event') end
local prior = values[incoming.eventId]
if prior and prior ~= ARGV[3] then return redis.error_reply('ERR conflicting event') end
if incoming.occurredAtMs+retention <= now then return 'EXPIRED' end
if prior then return 'DUPLICATE' end
if #visible >= 512 then return redis.error_reply('ERR timeline full') end
for _,id in ipairs(expired) do
    redis.call('ZREM',index,id)
    redis.call('HDEL',details,id)
end
redis.call('ZADD',index,text_int(incoming.occurredAtMs),incoming.eventId)
redis.call('HSET',details,incoming.eventId,ARGV[3])
local deadline = text_int(math.max(latest or 0,incoming.occurredAtMs)+retention)
redis.call('PEXPIREAT',index,deadline)
redis.call('PEXPIREAT',details,deadline)
return 'NEW'
