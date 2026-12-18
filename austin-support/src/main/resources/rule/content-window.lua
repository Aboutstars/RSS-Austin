-- W, N, member [, D, startMs, endMs] [, test-only nowMs].
local function valid(value, maximum)
    if not value:match('^%d+$') or (#value > 1 and value:sub(1, 1) == '0') then
        return false
    end
    return #value < #maximum or (#value == #maximum and value <= maximum)
end

local function token(s)
    return #s == 36 and s:match('^[a-f0-9]+%-[a-f0-9]+%-4[a-f0-9]+%-[89ab][a-f0-9]+%-[a-f0-9]+$')
        and s:sub(9,9)=='-' and s:sub(14,14)=='-' and s:sub(19,19)=='-' and s:sub(24,24)=='-'
end

local function readRecord(k)
    if redis.call('EXISTS', k) == 0 then return nil end
    local ttl = redis.call('PTTL', k)
    if ttl <= 0 or redis.call('HLEN', k) ~= 5 then error('invalid delivery record') end
    local v = redis.call('HMGET', k, 'fingerprint', 'state', 'owner', 'createdMs', 'reason')
    local f,s,o,t,r = unpack(v)
    if not f or not s or not o or not t or not r or #f ~= 64 or not f:match('^[a-f0-9]+$')
        or not t:match('^%d+$') or (#t > 1 and t:sub(1,1)=='0') or #t > 16
        or (#t == 16 and t > '9007199254740991') then error('invalid delivery fields') end
    if s == 'REJECTED' then
        if o ~= '' or (r ~= 'LIMITED' and r ~= 'DAILY_LIMITED') then error('invalid rejection') end
    elseif (s ~= 'PROCESSING' and s ~= 'COMPLETED' and s ~= 'FAILED' and s ~= 'UNKNOWN')
        or not token(o) or r ~= '' then error('invalid delivery state') end
    return v,ttl
end

-- Third key adds fingerprint, owner, retention before optional test time.
local delivery = #KEYS == 3
local dual = #KEYS == 2 or delivery
local argc = delivery and 9 or (dual and 6 or 3)
local controlled = #ARGV == argc + 1
if (#KEYS ~= 1 and not dual) or KEYS[1] == '' or (#ARGV ~= argc and not controlled)
    or not valid(ARGV[1], '2147483647') or ARGV[1] == '0'
    or not valid(ARGV[2], '2147483647') or ARGV[2] == '0'
    or ARGV[3] == '' or (controlled and not valid(ARGV[#ARGV], '9007199254740991')) then
    return redis.error_reply('ERR invalid content window arguments')
end

if dual and (KEYS[2] == '' or KEYS[1] == KEYS[2]
    or not valid(ARGV[4], '2147483647') or ARGV[4] == '0'
    or not valid(ARGV[5], '9007199254740991') or not valid(ARGV[6], '9007199254740991')
    or tonumber(ARGV[5]) >= tonumber(ARGV[6])) then
    return redis.error_reply('ERR invalid day arguments')
end
if delivery then
    if KEYS[3] == '' or KEYS[3] == KEYS[1] or KEYS[3] == KEYS[2]
        or #ARGV[7] ~= 64 or not ARGV[7]:match('^[a-f0-9]+$') or not token(ARGV[8])
        or not valid(ARGV[9], '2147483647') or tonumber(ARGV[9]) <= tonumber(ARGV[1]) then
        return redis.error_reply('ERR invalid attempt')
    end
    local v = readRecord(KEYS[3])
    if v then
        if v[1] ~= ARGV[7] then return 'CONFLICT' end
        if v[2] == 'REJECTED' then return v[5] end
        return v[2]
    end
end
local now
if controlled then
    now = tonumber(ARGV[#ARGV])
else
    redis.replicate_commands()
    local t = redis.call('TIME')
    now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
    if now < 0 or now > 9007199254740991 then
        return redis.error_reply('ERR clock out of range')
    end
end

local key = KEYS[1]
local used
if dual then
    if now < tonumber(ARGV[5]) or now >= tonumber(ARGV[6]) then
        return redis.error_reply('ERR business day mismatch')
    end
    -- GET and ZREVRANGE reject incompatible types before the first mutation.
    local raw = redis.call('GET', KEYS[2]) or '0'
    if not valid(raw, '2147483647') then return redis.error_reply('ERR invalid daily counter') end
    used = tonumber(raw)
end
local last = redis.call('ZREVRANGE', key, 0, 0, 'WITHSCORES')
if #last > 0 and tonumber(last[2]) > now then
    return redis.error_reply('ERR future content score')
end

-- The left endpoint is excluded. Rejects never move the expiry.
redis.call('ZREMRANGEBYSCORE', key, '-inf', string.format('%.0f', now - tonumber(ARGV[1])))
if redis.call('ZSCORE', key, ARGV[3]) then
    return delivery and 'ORPHAN_DUPLICATE' or 'DUPLICATE'
end
local reason = ''
if redis.call('ZCARD', key) >= tonumber(ARGV[2]) then reason = 'LIMITED'
elseif dual and used >= tonumber(ARGV[4]) then reason = 'DAILY_LIMITED' end
if delivery then
    redis.call('HMSET', KEYS[3], 'fingerprint', ARGV[7], 'state', reason == '' and 'PROCESSING' or 'REJECTED',
        'owner', reason == '' and ARGV[8] or '', 'createdMs', string.format('%.0f', now), 'reason', reason)
    redis.call('PEXPIRE', KEYS[3], ARGV[9])
end
if reason ~= '' then return reason end
redis.call('ZADD', key, string.format('%.0f', now), ARGV[3])
redis.call('PEXPIRE', key, ARGV[1])
if dual then
    redis.call('INCR', KEYS[2])
    if controlled then
        redis.call('PEXPIRE', KEYS[2], string.format('%.0f', tonumber(ARGV[6]) - now))
    else
        redis.call('PEXPIREAT', KEYS[2], ARGV[6])
    end
end
return delivery and 'NEW_GRANTED' or 'ALLOW'
