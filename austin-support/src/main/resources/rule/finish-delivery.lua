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

if #KEYS ~= 1 then return redis.error_reply('ERR invalid key count') end
local v,ttl = readRecord(KEYS[1])
if #ARGV == 2 and ARGV[1] == 'MATCH' then
    local fingerprint = ARGV[2]
    if #fingerprint ~= 64 or not fingerprint:match('^[a-f0-9]+$') then
        return redis.error_reply('ERR invalid fingerprint')
    end
    if not v then return 'ABSENT' end
    if v[1] ~= fingerprint then return 'CONFLICT' end
    if v[2] == 'REJECTED' then return v[5] end
    return v[2]
end
if #ARGV == 0 then
    if not v then return {'ABSENT','','0',-2,0} end
    local t = redis.call('TIME')
    return {v[2],v[5],v[4],ttl,tonumber(t[1])*1000 + math.floor(tonumber(t[2])/1000)}
end
if #ARGV ~= 3 or not v or v[2] ~= 'PROCESSING' or v[1] ~= ARGV[1] or v[3] ~= ARGV[2]
    or (ARGV[3] ~= 'COMPLETED' and ARGV[3] ~= 'FAILED' and ARGV[3] ~= 'UNKNOWN') then
    return redis.error_reply('ERR invalid attempt or transition')
end
redis.call('HSET', KEYS[1], 'state', ARGV[3])
return 'OK'
