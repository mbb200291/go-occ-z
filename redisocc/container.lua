-- Single primary. All keys for a namespace are reserved for this container.
local clock, ongoing, previous, gate, txn = unpack(KEYS)
local op, id = ARGV[1], ARGV[2]

local function tick()
    if tonumber(redis.call('GET', clock) or '0') >= 9007199254740991 then
        error('OCC sorted-set clock exhausted')
    end
    redis.call('INCR', clock)
    return redis.call('GET', clock)
end

if op == 'begin' then
    if redis.call('EXISTS', txn) == 1 then return redis.error_reply('duplicate OCC attempt') end
    local owner = redis.call('GET', gate)
    if owner and owner ~= id then return {'wait'} end
    if ARGV[3] == 'exclusive' then
        redis.call('SET', gate, id)
        if redis.call('ZCARD', ongoing) > 0 then return {'wait'} end
    end
    local t = tick()
    redis.call('HSET', txn, 'readTime', t)
    redis.call('ZADD', ongoing, t, id)
    return {t}
end

local function release()
    redis.call('ZREM', ongoing, id)
    if redis.call('GET', gate) == id then redis.call('DEL', gate) end
end

if op == 'discard' then
    redis.call('SREM', previous, id)
    redis.call('DEL', txn)
    release()
    return {'ok'}
end

local read = redis.call('HGET', txn, 'readTime')
if not read or not redis.call('ZSCORE', ongoing, id) then
    return redis.error_reply('missing active OCC transaction')
end
if op == 'finish' then
    local t = tick()
    redis.call('HSET', txn, 'writeTime', t)
    release()
    if redis.call('SISMEMBER', previous, id) == 0 then redis.call('DEL', txn) end
    return {t}
end
if op ~= 'register' or redis.call('HEXISTS', txn, 'validateTime') == 1 then
    return redis.error_reply('invalid OCC phase')
end

local function targetSet(encoded)
    local set = {}
    for _, target in ipairs(cjson.decode(encoded)) do
        set[target] = true
    end
    return set
end

local reads = targetSet(ARGV[4])
local writes = targetSet(ARGV[5])
local t = tick()
local oldest = tonumber(redis.call('ZRANGE', ongoing, 0, 0, 'WITHSCORES')[2])
local readTime = tonumber(read)

-- Validation and publication share a script, so every member is an earlier writer.
for _, prior in ipairs(redis.call('SMEMBERS', previous)) do
    local key = ARGV[3] .. prior
    local data = redis.call('HMGET', key, 'writeTime', 'writeSet')
    if not data[2] then return redis.error_reply('missing OCC writer record') end
    local finished = data[1] and tonumber(data[1])
    if finished and finished < oldest then
        redis.call('SREM', previous, prior)
        redis.call('DEL', key)
    elseif not finished or finished >= readTime then
        local targets = cjson.decode(data[2])
        if #targets == 0 then return redis.error_reply('empty OCC writer record') end
        for _, target in ipairs(targets) do
            -- Only unfinished writers also block blind writes.
            if reads[target] or (not finished and writes[target]) then
                return {t, 'conflict'}
            end
        end
    end
end

redis.call('HSET', txn, 'validateTime', t, 'writeSet', ARGV[5])
if ARGV[5] ~= '[]' then redis.call('SADD', previous, id) end
return {t, 'pass'}
