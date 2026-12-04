-- KEYS[1] 为账号冷却键，KEYS[2] 为同槽预约键，KEYS[3] 为同槽回执键。
-- ARGV 依次为候选预约 ID、单次许可 ID、预生成消息 ID、正文摘要、显示名、冷却毫秒、保留毫秒。
local cooldown = tonumber(ARGV[6])
local retention = tonumber(ARGV[7])
if #ARGV ~= 7 or not cooldown or cooldown < 1 or not retention or retention < 1 then
    return {'UNAVAILABLE'}
end

local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local old = redis.call('HMGET', KEYS[2], 'submissionId', 'contentHash', 'admittedAtMs', 'phase', 'messageId', 'roomSeq', 'sentAt')
if old[1] then
    if not old[2] or not tonumber(old[3]) or not old[5] then return {'UNAVAILABLE'} end
    if old[2] ~= ARGV[4] then return {'CONFLICT'} end
    if old[4] == 'ACCEPTED' then
        if not old[6] or not old[7] then return {'UNAVAILABLE'} end
        return {'ACCEPTED', old[1], old[3], old[5], old[6], old[7]}
    end
    if old[4] == 'PENDING' then return {'PENDING', old[1], old[3], old[5]} end
    return {'UNAVAILABLE'}
end

if redis.call('GET', KEYS[1]) then
    local expiresAt = redis.call('PEXPIRETIME', KEYS[1])
    if expiresAt < 0 then return {'UNAVAILABLE'} end
    if now < expiresAt then return {'RATE', tostring(expiresAt - now)} end
end

local expiry = now + retention
redis.call('SET', KEYS[1], ARGV[1], 'PXAT', now + cooldown)
redis.call('HSET', KEYS[2], 'submissionId', ARGV[1], 'leaseId', ARGV[2], 'messageId', ARGV[3],
    'contentHash', ARGV[4], 'senderName', ARGV[5], 'admittedAtMs', tostring(now), 'phase', 'PENDING')
redis.call('PEXPIREAT', KEYS[2], expiry)
redis.call('HSET', KEYS[3], 'submissionId', ARGV[1], 'messageId', ARGV[3], 'status', 'pending',
    'expiresAtMs', tostring(expiry))
redis.call('PEXPIREAT', KEYS[3], expiry)
return {'NEW', ARGV[1], tostring(now), ARGV[3], ARGV[5]}
