-- 登录成功后替换账号的当前会话。
-- KEYS[1]：会话 Key
-- ARGV[1]：会话 ID
-- ARGV[2]：凭证摘要
-- ARGV[3]：过期时间戳，单位为毫秒
-- ARGV[4]：CSRF Token
--
-- 返回 1 表示替换成功，0 表示会话已过期。

local key = KEYS[1]
local sessionId = ARGV[1]
local credentialHash = ARGV[2]
local expiresAtMillis = tonumber(ARGV[3])
local csrfToken = ARGV[4]

-- 获取 Redis 当前时间，并将秒和微秒统一转换为毫秒。
local currentTime = redis.call('TIME')
local seconds = tonumber(currentTime[1])
local microseconds = tonumber(currentTime[2])
local currentMillis = seconds * 1000 + math.floor(microseconds / 1000)

-- 避免已过期的会话覆盖当前有效会话。
if not expiresAtMillis or expiresAtMillis <= currentMillis then
    return 0
end

-- 保存当前会话信息。
redis.call('HSET', key,
    'sessionId', sessionId,
    'credentialHash', credentialHash,
    'expiresAtMs', ARGV[3],
    'csrfToken', csrfToken
)

-- 设置会话的绝对过期时间。
return redis.call('PEXPIREAT', key, ARGV[3])
