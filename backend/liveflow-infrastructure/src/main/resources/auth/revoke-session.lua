-- 退出登录时删除当前会话。
-- KEYS[1]：会话 Key
-- ARGV[1]：请求携带的会话 ID
-- ARGV[2]：请求对应的凭证摘要
--
-- 返回 1 表示删除成功，0 表示会话不存在或不匹配。

local key = KEYS[1]
local sessionId = ARGV[1]
local credentialHash = ARGV[2]

-- 获取 Redis 中当前会话的信息。
local currentSession = redis.call('HMGET', key,
    'sessionId',
    'credentialHash'
)

local currentSessionId = currentSession[1]
local currentCredentialHash = currentSession[2]

-- 旧会话不能删除后来登录产生的新会话。
if currentSessionId ~= sessionId then
    return 0
end

-- 确认凭证摘要与当前会话一致。
if currentCredentialHash ~= credentialHash then
    return 0
end

-- 会话匹配，执行删除。
return redis.call('DEL', key)
