-- KEYS[1]：账号的当前会话 Hash。
-- ARGV[1..4]：会话 ID、凭证摘要、绝对截止时间（毫秒）、CSRF Token。
-- 返回 1 表示写入并设置过期时间，0 表示截止时间无效或已到期。

-- 使用 Redis 当前时间判断截止时间，避免已到期会话覆盖并删除现有会话。
local now = redis.call('TIME')
local nowMillis = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
local expiresAt = tonumber(ARGV[3])
if not expiresAt or expiresAt <= nowMillis then
    return 0
end

-- 脚本执行期间其他命令不会插入，字段替换与设置过期时间一起完成。
redis.call('HSET', KEYS[1], 'sessionId', ARGV[1], 'credentialHash', ARGV[2],
        'expiresAtMs', ARGV[3], 'csrfToken', ARGV[4])
return redis.call('PEXPIREAT', KEYS[1], ARGV[3])
