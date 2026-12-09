-- KEYS[1]：账号的当前会话 Hash。
-- ARGV[1..2]：期望删除的会话 ID 和凭证摘要。
-- 返回 1 表示删除成功，0 表示会话不存在或字段不匹配。

-- 检查和删除在同一脚本内执行，防止旧会话退出时删除新会话。
if redis.call('HGET', KEYS[1], 'sessionId') ~= ARGV[1] then return 0 end
if redis.call('HGET', KEYS[1], 'credentialHash') ~= ARGV[2] then return 0 end
return redis.call('DEL', KEYS[1])
