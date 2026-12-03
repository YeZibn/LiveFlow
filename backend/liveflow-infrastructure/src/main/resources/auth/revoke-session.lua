-- 只有目标和摘要仍属于当前会话时才能删除。
local key = KEYS[1]
if redis.call('HGET', key, 'sessionId') ~= ARGV[1] then return 0 end
if redis.call('HGET', key, 'credentialHash') ~= ARGV[2] then return 0 end
return redis.call('DEL', key)
