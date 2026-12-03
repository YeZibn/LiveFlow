-- 只消费通过请求校验后仍然有效的原预会话。
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('DEL', KEYS[1])
