-- 同时登记预会话和绝对到期，避免创建不带期限的记录。
if redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PXAT', ARGV[2]) then return 1 end
return 0
