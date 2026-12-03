-- 一次写入当前会话及绝对到期。该账号最后提交的会话生效。
local key = KEYS[1]
redis.call('HSET', key, 'sessionId', ARGV[1], 'credentialHash', ARGV[2], 'expiresAtMs', ARGV[3], 'csrfToken', ARGV[4])
return redis.call('PEXPIREAT', key, ARGV[3])
