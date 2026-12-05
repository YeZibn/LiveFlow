-- 只更新当前提交的待确认回执。HSET 保留现有 TTL，且整个检查与更新不可分割。
local entry = redis.call('HMGET', KEYS[1], 'submissionId', 'messageId', 'status')
if entry[1] ~= ARGV[1] or entry[2] ~= ARGV[2] or entry[3] ~= 'pending' then return 0 end
redis.call('HSET', KEYS[1], 'status', 'accepted', 'roomSeq', ARGV[3], 'sentAt', ARGV[4])
return 1
