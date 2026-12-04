-- KEYS[1] 为账号冷却键，KEYS[2] 为同槽预约键，KEYS[3] 为同槽回执键。
-- ARGV 依次为预约 ID、单次许可 ID。仅在预约仍为 PENDING 且归属匹配时回滚。
local entry = redis.call('HMGET', KEYS[2], 'submissionId', 'leaseId', 'phase')
if entry[1] ~= ARGV[1] or entry[2] ~= ARGV[2] or entry[3] ~= 'PENDING' then
    return 0
end
redis.call('DEL', KEYS[2], KEYS[3])
if redis.call('GET', KEYS[1]) == ARGV[1] then
    redis.call('DEL', KEYS[1])
end
return 1
