-- KEYS[1] 为预约键，KEYS[2] 为同槽回执键。
-- ARGV 依次为预约 ID、单次许可 ID、房间序号、受理时间。
local entry = redis.call('HMGET', KEYS[1], 'submissionId', 'leaseId')
if entry[1] ~= ARGV[1] or entry[2] ~= ARGV[2] then return 0 end
redis.call('HSET', KEYS[1], 'phase', 'ACCEPTED', 'roomSeq', ARGV[3], 'sentAt', ARGV[4])
if redis.call('EXISTS', KEYS[2]) == 1 then
    redis.call('HSET', KEYS[2], 'status', 'accepted', 'roomSeq', ARGV[3], 'sentAt', ARGV[4])
end
return 1
