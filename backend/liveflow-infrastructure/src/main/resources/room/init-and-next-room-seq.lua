-- KEYS[1] 为房间序号键，ARGV[1] 为基于 MySQL 水位计算的自愈基准值。
-- SET NX 保证并发初始化时不会覆盖已被其他实例递增的值。
local base = tonumber(ARGV[1])
if not base or base < 0 then
    return -1
end
redis.call('SET', KEYS[1], tostring(base), 'NX')
return redis.call('INCR', KEYS[1])
