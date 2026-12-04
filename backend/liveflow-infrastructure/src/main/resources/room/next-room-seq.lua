-- KEYS[1] 为房间序号键。键存在时直接递增，缺失时返回 -1 交由应用层从 MySQL 水位自愈。
if redis.call('EXISTS', KEYS[1]) == 0 then
    return -1
end
return redis.call('INCR', KEYS[1])
