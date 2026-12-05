-- 键缺失或不可用时不发号。全程使用十进制字符串比较，避免 Lua 浮点数舍入长整数。
local current = redis.pcall('GET', KEYS[1])
local maximum = ARGV[1]
if type(current) ~= 'string' or (current ~= '0' and not current:match('^[1-9]%d*$')) then
    return false
end
if #current > #maximum or (#current == #maximum and current >= maximum) then
    return false
end
redis.call('INCR', KEYS[1])
return redis.call('GET', KEYS[1])
