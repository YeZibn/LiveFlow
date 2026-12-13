-- 登录账号固定窗口限流。
-- KEYS[1]：账号限流 Key
-- ARGV[1]：窗口时长，单位为秒
-- ARGV[2]：窗口内允许的最大登录次数
--
-- 返回 0 表示允许登录，正数表示需要等待的毫秒数，
-- 返回 -1 表示 Redis 中的计数状态异常。

local key = KEYS[1]
local windowSeconds = tonumber(ARGV[1])
local maxAttempts = tonumber(ARGV[2])

-- 首次登录，创建计数并设置窗口过期时间。
local count = redis.call('GET', key)

if not count then
    redis.call('SET', key, 1, 'EX', windowSeconds)
    return 0
end

-- 检查已有计数及过期时间是否正常。
count = tonumber(count)
local remainingMillis = redis.call('PTTL', key)

if not count or count < 1 or remainingMillis < 0 then
    return -1
end

-- 已达到登录次数上限，返回剩余等待时间。
-- 至少返回 1 毫秒，避免与允许登录的返回值 0 混淆。
if count >= maxAttempts then
    return math.max(remainingMillis, 1)
end

-- 占用一次登录额度，不刷新窗口过期时间。
redis.call('INCR', key)
return 0
