-- 登录账号固定窗口限流：在一个脚本中检查计数、占用额度并设置过期时间。
-- Redis 执行脚本期间不会穿插执行其他客户端命令，多实例共享同一计数。
--
-- 输入：
--   KEYS[1]：账号限流 Key，例如 liveflow:auth:login-limit:account:Alice_01
--   ARGV[1]：固定窗口时长，单位为秒，由 Java 传入正整数
--   ARGV[2]：窗口内最多允许的尝试次数，由 Java 传入正整数
--
-- 返回：
--   0    ：本次请求已获得额度，计数已创建或增加
--   正数 ：账号已超限，返回距离 Key 过期的剩余毫秒数
--   -1   ：输入参数或已有计数状态无效，调用方应按存储故障处理
--
-- 窗口从首次获得额度时开始；后续 INCR 不刷新 TTL。
-- 此脚本不检查密码是否正确，成功和失败的登录都会占用额度。

-- Redis 脚本的 ARGV 元素是字符串，先转换成 Lua 数字。
-- Java 服务启动时已检查配置为正数；这里再次检查，防止异常输入直接写入。
local window = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
if not window or window < 1 or not limit or limit < 1 then return -1 end

-- 根据账号 Key 查询当前窗口计数；Redis GET 未找到 Key 时，Lua 中为 false。
local raw = redis.call('GET', KEYS[1])
if not raw then
    -- 当前没有窗口：首次请求计数为 1，并从现在开始设置窗口有效期。
    -- 值与 TTL 由同一条 SET 命令设置，避免只创建计数却没有设置过期时间。
    redis.call('SET', KEYS[1], 1, 'EX', window)
    return 0
end

-- 只接受由数字组成的已有计数，拒绝非数字或其他格式的数据。
-- 如果存储内容损坏，不能猜测额度状态，因此返回 -1 而不是直接放行。
if not string.match(raw, '^%d+$') then return -1 end
local count = tonumber(raw)

-- PTTL 返回 Key 的剩余时间，单位为毫秒；-1 表示没有过期时间，
-- -2 表示 Key 不存在。负值在这里均视为存储状态异常。
local ttl = redis.call('PTTL', KEYS[1])
if not count or count < 1 or ttl < 0 then return -1 end

-- 计数已经达到上限：拒绝本次请求，不再增加计数。
-- 接近过期时 PTTL 可能为 0，返回至少 1 毫秒，避免与“允许”的返回值 0 混淆。
if count >= limit then return math.max(ttl, 1) end

-- 当前窗口还有额度：原子增加一次计数，保留原来的 TTL，不延长窗口。
redis.call('INCR', KEYS[1])
return 0
