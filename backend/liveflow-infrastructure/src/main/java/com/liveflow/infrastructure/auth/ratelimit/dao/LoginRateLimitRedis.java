package com.liveflow.infrastructure.auth.ratelimit.dao;

import java.util.List;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Repository;

/** 执行登录限流 Lua；Key 组装及结果解释由仓储负责。 */
@Repository
@Profile("redis")
public class LoginRateLimitRedis {
    /** 复用加载后的脚本及返回值类型。 */
    private static final DefaultRedisScript<Long> SCRIPT = createScript();
    /** 访问 Redis 的客户端。 */
    private final StringRedisTemplate stringRedisTemplate;

    /** @param stringRedisTemplate 字符串 Redis 客户端 */
    public LoginRateLimitRedis(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }

    /** 原子检查并占用额度，返回脚本结果。 */
    public Long execute(String key, long windowSeconds, int maxAttempts) {
        return stringRedisTemplate.execute(SCRIPT, List.of(key), Long.toString(windowSeconds), Integer.toString(maxAttempts));
    }

    /** 加载固定窗口脚本，以整数接收放行标志或剩余等待毫秒数。 */
    private static DefaultRedisScript<Long> createScript() {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("auth/login-rate-limit.lua"));
        script.setResultType(Long.class);
        return script;
    }
}
