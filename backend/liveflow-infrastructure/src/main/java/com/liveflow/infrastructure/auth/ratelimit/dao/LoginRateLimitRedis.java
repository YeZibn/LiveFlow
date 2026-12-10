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
    private static final DefaultRedisScript<Long> SCRIPT = createScript();
    private final StringRedisTemplate stringRedisTemplate;

    /** @param stringRedisTemplate 字符串 Redis 客户端 */
    public LoginRateLimitRedis(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }

    /** 原子检查并占用额度，返回脚本结果。 */
    public Long execute(String key, long windowSeconds, int maxAttempts) {
        return stringRedisTemplate.execute(SCRIPT, List.of(key), Long.toString(windowSeconds), Integer.toString(maxAttempts));
    }

    private static DefaultRedisScript<Long> createScript() {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("auth/login-rate-limit.lua"));
        script.setResultType(Long.class);
        return script;
    }
}
