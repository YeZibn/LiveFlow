package com.liveflow.infrastructure.auth.captcha.dao;

import java.time.Duration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

/** 执行验证码使用的 Redis 命令，不负责业务数据编码或结果解释。 */
@Repository
@Profile("redis")
public class CaptchaRedis {
    /** 访问 Redis 的客户端。 */
    private final StringRedisTemplate stringRedisTemplate;

    /** @param stringRedisTemplate 字符串 Redis 客户端 */
    public CaptchaRedis(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }

    /** 原子地在 Key 不存在时写入值和有效期。 */
    public Boolean setIfAbsent(String key, String value, Duration ttl) {
        return stringRedisTemplate.opsForValue().setIfAbsent(key, value, ttl);
    }

    /** 原子读取并删除 Key；不存在或过期时返回 null。 */
    public String getAndDelete(String key) {
        return stringRedisTemplate.opsForValue().getAndDelete(key);
    }
}
