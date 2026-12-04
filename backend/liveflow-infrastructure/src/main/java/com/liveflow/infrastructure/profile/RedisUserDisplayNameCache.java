package com.liveflow.infrastructure.profile;

import com.liveflow.core.profile.service.UserDisplayNameCache;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

/** 基于业务 Redis 的账号显示名缓存，异常时透明降级不影响主流程。 */
@Repository
public class RedisUserDisplayNameCache implements UserDisplayNameCache {
    private static final Logger LOG = LoggerFactory.getLogger(RedisUserDisplayNameCache.class);
    private static final long JITTER_SECONDS = 60;

    private final StringRedisTemplate redis;
    private final String prefix;
    private final long baseTtlSeconds;

    public RedisUserDisplayNameCache(
            StringRedisTemplate redis,
            @Value("${liveflow.room-messages.v2.environment:local}") String environment,
            @Value("${liveflow.profile.display-name-cache-ttl-seconds:600}") long baseTtlSeconds) {
        if (!environment.matches("[A-Za-z0-9_-]{1,32}")) {
            throw new IllegalArgumentException("资料缓存 Redis 命名无效");
        }
        if (baseTtlSeconds < 0) {
            throw new IllegalArgumentException("显示名缓存 TTL 不能为负数");
        }
        this.redis = redis;
        this.prefix = environment + ":liveflow:profile:display-name:";
        this.baseTtlSeconds = baseTtlSeconds;
    }

    @Override
    public Optional<String> find(long userId) {
        if (baseTtlSeconds == 0) return Optional.empty();
        try {
            String cached = redis.opsForValue().get(key(userId));
            return cached == null || cached.isEmpty() ? Optional.empty() : Optional.of(cached);
        } catch (DataAccessException failure) {
            LOG.debug("显示名缓存读取降级 userId={} error={}", userId, failure.getClass().getSimpleName());
            return Optional.empty();
        }
    }

    @Override
    public void put(long userId, String displayName) {
        if (baseTtlSeconds == 0 || displayName == null || displayName.isEmpty()) return;
        try {
            redis.opsForValue().set(key(userId), displayName, sampleTtl());
        } catch (DataAccessException failure) {
            LOG.warn("显示名缓存写入失败 userId={} error={}", userId, failure.getClass().getSimpleName());
        }
    }

    @Override
    public void evict(long userId) {
        if (baseTtlSeconds == 0) return;
        try {
            redis.delete(key(userId));
        } catch (DataAccessException failure) {
            LOG.warn("显示名缓存失效失败 userId={} error={}", userId, failure.getClass().getSimpleName());
        }
    }

    private Duration sampleTtl() {
        long jitter = baseTtlSeconds > JITTER_SECONDS
                ? ThreadLocalRandom.current().nextLong(-JITTER_SECONDS, JITTER_SECONDS + 1)
                : 0;
        return Duration.ofSeconds(Math.max(1, baseTtlSeconds + jitter));
    }

    private String key(long userId) {
        return prefix + "{" + userId + "}";
    }
}
