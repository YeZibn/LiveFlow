package com.liveflow.infrastructure.room.message.redis.ratelimit;

import com.liveflow.core.room.message.exception.RoomMessageRateLimitStorageException;
import com.liveflow.core.room.message.ratelimit.RoomMessageRateLimiter;
import java.time.Duration;
import java.util.Objects;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

/** 基于 Redis 的弹幕限流器，负责构造账号 Key 并解释操作结果。 */
@Repository
@Profile("redis")
public class RedisRoomMessageRateLimiter implements RoomMessageRateLimiter {
    // 不包含 roomId：同一账号切换房间也共享冷却期。
    /** 隔离当前业务的 Redis 键空间。 */
    private static final String KEY_PREFIX = "liveflow:room:message:cooldown:";
    /** 访问 Redis 的客户端。 */
    private final StringRedisTemplate stringRedisTemplate;

    /** @param stringRedisTemplate 弹幕冷却 Redis 操作组件 */
    public RedisRoomMessageRateLimiter(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = Objects.requireNonNull(stringRedisTemplate, "弹幕冷却 Redis 组件不能为空");
    }

    /** 申请账号发送资格；无法确认结果时拒绝放行。 */
    @Override
    public boolean tryAcquire(long userId, Duration cooldown) {
        if (userId <= 0) throw new IllegalArgumentException("账号 ID 必须大于 0");
        if (cooldown == null || cooldown.isZero() || cooldown.isNegative()) {
            throw new IllegalArgumentException("冷却时间必须大于 0");
        }
        Boolean acquired;
        try {
            acquired = stringRedisTemplate.opsForValue().setIfAbsent(KEY_PREFIX + userId, "1", cooldown);
        } catch (DataAccessException failure) {
            // 命令可能已执行但响应丢失，不能假定冷却申请成功或失败。
            throw new RoomMessageRateLimitStorageException("弹幕冷却存储不可用", failure);
        }
        if (acquired == null) {
            throw new RoomMessageRateLimitStorageException("无法确认弹幕冷却结果");
        }
        return acquired;
    }
}
