package com.liveflow.infrastructure.room.message.redis.ratelimit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.liveflow.core.room.message.exception.RoomMessageRateLimitStorageException;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

/** 验证 Redis 返回值与故障转换，不依赖正在运行的 Redis。 */
class RedisRoomMessageRateLimiterTest {
    /** 访问 Redis 的客户端。 */
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    /** 预设或记录底层操作的结果。 */
    private final ValueOperations<String, String> values = mock();

    /** 区分获准、冷却中和无法确认的 Redis 结果。 */
    @Test
    void interpretsResultsAndFailsClosed() {
        when(redis.opsForValue()).thenReturn(values);
        Duration cooldown = Duration.ofSeconds(10);
        when(values.setIfAbsent("liveflow:room:message:cooldown:42", "1", cooldown))
                .thenReturn(true, false, null)
                .thenThrow(new DataAccessResourceFailureException("unavailable"));

        RedisRoomMessageRateLimiter limiter = new RedisRoomMessageRateLimiter(redis);
        assertTrue(limiter.tryAcquire(42, cooldown));
        assertFalse(limiter.tryAcquire(42, cooldown));
        assertThrows(RoomMessageRateLimitStorageException.class, () -> limiter.tryAcquire(42, cooldown));
        assertThrows(RoomMessageRateLimitStorageException.class, () -> limiter.tryAcquire(42, cooldown));
    }
}
