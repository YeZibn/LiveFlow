package com.liveflow.api.room;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.message.exception.RoomMessageRateLimitStorageException;
import com.liveflow.infrastructure.room.dao.RoomMessageRateLimitRedis;
import com.liveflow.infrastructure.room.repository.RoomMessageRateLimitRepositoryImpl;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

/** 验证 Redis 返回值与故障转换，不依赖正在运行的 Redis。 */
class RoomMessageRateLimitRepositoryTest {
    @Test
    void interpretsResultsAndFailsClosed() {
        FakeRedis redis = new FakeRedis();
        RoomMessageRateLimitRepositoryImpl repository = new RoomMessageRateLimitRepositoryImpl(redis);
        Duration cooldown = Duration.ofSeconds(10);
        redis.result = true;
        assertTrue(repository.tryAcquire(42, cooldown));
        assertEquals("liveflow:room:message:cooldown:42", redis.key);
        assertEquals(cooldown, redis.cooldown);
        redis.result = false;
        assertFalse(repository.tryAcquire(42, cooldown));
        redis.result = null;
        assertThrows(RoomMessageRateLimitStorageException.class, () -> repository.tryAcquire(42, cooldown));
        redis.fail = true;
        assertThrows(RoomMessageRateLimitStorageException.class, () -> repository.tryAcquire(42, cooldown));
    }

    private static final class FakeRedis extends RoomMessageRateLimitRedis {
        private Boolean result;
        private boolean fail;
        private String key;
        private Duration cooldown;
        private FakeRedis() { super(null); }
        @Override public Boolean setIfAbsent(String key, Duration cooldown) {
            this.key = key;
            this.cooldown = cooldown;
            if (fail) throw new DataAccessResourceFailureException("unavailable");
            return result;
        }
    }
}
