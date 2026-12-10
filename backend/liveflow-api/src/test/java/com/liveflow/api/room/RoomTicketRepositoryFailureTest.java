package com.liveflow.api.room;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.ticket.exception.RoomTicketStorageException;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.infrastructure.room.dao.RoomTicketRedis;
import com.liveflow.infrastructure.room.repository.RoomTicketRepositoryImpl;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;

/** 模拟 Redis 连接失败，确认写入或消费失败不会误报为摘要冲突或票据不存在。 */
class RoomTicketRepositoryFailureTest {
    @Test
    void mapsRedisFailuresToStorageErrors() {
        RoomTicketRedis broken = new RoomTicketRedis(null) {
            @Override public Boolean setIfAbsent(String key, String value, Duration ttl) {
                throw new RedisConnectionFailureException("test");
            }
            @Override public String getAndDelete(String key) {
                throw new RedisConnectionFailureException("test");
            }
        };
        RoomTicketRepositoryImpl repository = new RoomTicketRepositoryImpl(broken);
        String hash = "a".repeat(64);
        RoomTicketBinding binding = new RoomTicketBinding(1, UUID.randomUUID(), UUID.randomUUID());
        assertThrows(RoomTicketStorageException.class, () -> repository.save(hash, binding, Duration.ofSeconds(30)));
        assertThrows(RoomTicketStorageException.class, () -> repository.consume(hash));
    }
}
