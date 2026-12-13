package com.liveflow.infrastructure.room.message.redis.sequence;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.liveflow.core.room.message.exception.RoomMessageSequenceStorageException;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

/** 验证房间 Key 的构造以及序号存储结果和故障的转换。 */
class RedisRoomSequenceGeneratorTest {
    /** 访问 Redis 的客户端。 */
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    /** 预设或记录底层操作的结果。 */
    private final ValueOperations<String, String> values = mock();

    /** 不允许缺失、非法或执行失败的计数结果成为消息序号。 */
    @Test
    void rejectsUnknownInvalidAndFailedResults() {
        when(redis.opsForValue()).thenReturn(values);
        UUID roomId = UUID.randomUUID();
        String key = "liveflow:room:message:sequence:" + roomId;
        when(values.increment(key)).thenReturn(8L, null, 0L)
                .thenThrow(new DataAccessResourceFailureException("unavailable"));

        RedisRoomSequenceGenerator generator = new RedisRoomSequenceGenerator(redis);
        assertEquals(8L, generator.nextSequence(roomId));
        assertThrows(RoomMessageSequenceStorageException.class, () -> generator.nextSequence(roomId));
        assertThrows(RoomMessageSequenceStorageException.class, () -> generator.nextSequence(roomId));
        assertThrows(RoomMessageSequenceStorageException.class, () -> generator.nextSequence(roomId));
    }
}
