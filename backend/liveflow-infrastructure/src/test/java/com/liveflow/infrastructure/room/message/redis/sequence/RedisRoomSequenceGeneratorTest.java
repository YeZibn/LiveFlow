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
    private final StringRedisTemplate stringRedisTemplate = mock(StringRedisTemplate.class);
    /** 预设或记录底层操作的结果。 */
    private final ValueOperations<String, String> valueOperations = mock();

    /** 不允许缺失、非法或执行失败的计数结果成为消息序号。 */
    @Test
    void rejectsUnknownInvalidAndFailedResults() {
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        UUID roomId = UUID.randomUUID();
        String key = "liveflow:room:message:sequence:" + roomId;
        when(valueOperations.increment(key)).thenReturn(8L, null, 0L)
                .thenThrow(new DataAccessResourceFailureException("unavailable"));

        RedisRoomSequenceGenerator redisRoomSequenceGenerator = new RedisRoomSequenceGenerator(stringRedisTemplate);
        assertEquals(8L, redisRoomSequenceGenerator.nextSequence(roomId));
        assertThrows(RoomMessageSequenceStorageException.class, () -> redisRoomSequenceGenerator.nextSequence(roomId));
        assertThrows(RoomMessageSequenceStorageException.class, () -> redisRoomSequenceGenerator.nextSequence(roomId));
        assertThrows(RoomMessageSequenceStorageException.class, () -> redisRoomSequenceGenerator.nextSequence(roomId));
    }
}
