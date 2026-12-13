package com.liveflow.infrastructure.room.ticket.redis;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.liveflow.core.room.ticket.exception.RoomTicketStorageException;
import com.liveflow.core.room.ticket.model.RoomTicket;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

/** 区分票据缺失、写入结果不明和存储数据损坏。 */
class RoomTicketRepositoryTest {
    /** 访问 Redis 的客户端。 */
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    /** 预设或记录底层操作的结果。 */
    private final ValueOperations<String, String> values = mock();

    /** 区分票据不存在、保存结果不明和存储异常。 */
    @Test
    void distinguishesUnknownSaveAndStorageFailureFromMissingTicket() {
        when(redis.opsForValue()).thenReturn(values);
        RedisRoomTicketRepository repository = new RedisRoomTicketRepository(redis);
        RoomTicket ticket = RoomTicket.issue();
        RoomTicketBinding binding = new RoomTicketBinding(1, UUID.randomUUID(), UUID.randomUUID());
        when(values.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(null);
        when(values.getAndDelete("liveflow:room:ticket:" + ticket.digest())).thenReturn(null)
                .thenThrow(new DataAccessResourceFailureException("unavailable"));

        assertThrows(RoomTicketStorageException.class, () -> repository.save(ticket, binding, Duration.ofSeconds(30)));
        assertNull(repository.consume(ticket));
        assertThrows(RoomTicketStorageException.class, () -> repository.consume(ticket));
    }

    /** 损坏的绑定按存储故障处理，避免误报凭证无效。 */
    @Test
    void rejectsCorruptedBindingAsStorageFailure() {
        when(redis.opsForValue()).thenReturn(values);
        when(values.getAndDelete(anyString())).thenReturn("1|broken|data");
        RedisRoomTicketRepository repository = new RedisRoomTicketRepository(redis);
        assertThrows(RoomTicketStorageException.class, () -> repository.consume(RoomTicket.issue()));
    }
}
