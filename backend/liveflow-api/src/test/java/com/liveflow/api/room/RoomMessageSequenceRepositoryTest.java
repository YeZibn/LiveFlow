package com.liveflow.api.room;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.message.exception.RoomMessageSequenceStorageException;
import com.liveflow.infrastructure.room.dao.RoomMessageSequenceRedis;
import com.liveflow.infrastructure.room.repository.RoomMessageSequenceRepositoryImpl;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

/** 验证房间 Key 的构造以及序号存储结果和故障的转换。 */
class RoomMessageSequenceRepositoryTest {
    @Test
    void rejectsUnknownInvalidAndFailedResults() {
        FakeRedis redis = new FakeRedis();
        RoomMessageSequenceRepositoryImpl repository = new RoomMessageSequenceRepositoryImpl(redis);
        UUID roomId = UUID.randomUUID();
        redis.result = 8L;
        assertEquals(8, repository.nextSequence(roomId));
        assertEquals("liveflow:room:message:sequence:" + roomId, redis.key);
        redis.result = null;
        assertThrows(RoomMessageSequenceStorageException.class, () -> repository.nextSequence(roomId));
        redis.result = 0L;
        assertThrows(RoomMessageSequenceStorageException.class, () -> repository.nextSequence(roomId));
        redis.fail = true;
        assertThrows(RoomMessageSequenceStorageException.class, () -> repository.nextSequence(roomId));
    }

    private static final class FakeRedis extends RoomMessageSequenceRedis {
        private String key;
        private Long result;
        private boolean fail;
        private FakeRedis() { super(null); }
        @Override public Long increment(String key) {
            this.key = key;
            if (fail) throw new DataAccessResourceFailureException("unavailable");
            return result;
        }
    }
}
