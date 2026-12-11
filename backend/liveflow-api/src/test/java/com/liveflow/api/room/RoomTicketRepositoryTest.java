package com.liveflow.api.room;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.ticket.exception.RoomTicketStorageException;
import com.liveflow.core.room.ticket.model.RoomTicket;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.infrastructure.room.dao.RoomTicketRedis;
import com.liveflow.infrastructure.room.repository.RoomTicketRepositoryImpl;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;

class RoomTicketRepositoryTest {
    @Test
    void distinguishesUnknownSaveAndStorageFailureFromMissingTicket() {
        FakeRedis redis = new FakeRedis();
        RoomTicketRepositoryImpl repository = new RoomTicketRepositoryImpl(redis);
        RoomTicket ticket = RoomTicket.issue();
        RoomTicketBinding binding = new RoomTicketBinding(1, UUID.randomUUID(), UUID.randomUUID());
        assertThrows(RoomTicketStorageException.class, () -> repository.save(ticket, binding, Duration.ofSeconds(30)));
        assertTrue(repository.consume(ticket).isEmpty());
        redis.fail = true;
        assertThrows(RoomTicketStorageException.class, () -> repository.consume(ticket));
    }

    @Test
    void rejectsCorruptedBindingAsStorageFailure() {
        FakeRedis redis = new FakeRedis();
        RoomTicketRepositoryImpl repository = new RoomTicketRepositoryImpl(redis);
        redis.value = "1|broken|data";
        assertThrows(RoomTicketStorageException.class, () -> repository.consume(RoomTicket.issue()));
    }

    private static class FakeRedis extends RoomTicketRedis {
        private boolean fail;
        private String value;

        private FakeRedis() { super(new StringRedisTemplate()); }

        @Override public Boolean setIfAbsent(String key, String value, Duration lifetime) { return null; }

        @Override public String getAndDelete(String key) {
            if (fail) throw new DataAccessResourceFailureException("unavailable");
            return value;
        }
    }
}
