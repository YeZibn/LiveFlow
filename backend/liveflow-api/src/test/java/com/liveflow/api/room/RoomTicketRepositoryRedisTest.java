package com.liveflow.api.room;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.ticket.model.RoomTicket;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.infrastructure.room.dao.RoomTicketRedis;
import com.liveflow.infrastructure.room.repository.RoomTicketRepositoryImpl;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

/** 使用独立测试 Key 验证真实 Redis 的 TTL 和原子消费。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_TICKET_REDIS_TEST", matches = "true")
class RoomTicketRepositoryRedisTest {
    @Test
    void savesWithoutOverwritingAndConsumesAtMostOnce() throws Exception {
        String host = System.getenv().getOrDefault("LIVEFLOW_REDIS_HOST", "127.0.0.1");
        int port = Integer.parseInt(System.getenv().getOrDefault("LIVEFLOW_REDIS_PORT", "6379"));
        LettuceConnectionFactory factory = new LettuceConnectionFactory(host, port);
        factory.afterPropertiesSet();
        factory.start();
        StringRedisTemplate redis = new StringRedisTemplate(factory);
        RoomTicketRepositoryImpl repository = new RoomTicketRepositoryImpl(new RoomTicketRedis(redis));
        RoomTicket ticket = RoomTicket.issue();
        RoomTicketBinding binding = new RoomTicketBinding(1, UUID.randomUUID(), UUID.randomUUID());
        String key = "liveflow:room:ticket:" + ticket.digest();
        try {
            assertTrue(repository.save(ticket, binding, Duration.ofSeconds(30)));
            assertFalse(repository.save(ticket, new RoomTicketBinding(2, UUID.randomUUID(), UUID.randomUUID()),
                    Duration.ofSeconds(30)));
            assertTrue(redis.getExpire(key) > 0);
            assertFalse(key.contains(ticket.value()));
            CountDownLatch start = new CountDownLatch(1);
            try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
                Future<RoomTicketBinding> first = executor.submit(() -> { start.await(); return repository.consume(ticket); });
                Future<RoomTicketBinding> second = executor.submit(() -> { start.await(); return repository.consume(ticket); });
                start.countDown();
                RoomTicketBinding one = first.get(3, TimeUnit.SECONDS);
                RoomTicketBinding two = second.get(3, TimeUnit.SECONDS);
                assertEquals(1, (one != null ? 1 : 0) + (two != null ? 1 : 0));
                assertEquals(binding, one != null ? one : two);
            }
            assertNull(repository.consume(ticket));
        } finally {
            redis.delete(key);
            factory.destroy();
        }
    }
}
