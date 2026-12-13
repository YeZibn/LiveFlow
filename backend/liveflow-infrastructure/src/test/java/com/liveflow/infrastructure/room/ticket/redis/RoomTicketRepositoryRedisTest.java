package com.liveflow.infrastructure.room.ticket.redis;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.ticket.model.RoomTicket;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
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
    /** 验证已有票据不能覆盖，并发兑换最多成功一次。 */
    @Test
    void savesWithoutOverwritingAndConsumesAtMostOnce() throws Exception {
        String host = System.getenv().getOrDefault("LIVEFLOW_REDIS_HOST", "127.0.0.1");
        int port = Integer.parseInt(System.getenv().getOrDefault("LIVEFLOW_REDIS_PORT", "6379"));
        LettuceConnectionFactory lettuceConnectionFactory = new LettuceConnectionFactory(host, port);
        lettuceConnectionFactory.afterPropertiesSet();
        lettuceConnectionFactory.start();
        StringRedisTemplate stringRedisTemplate = new StringRedisTemplate(lettuceConnectionFactory);
        RedisRoomTicketRepository redisRoomTicketRepository = new RedisRoomTicketRepository(stringRedisTemplate);
        RoomTicket ticket = RoomTicket.issue();
        RoomTicketBinding binding = new RoomTicketBinding(1, UUID.randomUUID(), UUID.randomUUID());
        String key = "liveflow:room:ticket:" + ticket.digest();
        try {
            assertTrue(redisRoomTicketRepository.save(ticket, binding, Duration.ofSeconds(30)));
            assertFalse(redisRoomTicketRepository.save(ticket, new RoomTicketBinding(2, UUID.randomUUID(), UUID.randomUUID()),
                    Duration.ofSeconds(30)));
            assertTrue(stringRedisTemplate.getExpire(key) > 0);
            assertFalse(key.contains(ticket.value()));
            CountDownLatch start = new CountDownLatch(1);
            try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
                Future<RoomTicketBinding> first = executor.submit(() -> { start.await(); return redisRoomTicketRepository.consume(ticket); });
                Future<RoomTicketBinding> second = executor.submit(() -> { start.await(); return redisRoomTicketRepository.consume(ticket); });
                start.countDown();
                RoomTicketBinding one = first.get(3, TimeUnit.SECONDS);
                RoomTicketBinding two = second.get(3, TimeUnit.SECONDS);
                assertEquals(1, (one != null ? 1 : 0) + (two != null ? 1 : 0));
                assertEquals(binding, one != null ? one : two);
            }
            assertNull(redisRoomTicketRepository.consume(ticket));
        } finally {
            stringRedisTemplate.delete(key);
            lettuceConnectionFactory.destroy();
        }
    }
}
