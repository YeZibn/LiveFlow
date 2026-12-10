package com.liveflow.api.room;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.room.ticket.exception.RoomTicketStorageException;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.core.room.ticket.persistence.RoomTicketRepository;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;

/** 使用独立 Redis 验证 Ticket 绑定、TTL 和跨线程一次性消费。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_REDIS_INTEGRATION", matches = "true")
class RoomTicketRepositoryRedisTest {
    @Test
    void storesAndAtomicallyConsumesTicketWithoutOverwriting() throws Exception {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class)
                .profiles("redis").web(WebApplicationType.NONE).run()) {
            RoomTicketRepository tickets = context.getBean(RoomTicketRepository.class);
            StringRedisTemplate redis = context.getBean(StringRedisTemplate.class);
            String hash = UUID.randomUUID().toString().replace("-", "") + UUID.randomUUID().toString().replace("-", "");
            String key = "liveflow:room:ticket:" + hash;
            RoomTicketBinding binding = new RoomTicketBinding(42, UUID.randomUUID(), UUID.randomUUID());
            try {
                assertTrue(tickets.save(hash, binding, Duration.ofSeconds(30)));
                assertFalse(tickets.save(hash, new RoomTicketBinding(99, UUID.randomUUID(), UUID.randomUUID()),
                        Duration.ofSeconds(60)));
                Long ttl = redis.getExpire(key);
                assertNotNull(ttl);
                assertTrue(ttl > 0 && ttl <= 30);
                CountDownLatch start = new CountDownLatch(1);
                ExecutorService pool = Executors.newFixedThreadPool(12);
                try {
                    List<Future<RoomTicketBinding>> futures = new ArrayList<>();
                    for (int i = 0; i < 12; i++) {
                        futures.add(pool.submit(() -> {
                            start.await();
                            return tickets.consume(hash);
                        }));
                    }
                    start.countDown();
                    int successes = 0;
                    for (Future<RoomTicketBinding> future : futures) {
                        RoomTicketBinding result = future.get();
                        if (result != null) {
                            successes++;
                            assertEquals(binding, result);
                        }
                    }
                    assertEquals(1, successes);
                    assertNull(tickets.consume(hash));
                } finally {
                    pool.shutdownNow();
                }
                assertTrue(tickets.save(hash, binding, Duration.ofMillis(50)));
                // 等待真实 Redis TTL 到期，最多等待 2 秒。
                long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
                while (Boolean.TRUE.equals(redis.hasKey(key)) && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
                assertFalse(Boolean.TRUE.equals(redis.hasKey(key)));
                assertNull(tickets.consume(hash));
                redis.opsForValue().set(key, "42|bad-uuid|invalid", Duration.ofSeconds(10));
                assertThrows(RoomTicketStorageException.class, () -> tickets.consume(hash));
                assertFalse(Boolean.TRUE.equals(redis.hasKey(key)));
                assertThrows(IllegalArgumentException.class, () -> tickets.save("invalid", binding, Duration.ofSeconds(1)));
                assertThrows(IllegalArgumentException.class, () -> tickets.save(hash, binding, Duration.ZERO));
            } finally {
                redis.delete(key);
            }
        }
    }
}
