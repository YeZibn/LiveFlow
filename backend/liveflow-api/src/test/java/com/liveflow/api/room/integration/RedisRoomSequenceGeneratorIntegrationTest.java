package com.liveflow.api.room.integration;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.room.message.sequence.RoomSequenceGenerator;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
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

/** 使用独立 Redis 验证房间并发发号、房间隔离和 Key 不过期。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_REDIS_INTEGRATION", matches = "true")
class RedisRoomSequenceGeneratorIntegrationTest {
    /** 验证同房间序号唯一，各房间独立计数。 */
    @Test
    void allocatesUniqueSequencesPerRoom() throws Exception {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class)
                .profiles("redis").web(WebApplicationType.NONE).run()) {
            RoomSequenceGenerator roomSequenceGenerator = context.getBean(RoomSequenceGenerator.class);
            StringRedisTemplate stringRedisTemplate = context.getBean(StringRedisTemplate.class);
            UUID first = UUID.randomUUID();
            UUID second = UUID.randomUUID();
            String firstKey = "liveflow:room:message:sequence:" + first;
            String secondKey = "liveflow:room:message:sequence:" + second;
            ExecutorService pool = Executors.newFixedThreadPool(12);
            try {
                CountDownLatch start = new CountDownLatch(1);
                List<Future<Long>> futures = new ArrayList<>();
                for (int i = 0; i < 12; i++) {
                    futures.add(pool.submit(() -> {
                        start.await();
                        return roomSequenceGenerator.nextSequence(first);
                    }));
                }
                start.countDown();
                Set<Long> results = new HashSet<>();
                for (Future<Long> future : futures) results.add(future.get());
                assertEquals(12, results.size());
                for (long value = 1; value <= 12; value++) assertTrue(results.contains(value));
                assertEquals(13, roomSequenceGenerator.nextSequence(first));
                assertEquals(1, roomSequenceGenerator.nextSequence(second));
                assertEquals(-1L, stringRedisTemplate.getExpire(firstKey));
            } finally {
                pool.shutdownNow();
                stringRedisTemplate.delete(List.of(firstKey, secondKey));
            }
        }
    }
}
