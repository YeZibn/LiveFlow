package com.liveflow.api;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.auth.ratelimit.exception.LoginRateLimitStorageException;
import com.liveflow.core.auth.ratelimit.persistence.LoginRateLimitRepository;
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

/** 对真实 Redis 验证限流脚本的并发原子性、大小写隔离和异常状态。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_REDIS_INTEGRATION", matches = "true")
class LoginRateLimitRedisTest {
    /** 并发申请不能突破窗口上限，计数损坏时不得放行。 */
    @Test
    void concurrentRequestsRespectLimitAndCorruptCountersFailClosed() throws Exception {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class)
                .profiles("redis").web(WebApplicationType.NONE).run()) {
            LoginRateLimitRepository loginRateLimitRepository = context.getBean(LoginRateLimitRepository.class);
            StringRedisTemplate stringRedisTemplate = context.getBean(StringRedisTemplate.class);
            String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
            String username = "Alice_" + suffix;
            String other = "alice_" + suffix;
            String key = "liveflow:auth:login-limit:account:" + username;
            String otherKey = "liveflow:auth:login-limit:account:" + other;
            try {
                ExecutorService pool = Executors.newFixedThreadPool(16);
                CountDownLatch start = new CountDownLatch(1);
                try {
                    List<Future<Long>> futures = new ArrayList<>();
                    for (int i = 0; i < 16; i++) {
                        futures.add(pool.submit(() -> {
                            start.await();
                            return loginRateLimitRepository.tryAcquire(username, Duration.ofSeconds(60), 5);
                        }));
                    }
                    start.countDown();
                    int allowed = 0;
                    for (Future<Long> future : futures) {
                        long result = future.get();
                        if (result == 0) allowed++;
                        else assertTrue(result > 0 && result <= 60000);
                    }
                    assertEquals(5, allowed);
                    assertEquals("5", stringRedisTemplate.opsForValue().get(key));
                    assertTrue(stringRedisTemplate.getExpire(key) > 0);
                    assertEquals(0, loginRateLimitRepository.tryAcquire(other, Duration.ofSeconds(60), 5));
                } finally {
                    pool.shutdownNow();
                }
                // 永久计数键及非数字计数不能当作正常状态处理。
                stringRedisTemplate.opsForValue().set(key, "1");
                assertThrows(LoginRateLimitStorageException.class,
                        () -> loginRateLimitRepository.tryAcquire(username, Duration.ofSeconds(60), 5));
                stringRedisTemplate.opsForValue().set(key, "broken", Duration.ofSeconds(60));
                assertThrows(LoginRateLimitStorageException.class,
                        () -> loginRateLimitRepository.tryAcquire(username, Duration.ofSeconds(60), 5));
                stringRedisTemplate.delete(key);
                assertEquals(0, loginRateLimitRepository.tryAcquire(username, Duration.ofSeconds(60), 5));
            } finally {
                stringRedisTemplate.delete(key);
                stringRedisTemplate.delete(otherKey);
            }
        }
    }
}
