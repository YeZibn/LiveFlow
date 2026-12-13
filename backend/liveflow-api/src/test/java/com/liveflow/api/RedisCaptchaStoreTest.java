package com.liveflow.api;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.auth.captcha.model.CaptchaPurpose;
import com.liveflow.core.auth.captcha.exception.CaptchaStorageException;
import com.liveflow.core.auth.captcha.persistence.CaptchaRepository;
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
import org.springframework.data.redis.core.StringRedisTemplate;

/** 需要显式启用并连接真实 Redis，验证 TTL、不可覆盖和并发一次性消费。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_REDIS_INTEGRATION", matches = "true")
class RedisCaptchaStoreTest {
    /** 验证验证码有效期和并发取出时只有一个请求成功。 */
    @Test
    void storesExpiresAndConsumesOnlyOnceAcrossConcurrentRequests() throws Exception {
        try (org.springframework.context.ConfigurableApplicationContext context =
                     new SpringApplicationBuilder(LiveFlowApplication.class)
                             .profiles("redis").web(WebApplicationType.NONE).run()) {
            CaptchaRepository captchaRepository = context.getBean(CaptchaRepository.class);
            StringRedisTemplate stringRedisTemplate = context.getBean(StringRedisTemplate.class);
            UUID id = UUID.randomUUID();
            String key = "liveflow:auth:captcha:" + id;
            try {
                captchaRepository.save(id, CaptchaPurpose.LOGIN, "17", Duration.ofSeconds(120));
                Long ttl = stringRedisTemplate.getExpire(key);
                assertNotNull(ttl);
                assertTrue(ttl > 0 && ttl <= 120);
                assertThrows(CaptchaStorageException.class,
                        () -> captchaRepository.save(id, CaptchaPurpose.REGISTER, "18", Duration.ofSeconds(120)));

                int count = 8;
                CountDownLatch start = new CountDownLatch(1);
                ExecutorService pool = Executors.newFixedThreadPool(count);
                try {
                    List<Future<CaptchaRepository.StoredCaptcha>> futures = new ArrayList<>();
                    for (int i = 0; i < count; i++) {
                        futures.add(pool.submit(() -> {
                            start.await();
                            return captchaRepository.consume(id);
                        }));
                    }
                    start.countDown();
                    int successes = 0;
                    for (Future<CaptchaRepository.StoredCaptcha> future : futures) {
                        CaptchaRepository.StoredCaptcha result = future.get();
                        if (result != null) {
                            successes++;
                            assertEquals(CaptchaPurpose.LOGIN, result.purpose());
                            assertEquals("17", result.answer());
                            assertFalse(result.toString().contains("17"));
                        }
                    }
                    assertEquals(1, successes);
                    assertNull(captchaRepository.consume(id));
                } finally {
                    pool.shutdownNow();
                }

                // 使用 Redis 删除模拟过期后的缺失状态，无须在测试中等待 TTL。
                captchaRepository.save(id, CaptchaPurpose.LOGIN, "17", Duration.ofSeconds(120));
                stringRedisTemplate.delete(key);
                assertNull(captchaRepository.consume(id));
                stringRedisTemplate.opsForValue().set(key, "broken", Duration.ofSeconds(30));
                assertThrows(CaptchaStorageException.class, () -> captchaRepository.consume(id));
            } finally {
                stringRedisTemplate.delete(key);
            }
        }
    }
}
