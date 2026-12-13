package com.liveflow.api;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.liveflow.LiveFlowApplication;

import java.time.Duration;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;

/** 使用指定的 Redis 验证应用实际读写，测试数据在结束后清理。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_REDIS_INTEGRATION", matches = "true")
class RedisConnectionTest {

    /** 检查实际 Redis 连接的写入与读回结果。 */
    @Test
    void writesAndReadsValue() {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class)
                .profiles("redis")
                .web(WebApplicationType.NONE)
                .run()) {
            StringRedisTemplate stringRedisTemplate = context.getBean(StringRedisTemplate.class);
            String key = "liveflow:test:redis-connection:" + UUID.randomUUID();
            try {
                stringRedisTemplate.opsForValue().set(key, "connected", Duration.ofSeconds(30));
                assertEquals("connected", stringRedisTemplate.opsForValue().get(key));
            } finally {
                stringRedisTemplate.delete(key);
            }
        }
    }
}
