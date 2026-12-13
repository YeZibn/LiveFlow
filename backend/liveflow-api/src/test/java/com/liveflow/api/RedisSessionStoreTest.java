package com.liveflow.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.auth.session.exception.SessionStorageException;
import com.liveflow.core.auth.session.model.LoginSession;
import com.liveflow.core.auth.session.persistence.SessionRepository;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;

/** 使用独立账号键验证真实 Redis 的会话替换和删除。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_REDIS_INTEGRATION", matches = "true")
class RedisSessionStoreTest {
    /** 验证 Redis 原子替换以及旧会话不能撤销新会话。 */
    @Test
    void replacesAndRevokesOnlyTheMatchingSession() {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class)
                .profiles("redis").web(WebApplicationType.NONE).run()) {
            SessionRepository sessionRepository = context.getBean(SessionRepository.class);
            StringRedisTemplate stringRedisTemplate = context.getBean(StringRedisTemplate.class);
            long userId = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
            String key = "liveflow:auth:session:v3:" + userId;
            Instant deadline = Instant.ofEpochMilli(Instant.now().plusSeconds(60).toEpochMilli());
            LoginSession first = new LoginSession(userId, UUID.randomUUID(), "hash-a", "token-a", deadline);
            LoginSession second = new LoginSession(userId, UUID.randomUUID(), "hash-b", "token-b", deadline);

            try {
                assertNull(sessionRepository.findCurrent(userId));
                sessionRepository.replace(first);
                assertEquals(first, sessionRepository.findCurrent(userId));
                // 读取当前会话不应延长 Redis 的剩余有效期。
                Long ttlBefore = stringRedisTemplate.getExpire(key);
                sessionRepository.findCurrent(userId);
                assertTrue(stringRedisTemplate.getExpire(key) <= ttlBefore);

                // 第二次登录替换会话后，旧会话和错误摘要均不能撤销新会话。
                sessionRepository.replace(second);
                assertEquals(second, sessionRepository.findCurrent(userId));
                assertFalse(sessionRepository.revokeIfCurrent(userId, first.sessionId(), first.credentialHash()));
                assertFalse(sessionRepository.revokeIfCurrent(userId, second.sessionId(), first.credentialHash()));
                assertEquals(second, sessionRepository.findCurrent(userId));

                // 已到期的写入被拒绝，并保留已有的有效会话。
                LoginSession expired = new LoginSession(userId, UUID.randomUUID(), "expired", "expired",
                        Instant.now().minusSeconds(1));
                assertThrows(SessionStorageException.class, () -> sessionRepository.replace(expired));
                assertEquals(second, sessionRepository.findCurrent(userId));

                assertTrue(sessionRepository.revokeIfCurrent(userId, second.sessionId(), second.credentialHash()));
                assertFalse(sessionRepository.revokeIfCurrent(userId, second.sessionId(), second.credentialHash()));
                // 部分字段缺失属于异常数据，不能按不存在处理。
                stringRedisTemplate.opsForHash().put(key, "sessionId", UUID.randomUUID().toString());
                stringRedisTemplate.expire(key, Duration.ofSeconds(30));
                assertThrows(SessionStorageException.class, () -> sessionRepository.findCurrent(userId));
            } finally {
                stringRedisTemplate.delete(key);
            }
        }
    }
}
