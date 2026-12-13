package com.liveflow.core.auth.captcha;

import com.liveflow.core.auth.captcha.model.CaptchaPurpose;
import com.liveflow.core.auth.captcha.service.CaptchaService;
import com.liveflow.core.auth.captcha.persistence.CaptchaRepository;
import com.liveflow.core.auth.captcha.exception.CaptchaStorageException;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** 验证出题结果与保存答案一致，以及各校验分支是否消费验证码。 */
class CaptchaServiceTest {
    /** 供测试控制读写结果的存储替身。 */
    private final MemoryStore memoryStore = new MemoryStore();
    /** 当前测试装配的业务组件。 */
    private final CaptchaService captchaService = new CaptchaService(memoryStore);

    /** 校验生成算式与存储答案一致且只能消费一次。 */
    @Test
    void generatedExpressionMatchesStoredAnswerAndCanBeUsedOnce() {
        // 多次出题以覆盖随机加减法，并验证计算答案与存储值一致。
        for (int i = 0; i < 100; i++) {
            CaptchaService.CaptchaChallenge challenge = captchaService.issue(CaptchaPurpose.LOGIN);
            CaptchaRepository.StoredCaptcha stored = memoryStore.records.get(challenge.captchaId());
            String[] parts = challenge.expression().split(" ");
            int left = Integer.parseInt(parts[0]);
            int right = Integer.parseInt(parts[2]);
            int expected = parts[1].equals("+") ? left + right : left - right;
            assertEquals(Integer.toString(expected), stored.answer());
            assertEquals(CaptchaPurpose.LOGIN, stored.purpose());
            assertEquals(Duration.ofSeconds(120), memoryStore.lastTtl);
            assertFalse(challenge.toString().contains(challenge.expression()));
            assertTrue(captchaService.verify(CaptchaPurpose.LOGIN, challenge.captchaId().toString(), stored.answer()));
            assertFalse(captchaService.verify(CaptchaPurpose.LOGIN, challenge.captchaId().toString(), stored.answer()));
        }
    }

    /** 答案或用途不匹配也会消耗已取出的验证码。 */
    @Test
    void wrongAnswerAndPurposeConsumeTheChallenge() {
        CaptchaService.CaptchaChallenge first = captchaService.issue(CaptchaPurpose.LOGIN);
        String correct = memoryStore.records.get(first.captchaId()).answer();
        String wrong = correct.equals("0") ? "1" : "0";
        assertFalse(captchaService.verify(CaptchaPurpose.LOGIN, first.captchaId().toString(), wrong));
        assertFalse(captchaService.verify(CaptchaPurpose.LOGIN, first.captchaId().toString(), correct));

        CaptchaService.CaptchaChallenge second = captchaService.issue(CaptchaPurpose.REGISTER);
        String secondAnswer = memoryStore.records.get(second.captchaId()).answer();
        assertFalse(captchaService.verify(CaptchaPurpose.LOGIN, second.captchaId().toString(), secondAnswer));
        assertFalse(captchaService.verify(CaptchaPurpose.REGISTER, second.captchaId().toString(), secondAnswer));
    }

    /** 格式错误不取出验证码，存储异常保留故障语义。 */
    @Test
    void invalidFormatDoesNotConsumeAndStorageErrorsArePropagated() {
        CaptchaService.CaptchaChallenge challenge = captchaService.issue(CaptchaPurpose.LOGIN);
        String id = challenge.captchaId().toString();
        assertFalse(captchaService.verify(CaptchaPurpose.LOGIN, id, "01"));
        assertFalse(captchaService.verify(CaptchaPurpose.LOGIN, "1-1-1-1-1", "1"));
        assertTrue(memoryStore.records.containsKey(challenge.captchaId()));
        memoryStore.fail = true;
        assertThrows(CaptchaStorageException.class, () -> captchaService.issue(CaptchaPurpose.LOGIN));
        assertThrows(CaptchaStorageException.class, () -> captchaService.verify(CaptchaPurpose.LOGIN, id, "1"));
    }

    /** 内存替身用于验证服务编排；不模拟 Redis 的并发和过期语义。 */
    private static final class MemoryStore implements CaptchaRepository {
        /** 保存测试写入的数据，便于核对副作用。 */
        private final Map<UUID, StoredCaptcha> records = new HashMap<>();
        /** 最近一次保存验证码使用的有效期。 */
        private Duration lastTtl;
        /** 启用后模拟底层操作失败。 */
        private boolean fail;
        /** 保存测试数据供后续读取，并按场景模拟失败。 */
        @Override public void save(UUID id, CaptchaPurpose purpose, String answer, Duration ttl) {
            if (fail) throw new CaptchaStorageException("存储不可用");
            lastTtl = ttl;
            records.put(id, new StoredCaptcha(purpose, answer));
        }
        /** 按标识取出并移除验证码，重放时无法再次命中。 */
        @Override public StoredCaptcha consume(UUID id) {
            if (fail) throw new CaptchaStorageException("存储不可用");
            return records.remove(id);
        }
    }
}
