package com.liveflow.api.auth.http;

import com.liveflow.core.auth.captcha.model.CaptchaPurpose;
import com.liveflow.core.auth.captcha.persistence.CaptchaRepository;
import java.time.Duration;
import java.util.UUID;

/** 为已有账号接口测试提供有效验证码；一次性消费行为由验证码链路测试单独验证。 */
final class TestCaptchaStore implements CaptchaRepository {
    private final CaptchaPurpose purpose;
    int consumes;
    TestCaptchaStore(CaptchaPurpose purpose) { this.purpose = purpose; }
    @Override public void save(UUID id, CaptchaPurpose purpose, String answer, Duration ttl) {}
    @Override public StoredCaptcha consume(UUID id) { consumes++; return new StoredCaptcha(purpose, "1"); }
}
