package com.liveflow.api.auth.http;

import com.liveflow.core.auth.captcha.model.CaptchaPurpose;
import com.liveflow.core.auth.captcha.persistence.CaptchaRepository;
import java.time.Duration;
import java.util.UUID;

/** 为已有账号接口测试提供有效验证码；一次性消费行为由验证码链路测试单独验证。 */
final class TestCaptchaStore implements CaptchaRepository {
    /** 限制验证码可用于哪一种业务操作。 */
    private final CaptchaPurpose purpose;
    /** 记录调用次数，检查失败路径是否产生额外操作。 */
    int consumes;
    /** 设置测试验证码的用途与初始状态。 */
    TestCaptchaStore(CaptchaPurpose purpose) { this.purpose = purpose; }
    /** 该替身只提供固定答案，忽略签发写入。 */
    @Override public void save(UUID id, CaptchaPurpose purpose, String answer, Duration ttl) {}
    /** 统计消费调用并按预设用途返回固定答案，不模拟一次性删除。 */
    @Override public StoredCaptcha consume(UUID id) { consumes++; return new StoredCaptcha(purpose, "1"); }
}
