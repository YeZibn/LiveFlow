package com.liveflow.core.auth.captcha;

import com.liveflow.core.auth.AuthFailure;
import java.time.Duration;
import java.util.UUID;

/** 算术验证码的分布式存储端口，供多实例共享并原子消费。 */
public interface AuthCaptchaStore {

    /**
     * 写入新的算术验证码记录并设置相对有效期。
     * @param captchaId 唯一题目标识
     * @param purpose 适用入口用途
     * @param answer 期望的正整数答案字符串
     * @param ttl 相对存活时长
     * @throws AuthFailure 底层存储不可用或写入未确认
     */
    void save(UUID captchaId, CaptchaPurpose purpose, String answer, Duration ttl);

    /**
     * 原子读取并删除题目记录，确保每道题至多校验一次。
     * @param captchaId 题目标识
     * @return 命中的题目记录，不存在或已过期时返回 null
     * @throws AuthFailure 底层存储不可用或记录格式损坏
     */
    StoredCaptcha consume(UUID captchaId);

    /** 已持久化的算术验证码用途与期望答案。 */
    record StoredCaptcha(CaptchaPurpose purpose, String answer) {
        @Override
        public String toString() {
            return "StoredCaptcha[redacted]";
        }
    }
}
