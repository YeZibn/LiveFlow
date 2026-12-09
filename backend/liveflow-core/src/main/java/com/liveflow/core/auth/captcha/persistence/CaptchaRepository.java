package com.liveflow.core.auth.captcha.persistence;

import com.liveflow.core.auth.captcha.model.CaptchaPurpose;
import com.liveflow.core.auth.captcha.exception.CaptchaStorageException;

import java.time.Duration;
import java.util.UUID;

/** 验证码共享存储接口，具体实现负责设置有效期和原子消费。 */
public interface CaptchaRepository {
    /**
     * 保存验证码及其有效期；已有相同 ID 时不得覆盖。
     * @param captchaId 题目唯一标识
     * @param purpose 题目适用的操作
     * @param answer 正确答案
     * @param ttl 从写入时开始计算的有效时长
     * @throws CaptchaStorageException 存储失败、ID 已存在或无法确认写入结果
     */
    void save(UUID captchaId, CaptchaPurpose purpose, String answer, Duration ttl);

    /**
     * 原子读取并删除一道验证码；后续无论答案是否正确，题目都已失效。
     * @param captchaId 题目唯一标识
     * @return 题目存在时返回记录；不存在、已过期或已消费时返回 null
     * @throws CaptchaStorageException 存储故障或记录格式损坏
     */
    StoredCaptcha consume(UUID captchaId);

    /**
     * 后端内部保存的验证码信息，不应直接作为 HTTP 响应。
     * @param purpose 签发时指定的用途
     * @param answer 正确答案
     */
    record StoredCaptcha(CaptchaPurpose purpose, String answer) {
        /** @return 不包含验证码内容的字符串，避免日志泄漏答案 */
        @Override
        public String toString() {
            return "StoredCaptcha[redacted]";
        }
    }
}
