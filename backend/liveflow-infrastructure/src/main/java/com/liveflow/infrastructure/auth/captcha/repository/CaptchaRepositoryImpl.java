package com.liveflow.infrastructure.auth.captcha.repository;

import com.liveflow.core.auth.captcha.model.CaptchaPurpose;
import com.liveflow.core.auth.captcha.exception.CaptchaStorageException;
import com.liveflow.core.auth.captcha.persistence.CaptchaRepository;
import java.time.Duration;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import com.liveflow.infrastructure.auth.captcha.dao.CaptchaRedis;
import org.springframework.stereotype.Repository;

/** 使用共享 Redis 保存并一次性消费验证码，支持跨实例签发和校验。 */
@Repository
@Profile("redis")
public class CaptchaRepositoryImpl implements CaptchaRepository {
    /** 完整 Key 示例：liveflow:auth:captcha:550e8400-e29b-41d4-a716-446655440000。 */
    private static final String KEY_PREFIX = "liveflow:auth:captcha:";
    /** 执行验证码写入与原子取出。 */
    private final CaptchaRedis captchaRedis;

    /** @param captchaRedis 字符串 Redis 客户端 */
    public CaptchaRepositoryImpl(CaptchaRedis captchaRedis) {
        this.captchaRedis = captchaRedis;
    }

    /** 使用 SET NX 与有效期参数原子写入，避免覆盖已有题目或写入永久键。 */
    @Override
    public void save(UUID captchaId, CaptchaPurpose purpose, String answer, Duration ttl) {
        // 固定格式，例如 LOGIN:17；答案只保留到题目过期或消费。
        String value = purpose.name() + ":" + answer;
        Boolean saved;
        try {
            saved = captchaRedis.setIfAbsent(key(captchaId), value, ttl);
        } catch (DataAccessException failure) {
            // 网络中断时无法保证 Redis 没有执行写入，不能向客户端确认签发成功。
            throw new CaptchaStorageException("验证码存储不可用", failure);
        }
        // false 为 ID 已存在；null 为无法确认执行结果，两者都不能视为成功。
        if (!Boolean.TRUE.equals(saved)) {
            throw new CaptchaStorageException("无法确认验证码写入结果");
        }
    }

    /** 使用 Redis GETDEL 原子读取并删除，确保并发请求最多一个取得该题。 */
    @Override
    public StoredCaptcha consume(UUID captchaId) {
        String value;
        try {
            value = captchaRedis.getAndDelete(key(captchaId));
        } catch (DataAccessException failure) {
            // 操作可能已执行但响应丢失，调用方不能假定题目仍可使用。
            throw new CaptchaStorageException("验证码存储不可用", failure);
        }
        if (value == null) {
            // 不存在、过期和已消费统一返回 null。
            return null;
        }
        int separator = value.indexOf(':');
        if (separator <= 0 || separator == value.length() - 1) {
            throw new CaptchaStorageException("验证码存储记录格式无效");
        }
        String purposeText = value.substring(0, separator);
        String answer = value.substring(separator + 1);
        CaptchaPurpose purpose;
        try {
            purpose = CaptchaPurpose.valueOf(purposeText);
        } catch (IllegalArgumentException failure) {
            // 未知用途表示存储记录损坏，不当作用户答错。
            throw new CaptchaStorageException("验证码存储记录用途无效", failure);
        }
        return new StoredCaptcha(purpose, answer);
    }

    /**
     * @param captchaId 题目 ID
     * @return 对应的 Redis Key
     */
    private String key(UUID captchaId) {
        return KEY_PREFIX + captchaId;
    }
}
