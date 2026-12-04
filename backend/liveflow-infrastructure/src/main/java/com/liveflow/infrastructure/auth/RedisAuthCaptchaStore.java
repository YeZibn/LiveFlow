package com.liveflow.infrastructure.auth;

import com.liveflow.core.auth.AuthFailure;
import com.liveflow.core.auth.captcha.AuthCaptchaStore;
import com.liveflow.core.auth.captcha.CaptchaPurpose;
import java.time.Duration;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

import static com.liveflow.core.auth.AuthFailure.Code.AUTH_SERVICE_UNAVAILABLE;

/** 在共享业务 Redis 中保存并原子消费算术验证码。 */
@Repository
public class RedisAuthCaptchaStore implements AuthCaptchaStore {

    private static final String KEY_PREFIX = "liveflow:auth:captcha:";

    private final StringRedisTemplate redis;

    /** @param redis 认证业务共用的 Redis 客户端 */
    public RedisAuthCaptchaStore(StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public void save(UUID captchaId, CaptchaPurpose purpose, String answer, Duration ttl) {
        Boolean stored;
        try {
            stored = redis.opsForValue().setIfAbsent(key(captchaId), purpose.value() + ":" + answer, ttl);
        } catch (DataAccessException failure) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
        if (!Boolean.TRUE.equals(stored)) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
    }

    @Override
    public StoredCaptcha consume(UUID captchaId) {
        String raw;
        try {
            raw = redis.opsForValue().getAndDelete(key(captchaId));
        } catch (DataAccessException failure) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
        if (raw == null) {
            return null;
        }
        int separator = raw.indexOf(':');
        if (separator <= 0 || separator >= raw.length() - 1) {
            throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        }
        String purposeValue = raw.substring(0, separator);
        String answer = raw.substring(separator + 1);
        CaptchaPurpose purpose = switch (purposeValue) {
            case "login" -> CaptchaPurpose.LOGIN;
            case "register" -> CaptchaPurpose.REGISTER;
            default -> throw new AuthFailure(AUTH_SERVICE_UNAVAILABLE);
        };
        return new StoredCaptcha(purpose, answer);
    }

    private static String key(UUID captchaId) {
        return KEY_PREFIX + captchaId;
    }
}
