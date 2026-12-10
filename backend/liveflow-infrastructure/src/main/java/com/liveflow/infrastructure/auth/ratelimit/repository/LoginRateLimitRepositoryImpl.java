package com.liveflow.infrastructure.auth.ratelimit.repository;

import com.liveflow.core.auth.ratelimit.exception.LoginRateLimitStorageException;
import com.liveflow.core.auth.ratelimit.persistence.LoginRateLimitRepository;
import com.liveflow.infrastructure.auth.ratelimit.dao.LoginRateLimitRedis;
import java.time.Duration;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Repository;

/** 基于 Redis 的登录限流仓储，负责构造账号 Key 并解释脚本结果。 */
@Repository
@Profile("redis")
public class LoginRateLimitRepositoryImpl implements LoginRateLimitRepository {
    private static final String KEY_PREFIX = "liveflow:auth:login-limit:account:";
    private final LoginRateLimitRedis loginRateLimitRedis;

    /** @param loginRateLimitRedis 执行 Redis Lua 的组件 */
    public LoginRateLimitRepositoryImpl(LoginRateLimitRedis loginRateLimitRedis) {
        this.loginRateLimitRedis = loginRateLimitRedis;
    }

    @Override
    public long tryAcquire(String username, Duration window, int maxAttempts) {
        Long result;
        try {
            result = loginRateLimitRedis.execute(KEY_PREFIX + username, window.toSeconds(), maxAttempts);
        } catch (DataAccessException failure) {
            // 脚本可能已经执行但响应丢失，结果未知时不得继续登录。
            throw new LoginRateLimitStorageException("登录限流存储不可用", failure);
        }
        if (result == null || result < 0) {
            throw new LoginRateLimitStorageException("无法确认登录限流结果");
        }
        return result;
    }
}
