package com.liveflow.core.auth.ratelimit.service;

import com.liveflow.core.auth.ratelimit.exception.LoginRateLimitExceededException;
import com.liveflow.core.auth.ratelimit.persistence.LoginRateLimitRepository;
import java.time.Duration;
import java.util.Objects;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

/** 按原样用户名申请登录额度；次数与窗口由配置指定。 */
@Service
@Profile("redis")
public class LoginRateLimitService {
    /** 负责原子占用账号登录额度。 */
    private final LoginRateLimitRepository loginRateLimitRepository;
    /** 固定计数窗口时长。 */
    private final Duration window;
    /** 单个窗口允许的最大尝试次数。 */
    private final int maxAttempts;

    /**
     * @param loginRateLimitRepository 限流仓储
     * @param windowSeconds 窗口秒数
     * @param maxAttempts 最大尝试次数
     */
    public LoginRateLimitService(LoginRateLimitRepository loginRateLimitRepository,
            @Value("${liveflow.auth.login-limit.window-seconds:60}") int windowSeconds,
            @Value("${liveflow.auth.login-limit.max-attempts:5}") int maxAttempts) {
        this.loginRateLimitRepository = Objects.requireNonNull(loginRateLimitRepository, "登录限流存储不能为空");
        if (windowSeconds < 1 || maxAttempts < 1) {
            throw new IllegalArgumentException("登录限流窗口和次数必须大于 0");
        }
        this.window = Duration.ofSeconds(windowSeconds);
        this.maxAttempts = maxAttempts;
    }

    /**
     * 申请一次登录额度；用户名应事先通过核心规则校验。
     * @param username 保留原始大小写的用户名
     * @throws LoginRateLimitExceededException 当前窗口额度耗尽
     */
    public void check(String username) {
        long waitMillis = loginRateLimitRepository.tryAcquire(username, window, maxAttempts);
        if (waitMillis > 0) {
            // Retry-After 使用整数秒，向上取整避免客户端等待不足。
            long waitSeconds = Math.ceilDiv(waitMillis, 1000L);
            throw new LoginRateLimitExceededException(Math.max(waitSeconds, 1));
        }
    }
}
