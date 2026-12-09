package com.liveflow.core.auth.ratelimit.persistence;

import java.time.Duration;

/** 登录账号限流的共享存储契约。 */
public interface LoginRateLimitRepository {
    /**
     * 原子尝试占用一次登录额度。
     * @param username 已校验且保留大小写的用户名
     * @param window 固定窗口长度
     * @param maxAttempts 窗口内最大尝试次数
     * @return 0 表示已占额；正数表示超限需等待的毫秒数
     */
    long tryAcquire(String username, Duration window, int maxAttempts);
}
