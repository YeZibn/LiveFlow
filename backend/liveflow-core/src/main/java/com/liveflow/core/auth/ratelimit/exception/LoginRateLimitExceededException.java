package com.liveflow.core.auth.ratelimit.exception;

/** 账号在当前窗口中已达到登录尝试次数上限。 */
public final class LoginRateLimitExceededException extends RuntimeException {
    /** 客户端再次尝试前应等待的秒数。 */
    private final long retryAfterSeconds;

    /** @param retryAfterSeconds 建议等待的秒数 */
    public LoginRateLimitExceededException(long retryAfterSeconds) {
        super("登录尝试过于频繁");
        this.retryAfterSeconds = retryAfterSeconds;
    }

    /** @return 建议等待的秒数 */
    public long retryAfterSeconds() {
        return retryAfterSeconds;
    }
}
