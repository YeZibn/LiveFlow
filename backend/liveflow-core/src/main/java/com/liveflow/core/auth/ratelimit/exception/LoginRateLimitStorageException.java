package com.liveflow.core.auth.ratelimit.exception;

/** 登录限流存储不可用，或者无法确认操作结果。 */
public final class LoginRateLimitStorageException extends RuntimeException {
    /** @param message 不包含账号敏感信息的错误说明 */
    public LoginRateLimitStorageException(String message) {
        super(message);
    }

    /**
     * @param message 不包含账号敏感信息的错误说明
     * @param cause 底层异常
     */
    public LoginRateLimitStorageException(String message, Throwable cause) {
        super(message, cause);
    }
}
