package com.liveflow.core.auth.captcha.exception;

/** 验证码存储不可用、数据损坏或无法确认操作结果。 */
public final class CaptchaStorageException extends RuntimeException {
    /** @param message 不包含验证码答案的错误说明 */
    public CaptchaStorageException(String message) {
        super(message);
    }

    /**
     * @param message 不包含验证码答案的错误说明
     * @param cause 底层异常
     */
    public CaptchaStorageException(String message, Throwable cause) {
        super(message, cause);
    }
}
