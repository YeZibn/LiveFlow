package com.liveflow.api.auth.exception;

/**
 * 客户端提交的验证码无法通过校验，或取题用途不是支持的值。
 * 由 CaptchaExceptionHandler 统一转换为 400 错误响应。
 */
public final class CaptchaInvalidException extends RuntimeException {}
