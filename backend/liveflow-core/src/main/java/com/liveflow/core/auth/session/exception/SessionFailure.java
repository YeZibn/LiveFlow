package com.liveflow.core.auth.session.exception;

/** 认证会话用例的业务异常，供后续 HTTP 层映射状态码和错误响应。 */
public final class SessionFailure extends RuntimeException {
    /** 会话用例的失败分类。 */
    public enum Code {
        /** 请求中没有提供认证凭证。 */
        AUTH_REQUIRED,
        /** 凭证无效，或对应会话已失效、被替换、到期。 */
        AUTH_SESSION_INACTIVE,
        /** 会话存储不可用，或无法确认存储操作的结果。 */
        AUTH_SERVICE_UNAVAILABLE
    }

    /** 供调用方分类处理的错误码。 */
    private final Code code;

    /** @param code 调用方可识别的失败分类 */
    public SessionFailure(Code code) {
        super(code.name());
        this.code = code;
    }

    /**
     * @param code 调用方可识别的失败分类
     * @param cause 导致当前失败的底层异常
     */
    public SessionFailure(Code code, Throwable cause) {
        super(code.name(), cause);
        this.code = code;
    }

    /** @return 会话业务错误码 */
    public Code code() {
        return code;
    }
}
