package com.liveflow.core.auth.session.exception;

/** 认证会话存储无法完成操作或无法确认结果。 */
public final class SessionStorageException extends RuntimeException {

    /**
     * 创建存储异常。
     * @param message 供调用方识别的错误说明
     */
    public SessionStorageException(String message) {
        super(message);
    }

    /**
     * 创建带底层原因的存储异常。
     * @param message 供调用方识别的错误说明
     * @param cause 底层存储失败原因
     */
    public SessionStorageException(String message, Throwable cause) {
        super(message, cause);
    }
}
