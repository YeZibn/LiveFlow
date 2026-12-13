package com.liveflow.core.room.message.exception;

/** 弹幕冷却存储不可用或无法确认操作结果，此时不能放行。 */
public final class RoomMessageRateLimitStorageException extends RuntimeException {
    /** @param message 错误说明 */
    public RoomMessageRateLimitStorageException(String message) { super(message); }

    /**
     * @param message 错误说明
     * @param cause 底层异常
     */
    public RoomMessageRateLimitStorageException(String message, Throwable cause) { super(message, cause); }
}
