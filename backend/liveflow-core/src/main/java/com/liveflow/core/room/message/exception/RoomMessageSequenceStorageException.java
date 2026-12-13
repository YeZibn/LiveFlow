package com.liveflow.core.room.message.exception;

/** 房间弹幕序号存储不可用或无法确认结果。 */
public final class RoomMessageSequenceStorageException extends RuntimeException {
    /** @param message 错误说明 */
    public RoomMessageSequenceStorageException(String message) { super(message); }

    /**
     * @param message 错误说明
     * @param cause 底层存储异常
     */
    public RoomMessageSequenceStorageException(String message, Throwable cause) { super(message, cause); }
}
