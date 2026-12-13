package com.liveflow.core.room.message.exception;

/** Kafka 消息不符合当前弹幕契约；数据库等基础设施异常不应包装为此类型。 */
public final class InvalidRoomMessageException extends RuntimeException {
    /** @param message 错误类型说明，不包含消息正文 */
    public InvalidRoomMessageException(String message) { super(message); }

    /**
     * @param message 错误类型说明
     * @param cause 原始解析异常
     */
    public InvalidRoomMessageException(String message, Throwable cause) { super(message, cause); }
}
