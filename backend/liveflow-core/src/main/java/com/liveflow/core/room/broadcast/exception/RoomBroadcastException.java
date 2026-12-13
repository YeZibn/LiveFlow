package com.liveflow.core.room.broadcast.exception;

/** 发布结果无法确认，部分观众可能已收到消息。 */
public final class RoomBroadcastException extends RuntimeException {
    /** @param cause 原始技术异常，保留给故障排查使用 */
    public RoomBroadcastException(Throwable cause) {
        super("无法确认房间广播结果", java.util.Objects.requireNonNull(cause));
    }
}
