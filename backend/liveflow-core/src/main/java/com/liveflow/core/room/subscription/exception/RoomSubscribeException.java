package com.liveflow.core.room.subscription.exception;

/**
 * 房间 Redis 订阅失败或等待订阅确认超时。
 */
public final class RoomSubscribeException extends RuntimeException {
    /** 记录订阅等待超时或服务停止等失败原因。 */
    public RoomSubscribeException(String message) {
        super(message);
    }

    /** 保留底层异常，便于排查订阅失败原因。 */
    public RoomSubscribeException(String message, Throwable cause) {
        super(message, cause);
    }
}
