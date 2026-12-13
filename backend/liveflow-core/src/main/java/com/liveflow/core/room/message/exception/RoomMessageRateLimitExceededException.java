package com.liveflow.core.room.message.exception;

/** 账号仍在弹幕发送冷却期，接口层将其转换为 HTTP 429。 */
public final class RoomMessageRateLimitExceededException extends RuntimeException {
    /** 表示账号仍在发送冷却期，客户端应延后再次提交。 */
    public RoomMessageRateLimitExceededException() {
        super("账号发送弹幕过于频繁");
    }
}
