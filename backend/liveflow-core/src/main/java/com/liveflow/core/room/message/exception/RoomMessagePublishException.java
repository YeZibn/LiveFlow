package com.liveflow.core.room.message.exception;

/** 弹幕发布失败或发布结果未知。 */
public final class RoomMessagePublishException extends RuntimeException {
    /** 仅在可以确认尚未调用消息发送时使用 NOT_SENT，其余不确定情况使用 UNKNOWN。 */
    public enum Code {
        /** 可以确定尚未发送。 */
        NOT_SENT,
        /** 发布结果不确定，不能据此断定消息丢失。 */
        UNKNOWN
    }

    /** 供调用方分类处理的错误码。 */
    private final Code code;

    /**
     * @param code 发布结果类型
     * @param message 错误说明
     * @param cause 底层原因
     */
    public RoomMessagePublishException(Code code, String message, Throwable cause) {
        super(message, cause);
        this.code = code;
    }

    /** @return 发布结果类型 */
    public Code code() { return code; }
}
