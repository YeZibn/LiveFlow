package com.liveflow.core.room.exception;

/** 房间业务失败，后续由 HTTP 层将错误码映射为响应。 */
public final class RoomFailure extends RuntimeException {
    /** 当前阶段需要的房间错误类型。 */
    public enum Code {
        /** 标题缺失、过长或包含不允许的字符。 */
        INVALID_TITLE,
        /** 当前账号已经拥有房间。 */
        ROOM_ALREADY_EXISTS,
        /** 房间 UUID 与已有房间冲突。 */
        ROOM_ID_CONFLICT,
        /** 存储不可用或无法确认结果。 */
        STORAGE_UNAVAILABLE
    }

    /** 供调用方分类处理的错误码。 */
    private final Code code;

    /** @param code 供调用方识别的错误类型 */
    public RoomFailure(Code code) {
        super(code.name());
        this.code = code;
    }

    /** @return 房间业务错误码 */
    public Code code() {
        return code;
    }
}
