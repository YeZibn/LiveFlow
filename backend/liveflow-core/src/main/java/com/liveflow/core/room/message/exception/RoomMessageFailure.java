package com.liveflow.core.room.message.exception;

/** 弹幕提交校验中可预期的业务错误。 */
public class RoomMessageFailure extends RuntimeException {
    /** 当前阶段支持的业务错误类型。 */
    public enum Code { INVALID_CONTENT, ROOM_NOT_FOUND }

    private final Code code;

    /** @param code 可供接口层映射的错误类型 */
    public RoomMessageFailure(Code code) {
        super(code.name());
        this.code = code;
    }

    /** @return 业务错误类型 */
    public Code code() { return code; }
}
