package com.liveflow.core.room.ticket.exception;

import java.util.Objects;

/**
 * 房间 Ticket 业务异常。
 *
 * <p>用于表示 Ticket 无效、目标房间不存在，
 * 或多次生成 Ticket 均发生冲突。
 *
 * <p>Redis 等存储故障由 {@link RoomTicketStorageException} 表示，
 * 不通过本异常伪装为 Ticket 无效。
 */
public final class RoomTicketFailure extends RuntimeException {

    /** Ticket 业务错误类型。 */
    public enum Code {
        /** Ticket 格式无效、不存在、已过期或已消费。 */
        TICKET_INVALID,

        /** Ticket 对应的目标房间不存在。 */
        ROOM_NOT_FOUND,

        /** 多次生成的 Ticket 均与已有记录冲突，无法完成签发。 */
        TICKET_UNAVAILABLE
    }

    /** 当前异常对应的业务错误类型。 */
    private final Code code;

    /**
     * 根据业务错误类型创建异常。
     *
     * <p>异常消息只包含错误类型，不包含 Ticket 原文。
     *
     * @param code Ticket 业务错误类型
     */
    public RoomTicketFailure(Code code) {
        super(Objects.requireNonNull(code, "Ticket 错误类型不能为空").name());
        this.code = code;
    }

    /**
     * 获取业务错误类型。
     *
     * @return Ticket 业务错误类型
     */
    public Code code() {
        return code;
    }
}
