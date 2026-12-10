package com.liveflow.core.room.ticket.exception;

/** Ticket 用例的业务错误；存储故障由独立的存储异常表示。 */
public final class RoomTicketFailure extends RuntimeException {
    /** Ticket 无法签发或兑换的业务原因。 */
    public enum Code {
        /** Ticket 格式错误、不存在、已过期或已使用。 */
        TICKET_INVALID,
        /** 目标房间不存在。 */
        ROOM_NOT_FOUND,
        /** 多次生成的 Ticket 摘要均已存在。 */
        TICKET_UNAVAILABLE
    }

    private final Code code;

    /** @param code 供调用方识别的错误类型 */
    public RoomTicketFailure(Code code) {
        super(code.name());
        this.code = code;
    }

    /** @return Ticket 业务错误码 */
    public Code code() {
        return code;
    }
}
