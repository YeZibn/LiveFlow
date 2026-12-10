package com.liveflow.core.room.ticket.exception;

/** Ticket 存储不可用、数据损坏或无法确认操作结果。 */
public final class RoomTicketStorageException extends RuntimeException {
    /** @param message 不包含 Ticket 原文的错误说明 */
    public RoomTicketStorageException(String message) {
        super(message);
    }

    /** @param message 不包含 Ticket 原文的错误说明 @param cause 底层异常 */
    public RoomTicketStorageException(String message, Throwable cause) {
        super(message, cause);
    }
}
