package com.liveflow.core.room.ticket.exception;

/**
 * 房间 Ticket 存储异常。
 *
 * <p>用于表示存储不可用、存储记录损坏，
 * 或者无法确认保存、消费操作的执行结果。
 *
 * <p>存储异常不代表 Ticket 一定不存在。
 * 例如，消费命令可能已经在 Redis 执行，但响应在网络传输中丢失。
 */
public final class RoomTicketStorageException extends RuntimeException {
    /**
     * 创建不包含底层异常的存储异常。
     *
     * @param message 不包含 Ticket 原文的错误说明
     */
    public RoomTicketStorageException(String message) {
        super(message);
    }

    /**
     * 创建包含底层异常的存储异常。
     *
     * @param message 不包含 Ticket 原文的错误说明
     * @param cause 底层存储异常
     */
    public RoomTicketStorageException(String message, Throwable cause) {
        super(message, cause);
    }
}
