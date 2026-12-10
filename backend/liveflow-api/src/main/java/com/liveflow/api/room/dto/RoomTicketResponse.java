package com.liveflow.api.room.dto;

/**
 * 房间 WebSocket Ticket 签发响应。Ticket 是短期凭证，不应记录原文或放入连接 URL。
 * @param ticket 一次性 Ticket 原文
 * @param expiresInSeconds 从 Redis 写入时开始计算的有效秒数
 */
public record RoomTicketResponse(String ticket, long expiresInSeconds) {
    /** @return 不包含 Ticket 原文的字符串 */
    @Override
    public String toString() {
        return "RoomTicketResponse[expiresInSeconds=" + expiresInSeconds + "]";
    }
}
