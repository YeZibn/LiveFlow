package com.liveflow.api.room.http.dto.response;

import com.liveflow.core.room.ticket.service.RoomTicketService;
import java.util.Objects;

/**
 * 房间 Ticket 签发响应。
 *
 * <p>响应中的 Ticket 是客户端后续认证 WebSocket 的一次性凭证，
 * 不应写入日志或作为普通标识传播。
 *
 * @param ticket 客户端持有的 Ticket 原文
 * @param expiresInSeconds Ticket 的有效时长，单位为秒
 */
public record RoomTicketResponse(
        String ticket,
        long expiresInSeconds
) {

    /**
     * 将业务服务的签发结果转换为 HTTP 响应对象。
     *
     * <p>签发结果在服务层使用 {@code Duration} 表示有效期；
     * HTTP 响应将其转换为秒，便于客户端读取。
     *
     * @param issued Ticket 服务返回的签发结果
     * @return 包含 Ticket 原文和有效秒数的响应对象
     */
    public static RoomTicketResponse from(
            RoomTicketService.IssuedRoomTicket issued
    ) {
        Objects.requireNonNull(issued, "Ticket 签发结果不能为空");

        return new RoomTicketResponse(
                issued.ticket().value(),
                issued.lifetime().toSeconds()
        );
    }

    /**
     * 返回不包含 Ticket 原文的字符串。
     *
     * <p>避免直接记录响应对象时，把 Ticket 凭证写入日志。
     *
     * @return 仅包含有效期的字符串
     */
    @Override
    public String toString() {
        return "RoomTicketResponse[expiresInSeconds="
                + expiresInSeconds
                + "]";
    }
}
