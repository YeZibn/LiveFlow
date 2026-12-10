package com.liveflow.core.room.ticket.model;

import java.util.Objects;
import java.util.UUID;

/**
 * 房间连接 Ticket 绑定的服务端信息。
 *
 * <p>Ticket 兑换时使用账号 ID、登录会话 ID 和房间 ID 复查连接资格；
 * 该对象只保存在服务端，不包含浏览器持有的 Ticket 原文。
 * @param userId 申请连接的账号 ID
 * @param sessionId 申请时的登录会话 ID
 * @param roomId 允许进入的房间 UUID
 */
public record RoomTicketBinding(long userId, UUID sessionId, UUID roomId) {
    /** 创建时保证绑定的账号与标识有效。 */
    public RoomTicketBinding {
        if (userId <= 0) {
            throw new IllegalArgumentException("账号 ID 必须大于 0");
        }
        Objects.requireNonNull(sessionId, "会话 ID 不能为空");
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
    }
}
