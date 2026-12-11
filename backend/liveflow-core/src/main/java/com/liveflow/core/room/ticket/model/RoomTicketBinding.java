package com.liveflow.core.room.ticket.model;

import java.util.Objects;
import java.util.UUID;

/** 服务端保存的 Ticket 绑定信息，不包含客户端持有的 Ticket 原文。 */
public record RoomTicketBinding(long userId, UUID sessionId, UUID roomId) {
    public RoomTicketBinding {
        if (userId <= 0) {
            throw new IllegalArgumentException("用户 ID 必须大于 0");
        }
        Objects.requireNonNull(sessionId, "会话 ID 不能为空");
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
    }
}
