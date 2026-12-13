package com.liveflow.core.room.ticket.model;

import java.util.Objects;
import java.util.UUID;

/**
 * 服务端保存的 Ticket 绑定信息，不包含客户端持有的 Ticket 原文。
 * @param userId 账号主键
 * @param sessionId 登录会话标识，与浏览器持有的完整凭证分开
 * @param roomId 对外房间标识，用于跨实例定位同一房间
 */
public record RoomTicketBinding(long userId, UUID sessionId, UUID roomId) {
    /** 拒绝非正用户 ID 或缺少会话、房间标识的绑定，防止兑换出不完整的身份。 */
    public RoomTicketBinding {
        if (userId <= 0) {
            throw new IllegalArgumentException("用户 ID 必须大于 0");
        }
        Objects.requireNonNull(sessionId, "会话 ID 不能为空");
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
    }
}
