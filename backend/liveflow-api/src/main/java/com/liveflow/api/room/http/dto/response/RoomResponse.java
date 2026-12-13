package com.liveflow.api.room.http.dto.response;

import com.liveflow.core.room.model.Room;
import java.time.Instant;
import java.util.UUID;

/**
 * 对外房间摘要，不返回数据库内部主键或房主账号 ID。
 * @param roomId 对外房间标识，用于跨实例定位同一房间
 * @param title 房间标题
 * @param createdAt 业务创建时间
 */
public record RoomResponse(UUID roomId, String title, Instant createdAt) {
    /**
     * @param room 已保存房间
     * @return 可交付浏览器的房间摘要
     */
    public static RoomResponse from(Room room) {
        return new RoomResponse(room.roomId(), room.title(), room.createdAt());
    }
}
