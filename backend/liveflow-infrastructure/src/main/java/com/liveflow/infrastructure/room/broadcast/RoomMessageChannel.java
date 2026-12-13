package com.liveflow.infrastructure.room.broadcast;

import java.util.UUID;

/** Redis 发布端和订阅端共用同一套频道命名规则。 */
public final class RoomMessageChannel {
    private static final String PREFIX = "liveflow:room:messages:";

    private RoomMessageChannel() {
    }

    /**
     * 频道按房间区分，同一房间的所有应用实例使用相同名称。
     *
     * @param roomId 目标房间 ID
     * @return Redis PUBLISH 和 SUBSCRIBE 使用的完整频道名
     */
    public static String of(UUID roomId) {
        return PREFIX + roomId;
    }
}
