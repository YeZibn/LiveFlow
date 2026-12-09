package com.liveflow.core.room.persistence;

import com.liveflow.core.room.exception.RoomFailure;
import com.liveflow.core.room.model.Room;
import java.util.UUID;

/** 房间持久化契约，核心层不依赖具体数据库技术。 */
public interface RoomRepository {
    /**
     * 保存新房间，插入与回读由实现保证在同一事务内完成。
     * @param roomId 新生成的对外房间 UUID
     * @param ownerUserId 房主账号 ID
     * @param title 已校验并规范化的房间标题
     * @return 数据库实际保存的房间
     * @throws RoomFailure 房主已有房间、UUID 冲突或存储失败
     */
    Room create(UUID roomId, long ownerUserId, String title);

    /**
     * 根据对外 UUID 查询房间。
     * @param roomId 房间 UUID
     * @return 房间存在时返回模型，不存在时返回 null
     * @throws RoomFailure 存储不可用或记录无法还原
     */
    Room findByRoomId(UUID roomId);
}
