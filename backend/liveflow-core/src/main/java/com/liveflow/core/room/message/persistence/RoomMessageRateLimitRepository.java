package com.liveflow.core.room.message.persistence;

import java.time.Duration;

/** 弹幕账号冷却仓储，负责原子申请发送资格。 */
public interface RoomMessageRateLimitRepository {
    /**
     * 申请一次发送资格；成功后同一账号在冷却期内不能再次申请成功。
     * @param userId 发送者账号 ID
     * @param cooldown 成功申请后的冷却时长
     * @return 成功为 true，账号仍在冷却中为 false
     * @throws com.liveflow.core.room.message.exception.RoomMessageRateLimitStorageException 存储不可用或结果未知
     */
    boolean tryAcquire(long userId, Duration cooldown);
}
