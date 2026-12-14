package com.liveflow.infrastructure.room.subscription.redis;

import java.util.UUID;

/**
 * 按房间路由弹幕分发任务的执行器接口。
 * 同一 {@code roomId} 的任务必须按提交顺序串行执行，不同房间允许并行分发。
 */
@FunctionalInterface
public interface RoomMessageDispatcher {
    /**
     * 提交一条指定房间的弹幕分发任务。
     *
     * @param roomId 目标房间 ID
     * @param task 入队广播任务
     */
    void dispatch(UUID roomId, Runnable task);
}
