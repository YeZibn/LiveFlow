package com.liveflow.core.room.audience.subscription;

import java.util.UUID;
import java.util.function.Consumer;

/** 房间频道订阅抽象：按房间 ID 对称执行订阅与退订，隔离底层 Redis 监听实现。 */
public interface RoomSubscriber {
    /**
     * 订阅指定房间频道。确认回调可能早于方法返回；注册失败时实现需清理残留监听器。
     *
     * @param roomId       房间标识
     * @param onSubscribed 当前频道确认事件
     * @param onMessage    单条弹幕的原始 JSON
     */
    void subscribe(UUID roomId, Runnable onSubscribed, Consumer<String> onMessage);

    /**
     * 退订指定房间频道并停用对应回调（重复调用无副作用）。
     *
     * @param roomId 房间标识
     */
    void unsubscribe(UUID roomId);
}
