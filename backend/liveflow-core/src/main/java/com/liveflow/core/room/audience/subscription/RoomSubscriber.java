package com.liveflow.core.room.audience.subscription;

import java.util.UUID;
import java.util.function.Consumer;

/** 房间频道的外部操作。一轮注册对应一个独立句柄，业务层无需保存 Redis 监听器。 */
public interface RoomSubscriber {
    /** 共享订阅连接断开时通知本实例撤销就绪状态。 */
    void setConnectionLostCallback(Runnable callback);

    /**
     * 注册房间监听器。确认可以早于方法返回，重连后同一监听器可再次收到确认。
     * 注册失败由实现清理残留监听器。
     *
     * @param roomId 房间标识
     * @param onSubscribed 当前频道确认事件
     * @param onMessage 单条弹幕的原始 JSON
     * @return 仅能移除本次监听器的句柄
     */
    Subscription subscribe(UUID roomId, Runnable onSubscribed, Consumer<String> onMessage);

    /** 只操作本次注册，重复关闭没有副作用。 */
    interface Subscription {
        /** 停用回调并注销监听器。 */
        void unsubscribe();
    }
}
