package com.liveflow.core.room.subscription.persistence;

import com.liveflow.core.room.subscription.listener.RoomChannelListener;
import java.util.UUID;

/**
 * 管理本实例的房间频道监听器。房间负责成员关系、确认期限和空房回收，
 * 具体订阅实现负责与消息中间件交互并转发回调。
 */
public interface RoomSubscriptionRepository {

    /**
     * 注册本轮订阅。方法返回不保证频道已就绪，房间以
     * {@link RoomChannelListener#onSubscribed()} 为准。
     *
     * @param roomId 目标房间
     * @param roomChannelListener 本轮独立的监听器，后续退订时必须传回同一实例
     */
    void subscribe(UUID roomId, RoomChannelListener roomChannelListener);

    /**
     * 停用指定监听器。注册期间发生异常时也应尝试清理，避免留下旧回调。
     *
     * @param roomId 原订阅房间
     * @param roomChannelListener 注册时传入的监听器
     */
    void unsubscribe(UUID roomId, RoomChannelListener roomChannelListener);

    /**
     * 订阅连接断开时通知房间注册表撤销就绪状态，等待各频道再次确认。
     *
     * @param callback 本实例共享的断线通知方法
     */
    void setConnectionLostCallback(Runnable callback);
}
