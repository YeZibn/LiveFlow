package com.liveflow.infrastructure.room.subscription.repository;

import com.liveflow.core.room.subscription.exception.RoomSubscribeException;
import com.liveflow.core.room.subscription.listener.RoomChannelListener;
import com.liveflow.core.room.subscription.persistence.RoomSubscriptionRepository;
import com.liveflow.infrastructure.room.subscription.dao.RoomSubscriptionRedis;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Repository;

/**
 * 将 Core 的房间订阅请求交给 Redis，隔离底层客户端异常。
 * 注册和退订使用同一个监听器对象，避免误删后来建立的同名订阅。
 */
@Repository
@Profile("mysql & redis")
public class RoomSubscriptionRepositoryImpl implements RoomSubscriptionRepository {
    /** 管理 Redis 频道监听器的注册与移除。 */
    private final RoomSubscriptionRedis roomSubscriptionRedis;

    /** 注入 Redis 频道操作组件，监听器身份在注册和移除之间保持一致。 */
    public RoomSubscriptionRepositoryImpl(RoomSubscriptionRedis roomSubscriptionRedis) {
        this.roomSubscriptionRedis = roomSubscriptionRedis;
    }

    /** 注册失败时保留原始异常，供订阅服务记录原因并清理可能已登记的监听器。 */
    @Override
    public void subscribe(UUID roomId, RoomChannelListener roomChannelListener) {
        try {
            roomSubscriptionRedis.subscribe(roomId, roomChannelListener);
        } catch (RuntimeException failure) {
            throw new RoomSubscribeException("注册房间频道失败", failure);
        }
    }

    /** Redis 层先停用回调，再有限次尝试移除监听器。 */
    @Override
    public void unsubscribe(UUID roomId, RoomChannelListener roomChannelListener) {
        try {
            roomSubscriptionRedis.unsubscribe(roomId, roomChannelListener);
        } catch (RuntimeException failure) {
            throw new RoomSubscribeException("移除房间频道失败", failure);
        }
    }

    /** 所有房间共享订阅连接，只需注册一次断线通知。 */
    @Override
    public void setConnectionLostCallback(Runnable callback) {
        roomSubscriptionRedis.setConnectionLostCallback(callback);
    }
}
