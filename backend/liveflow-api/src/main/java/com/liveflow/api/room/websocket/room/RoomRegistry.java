package com.liveflow.api.room.websocket.room;

import com.liveflow.api.room.websocket.connection.WebSocketConnection;
import com.liveflow.api.room.websocket.subscription.RedisRoomSubscriptionManager;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import jakarta.annotation.PreDestroy;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * 只索引本实例的房间。每个房间独立等待订阅和空房回收，跨房间不共享网络锁。
 *
 * <p>连接索引按 WebSocket 连接 ID 查找单条连接，这里按房间 ID 查找一组成员。
 *
 * <p>成员登记和订阅确认由对应的 LocalRoom 负责，注册表只协调房间的创建、查找与停机。
 */
@Component
@Profile("mysql & redis")
public class RoomRegistry {
    private static final Logger log = LoggerFactory.getLogger(RoomRegistry.class);
    /** 同一个房间 ID 在本实例只对应一个当前房间，退订结束前仍保留索引。 */
    private final Map<UUID, LocalRoom> rooms = new ConcurrentHashMap<>();
    private final RedisRoomSubscriptionManager subscriber;
    private final Duration emptyRoomDelay;
    private boolean stopping;

    /** 从配置读取空房保留时间，默认在最后一人离开后保留已确认订阅 30 秒。 */
    @Autowired
    public RoomRegistry(RedisRoomSubscriptionManager subscriber,
            @Value("${liveflow.room.websocket.empty-room-retire-delay-ms:30000}") long delayMillis) {
        this(subscriber, Duration.ofMillis(delayMillis));
    }

    /**
     * 设置空房保留时间并注册断线通知。传入零表示最后一人离开后立即开始回收。
     *
     * @param subscriber 本实例共享的 Redis 房间订阅管理器
     * @param emptyRoomDelay 已确认订阅的空房保留时长
     * @throws IllegalArgumentException 保留时长为负数
     */
    public RoomRegistry(RedisRoomSubscriptionManager subscriber, Duration emptyRoomDelay) {
        if (emptyRoomDelay.isNegative()) {
            throw new IllegalArgumentException("空房保留时间不能小于 0");
        }
        this.subscriber = subscriber;
        this.emptyRoomDelay = emptyRoomDelay;
        subscriber.setConnectionLostCallback(this::onConnectionLost);
    }

    /**
     * 同一房间只启动一次订阅。遇到正在退订的旧房间，等它移除后再获取新房间。
     * 重试与订阅确认共用当前观众的等待期限，不会因一个人超时而取消其他人的等待。
     *
     * <p>连接登记成功后，即便等待确认失败也可能已在成员表中。调用方应在退出时根据绑定的房间 ID 离房。
     *
     * @param binding Ticket 绑定的用户、会话和房间信息
     * @param connection 等待加入房间的连接
     * @param timeout 等待旧房间移除和新订阅确认的总时长
     * @return 订阅确认后返回 true，连接关闭、无法登记或等待被中断时返回 false
     * @throws RoomSubscribeException 订阅失败、等待超时或房间服务正在停止
     */
    public boolean join(RoomTicketBinding binding, WebSocketConnection connection, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        UUID roomId = binding.roomId();
        try {
            while (!connection.isClosed()) {
                LocalRoom room = getOrCreate(roomId);
                if (room.register(binding, connection, deadline)) {
                    return room.awaitReady(connection, deadline);
                }
                // 登记失败可能是旧房间刚好退出，也可能是连接超时。只有仍能登记的连接才重新查找房间。
                if (!connection.canJoin()) {
                    return false;
                }
            }
            return false;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * 仅创建和停机快照互斥。所有网络调用均由房间自己的线程执行。
     *
     * @param roomId 目标房间 ID
     * @return 已存在的房间或新建的未启动房间，正在退订的旧房间也可能被返回
     * @throws RoomSubscribeException 服务已开始停机
     */
    private synchronized LocalRoom getOrCreate(UUID roomId) {
        if (stopping) {
            throw new RoomSubscribeException("房间服务正在停止");
        }
        return rooms.computeIfAbsent(roomId, id -> new LocalRoom(id, subscriber, emptyRoomDelay, rooms));
    }

    /**
     * 按连接 ID 移除成员。房间已经回收或连接重复离开时无需处理。
     *
     * @param roomId 连接登记时绑定的房间 ID
     * @param connectionId 本次退出的连接 ID
     */
    public void leave(UUID roomId, String connectionId) {
        LocalRoom room = rooms.get(roomId);
        if (room != null) {
            room.leave(connectionId);
        }
    }

    /** Lettuce 负责重连。再次收到确认之前，新连接不能收到 authenticated。 */
    private void onConnectionLost() {
        for (LocalRoom room : rooms.values()) {
            room.onConnectionLost();
        }
    }

    /** 判断本实例是否没有登记成员。空房保留期内 Redis 订阅仍可能有效。 */
    public boolean isEmpty(UUID roomId) {
        return getConnectionCount(roomId) == 0;
    }

    /** 统计本实例已登记的连接，包含等待确认的连接，同一用户的多个连接分别计数。 */
    public int getConnectionCount(UUID roomId) {
        LocalRoom room = rooms.get(roomId);
        return room == null ? 0 : room.size();
    }

    /** 返回当前成员的只读列表。列表中的连接仍可能继续鉴权或关闭。 */
    public List<WebSocketConnection> snapshot(UUID roomId) {
        LocalRoom room = rooms.get(roomId);
        return room == null ? List.of() : room.snapshot();
    }

    /** 判断当前房间是否已收到订阅确认。断线后要等再次确认才恢复为 true。 */
    public boolean hasActiveSubscription(UUID roomId) {
        LocalRoom room = rooms.get(roomId);
        return room != null && room.isActive();
    }

    /**
     * 停机时不再等待空房保留期。先通知所有房间，再限时等待各自的退订操作。
     *
     * <p>获取快照和禁止新建房间在同一段同步代码中完成。释放注册表锁后才通知各房间停止，
     * 防止一个房间的退订操作阻塞整个注册表。所有线程共享五秒等待时间。
     */
    @PreDestroy
    public void shutdown() {
        List<LocalRoom> active;
        synchronized (this) {
            stopping = true;
            active = List.copyOf(rooms.values());
        }
        for (LocalRoom room : active) {
            room.stop();
        }
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        for (LocalRoom room : active) {
            try {
                if (!room.awaitExit(Duration.ofNanos(Math.max(0, deadline - System.nanoTime())))) {
                    log.warn("房间线程未及时退出 {}", room.id());
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
