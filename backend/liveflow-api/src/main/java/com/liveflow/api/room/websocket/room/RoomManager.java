package com.liveflow.api.room.websocket.room;

import com.liveflow.api.room.websocket.connection.WebSocketConnection;
import com.liveflow.api.room.websocket.subscription.RedisRoomSubscriptionManager;

import java.util.Objects;
import java.util.UUID;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * 协调本实例的房间成员变更和 Redis 订阅生命周期。
 * 首个成员登记前等待订阅确认，后续成员共享订阅，最后一个成员离开时取消订阅。
 *
 * <p>同一房间的加入和离开必须串行。加入时先取分段锁，订阅确认后才短暂获取连接锁。
 * 关闭时先释放连接锁再调用 leave，避免反向持锁等待。消息广播无需获取分段锁。
 */
@Component
@Profile("mysql & redis")
public class RoomManager {

    /**
     * 固定的分段锁数量。
     *
     * <p>锁在组件创建时一次性初始化，运行期间不删除或替换。
     */
    private static final int ROOM_LOCK_COUNT = 64;

    /** 保存本实例按房间分组的连接。 */
    private final RoomMemberRegistry memberRegistry;

    /** 管理共享的 Redis 频道监听器。 */
    private final RedisRoomSubscriptionManager subscriptionManager;

    /**
     * 固定数量的分段锁。
     *
     * <p>相同 roomId 始终映射到同一把锁。
     * 每把锁可能同时负责多个房间。
     */
    private final Object[] roomLocks = new Object[ROOM_LOCK_COUNT];

    /**
     * 初始化固定数量的锁，整个实例生命周期内复用。
     * @param memberRegistry 本地房间成员注册表
     * @param subscriptionManager Redis 房间订阅管理器
     */
    public RoomManager(
            RoomMemberRegistry memberRegistry,
            RedisRoomSubscriptionManager subscriptionManager
    ) {
        this.memberRegistry = Objects.requireNonNull(memberRegistry, "房间成员注册表不能为空");
        this.subscriptionManager = Objects.requireNonNull(subscriptionManager, "Redis 房间订阅管理器不能为空");

        for (int index = 0; index < roomLocks.length; index++) {
            roomLocks[index] = new Object();
        }
    }

    /**
     * 将已通过 Ticket 身份检查的连接加入本实例房间。
     *
     * <p>如果本实例尚未订阅目标房间，先创建 Redis 订阅，
     * 等待订阅确认后，再将连接登记到本机房间。
     *
     * <p>如果本实例已经有该房间的订阅，
     * 当前连接复用已有监听器。
     *
     * <p>订阅等待期间连接可能已经关闭。
     * {@link WebSocketConnection#joinIfAuthenticated(UUID, Runnable)}
     * 会再次检查连接状态；关闭的连接不会被登记。
     *
     * <p>成功登记后仍需由连接管理器写出 authenticated，再调用 markReady 允许弹幕入队。
     *
     * @param roomId 服务端 Ticket 绑定的房间 ID
     * @param connection 当前 WebSocket 连接对象
     * @return 连接成功登记到房间时返回 {@code true}；
     *         连接已经结束或已登记时返回 {@code false}
     * @throws IllegalStateException Redis 订阅失败或等待超时
     */
    public boolean join(
            UUID roomId,
            WebSocketConnection connection
    ) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        Objects.requireNonNull(connection, "WebSocket 连接不能为空");

        Object roomLock = getRoomLock(roomId);
        synchronized (roomLock) {
            // 复用已确认的订阅。等待 Redis 时不占用连接状态锁。
            subscriptionManager.subscribe(roomId);

            /*
             * 登记与连接关闭使用 WebSocketConnection 自己的锁协调。
             * 回调只修改本机内存集合，不执行 Redis 或网络操作。
             */
            boolean joined = connection.joinIfAuthenticated(
                    roomId,
                    () -> memberRegistry.add(roomId, connection)
            );

            /*
             * 订阅等待期间连接可能关闭。
             * 如果没有连接成功加入该房间，移除刚才建立的订阅。
             */
            if (!joined && memberRegistry.isEmpty(roomId)) {
                subscriptionManager.unsubscribe(roomId);
            }

            return joined;
        }
    }

    /**
     * 将连接从本实例房间移除。
     *
     * <p>如果移除后该房间在本实例没有剩余连接，
     * 删除房间监听器并取消 Redis 订阅。
     *
     * <p>该方法允许重复调用。
     * 同一房间的加入和离开使用同一把分段锁协调，
     * 避免最后一个连接离开时误取消新连接需要的订阅。
     *
     * @param roomId 连接所属房间
     * @param connectionId WebSocket 连接 ID
     */
    public void leave(
            UUID roomId,
            String connectionId
    ) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        Objects.requireNonNull(connectionId, "连接 ID 不能为空");

        Object roomLock = getRoomLock(roomId);
        synchronized (roomLock) {
            memberRegistry.remove(roomId, connectionId);

            // 检查和取消必须在同一临界区内，避免误取消刚加入的连接所需的订阅。
            if (memberRegistry.isEmpty(roomId)) {
                subscriptionManager.unsubscribe(roomId);
            }
        }
    }

    /**
     * 根据房间 ID 选择固定的分段锁。
     *
     * <p>同一 roomId 始终选择同一把锁。
     * 不同 roomId 可能选择同一把锁。
     *
     * @param roomId 房间 ID
     * @return 该房间对应的分段锁
     */
    private Object getRoomLock(UUID roomId) {
        int index = Math.floorMod(
                roomId.hashCode(),
                roomLocks.length
        );

        return roomLocks[index];
    }
}
