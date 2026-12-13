package com.liveflow.api.room.websocket;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * 按房间查找本实例中已登记的连接，供 Redis 消息回调批量投递。
 *
 * <p>Handler 按连接 ID 管理从握手到关闭的整个生命周期。这里仅索引已加入房间的连接，
 * 两处引用同一个 WebSocketConnection，共用状态和队列。房间成员数不代表全局在线人数。
 */
@Component
@Profile("mysql & redis")
public class RoomConnections {
    /** 房间 ID →（连接 ID → 本机连接）。 */
    private final ConcurrentMap<UUID, ConcurrentMap<String, WebSocketConnection>> rooms = new ConcurrentHashMap<>();

    /**
     * 登记已鉴权连接。相同房间的加入和移除通过外层 compute 协调，
     * 避免最后一个连接离开时误删刚加入的连接。
     * @param roomId 服务端确认的房间 ID
     * @param connection 本实例的 WebSocket 连接对象
     */
    public void join(UUID roomId, WebSocketConnection connection) {
        // 将创建成员表和加入连接放在一次更新中，与同房间的离开操作互斥。
        rooms.compute(roomId, (key, members) -> {
            ConcurrentMap<String, WebSocketConnection> current = members;
            if (current == null) {
                current = new ConcurrentHashMap<>();
            }
            current.put(connection.connectionId(), connection);
            return current;
        });
    }

    /**
     * 从指定房间移除连接，房间在本机为空时删除空集合；允许重复清理。
     * @param roomId 连接所属房间
     * @param connectionId WebSocket 连接 ID
     */
    public void leave(UUID roomId, String connectionId) {
        rooms.computeIfPresent(roomId, (key, members) -> {
            members.remove(connectionId);
            if (members.isEmpty()) {
                // computeIfPresent 收到 null 会删除外层房间条目，避免保留空成员表。
                return null;
            }
            return members;
        });
    }

    /**
     * 获取当前实例房间连接的不可修改快照。
     * 并发增删时不保证严格的瞬时视图，快照生成后连接也可能已经断开。
     * @param roomId 房间 ID
     * @return 本机连接快照，无连接时为空列表
     */
    public List<WebSocketConnection> snapshot(UUID roomId) {
        ConcurrentMap<String, WebSocketConnection> members = rooms.get(roomId);
        if (members == null) {
            return List.of();
        }
        // 只复制连接引用，后续广播仍能看到每条连接最新的状态。
        return List.copyOf(members.values());
    }

    /**
     * 将一条 Redis 房间消息投递给本实例该房间的连接队列。
     * 未 READY 或已经关闭的连接会自行丢弃；不执行 WebSocket 网络发送。
     * @param roomId Redis 频道对应的房间 ID
     * @param payload Redis 中的一条弹幕 JSON
     */
    public void offerToRoom(UUID roomId, String payload) {
        java.util.Objects.requireNonNull(roomId, "房间 ID 不能为空");
        java.util.Objects.requireNonNull(payload, "房间消息不能为空");
        for (WebSocketConnection connection : snapshot(roomId)) {
            // 快照生成后连接仍可能关闭，连接对象会再次检查自身状态。
            connection.offerMessage(payload);
        }
    }
}
