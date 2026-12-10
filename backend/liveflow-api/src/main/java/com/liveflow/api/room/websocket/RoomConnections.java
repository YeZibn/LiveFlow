package com.liveflow.api.room.websocket;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketSession;

/** 当前实例的房间连接集合，不包含其他实例的连接，也不代表全局在线人数。 */
@Component
@Profile("mysql & redis")
public class RoomConnections {
    /** 房间 ID →（连接 ID → 本机连接）。 */
    private final ConcurrentMap<UUID, ConcurrentMap<String, WebSocketSession>> rooms = new ConcurrentHashMap<>();

    /**
     * 登记已鉴权连接。相同房间的加入和移除通过外层 compute 协调，
     * 避免最后一个连接离开时误删刚加入的连接。
     * @param roomId 服务端 Ticket 绑定的房间 ID
     * @param socket 本实例的 WebSocket 连接
     */
    public void join(UUID roomId, WebSocketSession socket) {
        rooms.compute(roomId, (key, members) -> {
            ConcurrentMap<String, WebSocketSession> current = members;
            if (current == null) current = new ConcurrentHashMap<>();
            current.put(socket.getId(), socket);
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
            return members.isEmpty() ? null : members;
        });
    }

    /**
     * 获取当前实例房间连接的不可修改快照。
     * 并发增删时不保证严格的瞬时视图，快照生成后连接也可能已经断开。
     * @param roomId 房间 ID
     * @return 本机连接快照，无连接时为空列表
     */
    public List<WebSocketSession> snapshot(UUID roomId) {
        ConcurrentMap<String, WebSocketSession> members = rooms.get(roomId);
        return members == null ? List.of() : List.copyOf(members.values());
    }
}
