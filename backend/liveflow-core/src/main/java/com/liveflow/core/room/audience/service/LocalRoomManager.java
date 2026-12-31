package com.liveflow.core.room.audience.service;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import com.liveflow.core.room.audience.exception.RoomSubscribeException;
import com.liveflow.core.room.audience.model.LocalRoom;
import com.liveflow.core.room.audience.subscription.RoomSubscriber;
import com.liveflow.core.room.connection.model.RoomConnection;

/**
 * 本实例的房间成员与频道订阅管理器。
 *
 * <p>首位观众进入房间时创建 {@link LocalRoom} 并订阅对应频道；
 * 所有进房者均在锁外等待订阅确认完成后再放行；
 * 最后一位观众离开时移除房间并退订对应频道。
 */
@Service
@Profile("mysql & redis")
public class LocalRoomManager {

    /** 等待房间频道订阅确认的最长时长。 */
    private static final Duration SUBSCRIBE_TIMEOUT = Duration.ofSeconds(5);

    /** 按房间 ID 索引本实例当前存在在线观众的房间。 */
    private final Map<UUID, LocalRoom> localRooms = new ConcurrentHashMap<>();

    /** 房间频道订阅抽象，由基础设施层实现。 */
    private final RoomSubscriber roomSubscriber;

    /**
     * 创建本地房间管理器。
     *
     * @param roomSubscriber 房间频道订阅服务
     */
    public LocalRoomManager(RoomSubscriber roomSubscriber) {
        this.roomSubscriber = Objects.requireNonNull(roomSubscriber, "房间订阅服务不能为空");
    }

    /**
     * 将连接加入指定房间，并等待频道订阅确认完成。
     *
     * <p>若房间尚不存在，则由首位进入的连接在 {@code compute} 锁外发起订阅；
     * 后续并发进入的连接共享同一个确认信号一起等待。
     *
     * @param roomConnection 已完成鉴权身份绑定的连接
     * @param roomId         目标房间 ID
     * @throws RoomSubscribeException 订阅失败、超时或等待被中断
     */
    public void joinRoom(RoomConnection roomConnection, UUID roomId) {
        Objects.requireNonNull(roomConnection, "房间连接不能为空");
        Objects.requireNonNull(roomId, "房间 ID 不能为空");

        // lambda 内无法修改普通局部 boolean，用单元素数组带出是否为首位观众
        boolean[] isFirst = {false};

        // 在 compute 锁内仅执行纯内存操作：查/建房间并登记成员，直接接住本次房间引用
        LocalRoom localRoom = localRooms.compute(roomId, (id, existing) -> {
            LocalRoom target = existing;
            if (target == null) {
                target = new LocalRoom(id);
                isFirst[0] = true;
            }
            target.joinRoom(roomConnection);
            return target;
        });

        // 在 compute 锁外发起外部订阅，避免网络操作阻塞 Map 哈希桶
        if (isFirst[0]) {
            try {
                roomSubscriber.subscribe(
                        roomId,
                        localRoom::markSubscribed,
                        payload -> broadcast(localRoom, payload)
                );
            } catch (RuntimeException failure) {
                // 通知可能同时在等待同一个信号的并发进房者一起失败退出
                localRoom.failSubscribed(failure);
                throw new RoomSubscribeException("房间订阅失败", failure);
            }
        }

        // 无论是否首位，均在锁外等待频道订阅确认（失败或超时由调用方 finally 执行离房）
        localRoom.awaitSubscribed(SUBSCRIBE_TIMEOUT);
    }

    /**
     * 将连接从指定房间移除；若房间已无在线观众，则删除房间并退订频道。
     *
     * @param roomConnection 目标连接
     * @param roomId         目标房间 ID
     */
    public void leaveRoom(RoomConnection roomConnection, UUID roomId) {
        Objects.requireNonNull(roomConnection, "房间连接不能为空");
        Objects.requireNonNull(roomId, "房间 ID 不能为空");

        // 用单元素数组带出是否为最后一位离开的观众
        boolean[] isLast = {false};

        // 原子移除成员；若房间已空则返回 null，ConcurrentHashMap 会同时删除该房间
        localRooms.computeIfPresent(roomId, (id, existing) -> {
            existing.leaveRoom(roomConnection);
            if (existing.isEmpty()) {
                isLast[0] = true;
                return null;
            }
            return existing;
        });

        // 在 computeIfPresent 锁外执行外部退订操作
        if (isLast[0]) {
            roomSubscriber.unsubscribe(roomId);
        }
    }

    /**
     * 向本机房间内的全部成员投递单条实时弹幕（运行在消息分发线程上）。
     *
     * <p>注意：不得在此处直接调用 {@link RoomConnection#sendText(String)}，
     * 必须通过各连接的有界待发队列交由连接专属虚拟线程串行写出。
     *
     * @param localRoom 目标本地房间
     * @param payload   已校验的单条弹幕 JSON
     */
    private void broadcast(LocalRoom localRoom, String payload) {
        // TODO：下一步接入单连接有界队列后，遍历 localRoom.membersView() 调用 connection.offer(payload)
    }
}