package com.liveflow.core.room.audience.model;

import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.liveflow.core.room.audience.exception.RoomSubscribeException;
import com.liveflow.core.room.connection.model.RoomConnection;

/**
 * 本实例中单个房间的纯内存状态容器。
 *
 * <p>只维护本机在线成员表与一次性订阅确认信号，不直接依赖 Redis 实现。
 */
public class LocalRoom {

    /** 房间唯一标识。 */
    private final UUID roomId;

    /** 按连接 ID 索引本机当前在该房间内的全部连接。 */
    private final Map<String, RoomConnection> members = new ConcurrentHashMap<>();

    /** 等待本房间频道订阅确认完成的一次性信号。 */
    private final CompletableFuture<Void> subscribed = new CompletableFuture<>();

    /**
     * 创建本地房间对象（不访问网络、不启动线程）。
     *
     * @param roomId 房间 ID，不能为空
     */
    public LocalRoom(UUID roomId) {
        this.roomId = Objects.requireNonNull(roomId, "房间 ID 不能为空");
    }

    /**
     * 登记一个本地连接。
     *
     * @param roomConnection 待加入的连接
     */
    public void joinRoom(RoomConnection roomConnection) {
        Objects.requireNonNull(roomConnection, "房间连接不能为空");
        // 以连接 ID 为键登记，支持同一账号多标签页/多设备同时在线
        String connectionId = roomConnection.getConnectionId();
        members.put(connectionId, roomConnection);
    }

    /**
     * 移除一个本地连接。
     *
     * @param roomConnection 待移除的连接
     */
    public void leaveRoom(RoomConnection roomConnection) {
        Objects.requireNonNull(roomConnection, "房间连接不能为空");
        // 使用双参数 remove，避免误删同连接 ID 的新连接对象
        String connectionId = roomConnection.getConnectionId();
        members.remove(connectionId, roomConnection);
    }

    /**
     * 返回可并发遍历的只读成员视图（不复制集合）。
     *
     * @return 当前房间内的连接集合视图
     */
    public Collection<RoomConnection> membersView() {
        return Collections.unmodifiableCollection(members.values());
    }

    /**
     * 判断本机房间是否已无任何在线成员。
     *
     * @return 无成员时返回 {@code true}
     */
    public boolean isEmpty() {
        return members.isEmpty();
    }

    /** 收到频道确认回调时标记订阅就绪，唤醒全部等待中的进房者。 */
    public void markSubscribed() {
        subscribed.complete(null);
    }

    /**
     * 订阅注册失败时标记异常完成，通知所有等待中的进房者一并退出。
     *
     * @param failure 注册失败原因
     */
    public void failSubscribed(Throwable failure) {
        subscribed.completeExceptionally(failure);
    }

    /**
     * 在锁外等待订阅确认完成（最多等待 {@code timeout}）。
     *
     * @param timeout 最长等待时间
     * @throws RoomSubscribeException 订阅失败、超时或等待被中断
     */
    public void awaitSubscribed(Duration timeout) {
        try {
            // 阻塞等待频道确认信号，超时或异常时统一转为 RoomSubscribeException
            subscribed.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            // 保留线程中断标志，交由外层收尾逻辑感知
            Thread.currentThread().interrupt();
            throw new RoomSubscribeException("等待房间订阅被中断", interrupted);
        } catch (TimeoutException timeoutException) {
            throw new RoomSubscribeException("等待房间订阅超时", timeoutException);
        } catch (ExecutionException failure) {
            throw new RoomSubscribeException("房间订阅失败", failure.getCause());
        }
    }
}
