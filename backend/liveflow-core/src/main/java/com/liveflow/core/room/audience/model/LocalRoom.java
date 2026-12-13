package com.liveflow.core.room.audience.model;

import com.liveflow.core.room.audience.subscription.RoomSubscriber.Subscription;
import com.liveflow.core.room.connection.model.WebSocketConnection;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 本实例中一代房间的共享数据。以房间对象本身为锁，锁内只读写内存。
 * 频道确认和注册返回顺序不固定，进房需同时取得确认和订阅句柄。
 */
public final class LocalRoom {
    /** 对外房间标识。 */
    private final UUID roomId;
    /** 按连接登记，支持同一账号多个连接。 */
    private final Map<String, WebSocketConnection> members = new ConcurrentHashMap<>();
    /** 只读实时视图，广播无需复制成员集合。 */
    private final Collection<WebSocketConnection> audience = Collections.unmodifiableCollection(members.values());
    /** 注册结束时交付句柄；注册失败时异常完成。 */
    private final CompletableFuture<Subscription> registration = new CompletableFuture<>();
    /** 断线后为下一轮确认更换信号，旧结果不能放行新连接。 */
    private CompletableFuture<Void> confirmation = new CompletableFuture<>();
    /** 非空表示已开始退订，新观众等清理结束后重新查找房间。 */
    private CompletableFuture<Void> retirement;

    /** 创建房间时不访问网络，不创建线程。 */
    public LocalRoom(UUID roomId) { this.roomId = roomId; }
    /** 房间标识。 */
    public UUID roomId() { return roomId; }
    /** 频道注册结果，只完成一次。 */
    public CompletableFuture<Subscription> registration() { return registration; }
    /** 当前一轮的确认信号，调用方持有房间锁。 */
    public CompletableFuture<Void> confirmation() { return confirmation; }
    /** 已确认的房间断线后重新等待，尚未确认的房间继续使用原信号。 */
    public void resetConfirmation() { confirmation = new CompletableFuture<>(); }
    /** 当前退订信号，未开始退出时为 null。 */
    public CompletableFuture<Void> retirement() { return retirement; }
    /** 调用方在房间锁内确定唯一的退订责任人。 */
    public void beginRetirement() { retirement = new CompletableFuture<>(); }
    /** 向只读视图登记一个连接。 */
    public void add(WebSocketConnection connection) { members.put(connection.connectionId(), connection); }
    /** 重复离开返回 false。 */
    public boolean remove(String connectionId) { return members.remove(connectionId) != null; }
    /** 可并发遍历的本地成员。 */
    public Collection<WebSocketConnection> members() { return audience; }
    /** 注册已返回且本轮已确认，退订、异常和断线期间不可广播。 */
    public synchronized boolean isReady() {
        return retirement == null && registration.isDone() && !registration.isCompletedExceptionally()
                && confirmation.isDone() && !confirmation.isCompletedExceptionally();
    }
}
