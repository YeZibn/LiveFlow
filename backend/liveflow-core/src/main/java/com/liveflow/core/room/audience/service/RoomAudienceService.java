package com.liveflow.core.room.audience.service;

import com.liveflow.core.room.audience.exception.RoomSubscribeException;
import com.liveflow.core.room.audience.model.LocalRoom;
import com.liveflow.core.room.audience.subscription.RoomSubscriber;
import com.liveflow.core.room.connection.model.WebSocketConnection;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

/**
 * 本实例的观众索引与订阅入口。首位观众注册频道，最后一位离开立即退订。
 * 只在修改成员关系、替换确认信号时锁住单个房间。等待和网络调用一律在锁外执行。
 */
@Service
@Profile("mysql & redis")
public class RoomAudienceService {
    /** 记录频道注册和回收异常，不输出消息正文。 */
    private static final Logger log = LoggerFactory.getLogger(RoomAudienceService.class);
    /** 首次确认或断线恢复的最长等待秒数，重复断线不会延长等待。 */
    private static final int CONFIRM_SECONDS = 5;
    /** 每个房间只保留一代监听器，退订结束后才释放索引。 */
    private final Map<UUID, LocalRoom> rooms = new ConcurrentHashMap<>();
    /** 外部频道订阅能力。 */
    private final RoomSubscriber roomSubscriber;
    /** 与房间创建共用服务锁，避免停机快照漏掉新建的房间。 */
    private boolean stopping;

    /** 注册实例级断线通知，底层负责重连和重新注册频道。 */
    public RoomAudienceService(RoomSubscriber roomSubscriber) {
        this.roomSubscriber = roomSubscriber;
        roomSubscriber.setConnectionLostCallback(this::onConnectionLost);
    }

    /**
     * 登记观众并等待注册与频道确认。多个加入者共享结果，单个等待者超时不取消其他人的等待。
     * 已绑定身份的连接由连接服务在 finally 中离房，包括注册失败和等待中断的情况。
     *
     * @param binding 已核验的房间身份
     * @param connection 当前连接
     * @param timeout 等待旧房退订和本轮确认共用的时间预算
     * @return 连接关闭或鉴权期限已过时返回 false
     * @throws RoomSubscribeException 频道不可用、等待超时或服务停机
     */
    public boolean join(RoomTicketBinding binding, WebSocketConnection connection, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        LocalRoom room;
        boolean firstMember;
        while (true) {
            room = getOrCreate(binding.roomId());
            CompletableFuture<Void> retirement;
            synchronized (room) {
                retirement = room.retirement();
                if (retirement == null) {
                    firstMember = room.members().isEmpty();
                    if (!connection.tryJoin(binding)) {
                        if (firstMember) {
                            room.beginRetirement();
                            removeRoom(room);
                        }
                        return false;
                    }
                    room.add(connection);
                    break;
                }
            }
            // 同频道旧监听器尚在移除。等待完成后重新获取，不能复用旧对象。
            await(retirement, deadline);
        }

        if (firstMember) {
            subscribe(room);
        }
        await(room.registration(), deadline);
        // 即使确认已到达，也不能放行因注册阻塞而超过本次进房期限的连接。
        while (!connection.isClosed()) {
            if (deadline - System.nanoTime() <= 0) {
                throw new RoomSubscribeException("等待房间订阅超时");
            }
            CompletableFuture<Void> confirmation;
            synchronized (room) {
                if (room.retirement() != null) {
                    throw new RoomSubscribeException("房间订阅已停止");
                }
                if (room.isReady()) {
                    return true;
                }
                confirmation = room.confirmation();
            }
            // 唤醒后重新检查当前代次，避免断线前完成的旧信号放行新连接。
            await(confirmation, deadline);
        }
        return false;
    }

    /** 只在创建和停机之间互斥，不持有此锁注册频道。 */
    private synchronized LocalRoom getOrCreate(UUID roomId) {
        if (stopping) {
            throw new RoomSubscribeException("房间服务正在停止");
        }
        return rooms.computeIfAbsent(roomId, LocalRoom::new);
    }

    /** 首个连接线程负责注册。注册抛错时通知所有等待者，下一代房间可重新尝试。 */
    private void subscribe(LocalRoom room) {
        watchConfirmation(room, room.confirmation());
        try {
            RoomSubscriber.Subscription subscription = roomSubscriber.subscribe(
                    room.roomId(), () -> confirm(room), message -> broadcast(room, message));
            room.registration().complete(subscription);
        } catch (RuntimeException failure) {
            room.registration().completeExceptionally(failure);
            throw new RoomSubscribeException("注册房间频道失败", failure);
        }
    }

    /** 回调可能早于注册返回。只有登记和确认都完成时 isReady 才返回 true。 */
    private void confirm(LocalRoom room) {
        synchronized (room) {
            if (room.retirement() == null) {
                room.confirmation().complete(null);
            }
        }
    }

    /** 断线只撤销就绪，不丢弃已有成员。重连后由各频道自己的确认恢复。 */
    private void onConnectionLost() {
        for (LocalRoom room : rooms.values()) {
            synchronized (room) {
                if (room.retirement() == null && room.confirmation().isDone()
                        && !room.confirmation().isCompletedExceptionally()) {
                    room.resetConfirmation();
                    watchConfirmation(room, room.confirmation());
                }
            }
        }
    }

    /**
     * 利用共享超时调度器，无需每个房间常驻线程。恢复失败时即使没有新观众等待，
     * 也要终止旧连接。实际清理在一次性的虚拟线程上执行，不阻塞定时器。
     */
    private void watchConfirmation(LocalRoom room, CompletableFuture<Void> confirmation) {
        confirmation.orTimeout(CONFIRM_SECONDS, TimeUnit.SECONDS).whenComplete((ignored, failure) -> {
            if (failure instanceof TimeoutException) {
                Thread.startVirtualThread(() -> retire(room, confirmation));
            }
        });
    }

    /** 等待时使用剩余预算。中断标志交给连接退出流程处理。 */
    private void await(CompletableFuture<?> result, long deadline) {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
            throw new RoomSubscribeException("等待房间订阅超时");
        }
        try {
            result.get(remaining, TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new RoomSubscribeException("等待房间订阅被中断", interrupted);
        } catch (ExecutionException | TimeoutException failure) {
            throw new RoomSubscribeException("房间频道未能确认", failure);
        }
    }

    /** 只向当前已确认的本地房间交付消息，单个连接的 READY 检查由连接自己完成。 */
    private void broadcast(LocalRoom room, String message) {
        if (!room.isReady()) {
            return;
        }
        for (WebSocketConnection connection : room.members()) {
            connection.offerMessage(message);
        }
    }

    /** 最后一人离开时在锁内占有退订权，释放房间锁后再调用外部组件。 */
    public void leave(UUID roomId, String connectionId) {
        LocalRoom room = rooms.get(roomId);
        if (room == null) {
            return;
        }
        synchronized (room) {
            if (!room.remove(connectionId) || !room.members().isEmpty() || room.retirement() != null) {
                return;
            }
            room.beginRetirement();
        }
        unsubscribe(room);
    }

    /** 超时只处理对应的确认代次。停机传入 null，直接结束所有剩余连接。 */
    private void retire(LocalRoom room, CompletableFuture<Void> expected) {
        synchronized (room) {
            if (room.retirement() != null || (expected != null && room.confirmation() != expected)) {
                return;
            }
            room.beginRetirement();
        }
        try {
            for (WebSocketConnection connection : room.members()) {
                connection.stopSending();
            }
        } finally {
            unsubscribe(room);
        }
    }

    /** 注册仍在执行时保留清理回调，迟到的句柄同样需要注销。 */
    private void unsubscribe(LocalRoom room) {
        room.confirmation().completeExceptionally(new RoomSubscribeException("订阅已结束"));
        room.registration().whenComplete((subscription, failure) -> {
            try {
                if (subscription != null) {
                    subscription.unsubscribe();
                }
            } catch (RuntimeException error) {
                log.warn("房间 {} 退订失败", room.roomId(), error);
            } finally {
                removeRoom(room);
            }
        });
    }

    /** 先移除本代索引，再唤醒等待创建新房间的连接。 */
    private void removeRoom(LocalRoom room) {
        rooms.remove(room.roomId(), room);
        room.retirement().complete(null);
    }

    /** 已登记的本地观众数，包含尚未写出认证响应的成员。 */
    public int getConnectionCount(UUID roomId) {
        LocalRoom room = rooms.get(roomId);
        return room == null ? 0 : room.members().size();
    }

    /** 本实例是否没有该房间的观众。 */
    public boolean isEmpty(UUID roomId) {
        return getConnectionCount(roomId) == 0;
    }

    /** 返回只读成员快照，连接自身状态仍可能变化。 */
    public List<WebSocketConnection> snapshot(UUID roomId) {
        LocalRoom room = rooms.get(roomId);
        return room == null ? List.of() : List.copyOf(room.members());
    }

    /** 当前频道是否已完成本轮确认。断线后立即返回 false。 */
    public boolean hasActiveSubscription(UUID roomId) {
        LocalRoom room = rooms.get(roomId);
        return room != null && room.isReady();
    }

    /** 停止接纳新成员，释放仍未由连接退出流程移除的监听器。 */
    @PreDestroy
    public void shutdown() {
        List<LocalRoom> active;
        synchronized (this) {
            stopping = true;
            active = List.copyOf(rooms.values());
        }
        for (LocalRoom room : active) {
            retire(room, null);
        }
    }
}
