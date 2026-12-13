package com.liveflow.api.room.websocket.room;

import com.liveflow.api.room.websocket.connection.WebSocketConnection;
import com.liveflow.api.room.websocket.subscription.RedisRoomSubscriptionManager;
import com.liveflow.api.room.websocket.subscription.RoomChannelListener;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 一个本地房间对应一代 Redis 订阅和一个虚拟线程。
 * 成员变化、频道确认和退订决定共用房间锁。等待时释放锁，网络操作始终在锁外。
 *
 * <p>例如同一房间同时来了两位观众，首位成员启动订阅线程，两位观众各自在自己的连接线程中等待。
 *
 * <p>收到频道确认后唤醒所有等待者，每位观众分别写出自己的认证响应。
 *
 * <p>最后一位离开时，已确认的订阅可以暂时保留。若保留期内有人加入，沿用当前订阅。
 *
 * <p>一旦进入 RETIRING，后来者只能等待旧房间移除，再从注册表取得新房间。
 */
final class LocalRoom implements RoomChannelListener {
    /** 等待确认 → 订阅有效 → 正在退订 → 已移除。断线时 ACTIVE 回到 SUBSCRIBING 等待重新确认。 */
    private enum State { SUBSCRIBING, ACTIVE, RETIRING, CLOSED }

    private static final Logger log = LoggerFactory.getLogger(LocalRoom.class);
    /** 首次订阅和断线重连各自等待确认的时长，单位为纳秒，所有成员共用本轮期限。 */
    private static final long CONFIRM_TIMEOUT = Duration.ofSeconds(5).toNanos();
    private final UUID roomId;
    private final RedisRoomSubscriptionManager subscriber;
    /** 最后一个成员离开后，已确认的订阅可以继续保留的时长。 */
    private final long emptyDelayNanos;
    /** 本实例的房间索引。清理时同时匹配房间 ID 和当前对象，避免误删同名的新房间。 */
    private final Map<UUID, LocalRoom> rooms;
    /** 按连接 ID 保存已登记成员。Redis 回调可并发遍历，能否入队由各连接的状态决定。 */
    private final Map<String, WebSocketConnection> members = new ConcurrentHashMap<>();
    /** 每个房间独立加锁，保证成员变化和是否开始退订的判断在同一把锁下完成。 */
    private final ReentrantLock lock = new ReentrantLock();
    /** 进房线程等待订阅确认或旧房间退出，房间线程等待成员变化。被唤醒后各自重新检查条件。 */
    private final Condition changed = lock.newCondition();
    /** 首位成员登记成功后才启动，负责本次订阅直到退订结束。 */
    private final Thread worker;

    // Redis 消息回调只读状态和并发成员表，不需要等待进房线程。
    private volatile State state = State.SUBSCRIBING;
    /** 本轮订阅确认的截止时间。后续进房不会延长等待期限。 */
    private long confirmDeadline;
    /** 最后一位成员离开的单调时钟读数，仅在已确认且无人时用于计算剩余保留时间。 */
    private long emptySince;

    /**
     * 创建房间时只准备线程，避免在注册表锁内访问 Redis。
     *
     * @param roomId 本地房间和 Redis 频道共用的房间标识
     * @param subscriber 负责注册和移除当前房间的频道监听器
     * @param delay 已确认订阅在空房后继续保留的时长
     * @param rooms 当前实例共享的房间索引，退订结束时从中移除自身
     */
    LocalRoom(UUID roomId, RedisRoomSubscriptionManager subscriber, Duration delay, Map<UUID, LocalRoom> rooms) {
        this.roomId = roomId;
        this.subscriber = subscriber;
        this.emptyDelayNanos = delay.toNanos();
        this.rooms = rooms;
        this.worker = Thread.ofVirtual().name("room-redis-" + roomId).unstarted(this::run);
    }

    /**
     * 登记与关闭只能按房间锁、连接锁的顺序执行。旧房间退订期间不能复用其监听器。
     *
     * <p>先登记成员再等待确认，使房间线程能区分仍有观众等待与所有观众都已离开。
     *
     * @param binding 由 Ticket 兑换得到的房间身份
     * @param connection 正在鉴权的连接
     * @param deadline 当前观众等待进房的截止时间，基于 System.nanoTime()
     * @return 登记成功返回 true。旧房间已关闭或连接不能再登记时返回 false
     * @throws InterruptedException 等待旧房间退出时被中断
     * @throws RoomSubscribeException 等待旧房间退出超过本次进房期限
     */
    boolean register(RoomTicketBinding binding, WebSocketConnection connection, long deadline)
            throws InterruptedException {
        lock.lock();
        try {
            // 旧监听器正在移除。等待期间释放房间锁，让退订线程能完成最后的清理。
            while (state == State.RETIRING) {
                awaitChange(deadline);
            }
            if (state == State.CLOSED) {
                return false;
            }
            // 若首位观众在登记前已关闭，尚未启动的线程不会执行 finally，需要在这里移除空房间。
            if (!connection.tryJoin(binding)) {
                if (worker.getState() == Thread.State.NEW) {
                    rooms.remove(roomId, this);
                    state = State.CLOSED;
                }
                return false;
            }
            // 先完成身份绑定和成员登记，再启动线程，避免确认回调到达时成员表仍为空。
            members.put(connection.connectionId(), connection);
            if (worker.getState() == Thread.State.NEW) {
                confirmDeadline = System.nanoTime() + CONFIRM_TIMEOUT;
                worker.start();
            }
            changed.signalAll();
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 每位观众单独限时等待。断线时就绪状态会撤销，唤醒后必须再次检查。
     *
     * @param connection 已登记到当前房间的连接
     * @param deadline 与登记阶段共用的进房截止时间
     * @return 当前订阅已确认时返回 true，等待期间连接已关闭时返回 false
     * @throws InterruptedException 获取房间锁或等待确认时被中断
     * @throws RoomSubscribeException 等待超时，或房间在确认之前开始退出
     */
    boolean awaitReady(WebSocketConnection connection, long deadline) throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (state == State.SUBSCRIBING && !connection.isClosed()) {
                awaitChange(deadline);
            }
            if (connection.isClosed()) {
                return false;
            }
            if (!isActive()) {
                throw new RoomSubscribeException("房间订阅未能完成");
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 调用方持有房间锁。等待时释放锁，醒来后重新持锁，沿用原截止时间以免反复唤醒延长等待。
     *
     * @param deadline 调用方指定的单调时钟截止时间，单位为纳秒
     * @throws RoomSubscribeException 检查时等待期限已过
     * @throws InterruptedException 等待状态变化时被中断
     */
    private void awaitChange(long deadline) throws InterruptedException {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
            throw new RoomSubscribeException("等待 Redis 房间订阅超时");
        }
        changed.awaitNanos(remaining);
    }

    /**
     * 移除指定连接。仅当最后一个成员真正离开时开始计时，重复离开不会刷新保留时间。
     *
     * <p>已确认的空房由房间线程负责计时，连接线程可以立即继续清理。
     *
     * @param connectionId 要移除的 WebSocket 连接 ID，同一用户的其他连接不受影响
     */
    void leave(String connectionId) {
        lock.lock();
        try {
            if (members.remove(connectionId) != null && members.isEmpty()) {
                emptySince = System.nanoTime();
                // 只有已确认的订阅值得保留。无人等待的未确认订阅立即作废。
                if (state == State.SUBSCRIBING) {
                    state = State.RETIRING;
                }
            }
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * 一个线程完整负责注册、等待、退订。注册晚返回时仍会清理原监听器。
     *
     * <p>监听器注册成功只说明注册调用已返回。Redis 的确认可能在调用返回之前或之后到达，
     * 因此由 onSubscribed 更新状态，房间线程只根据当前状态决定继续等待还是清理。
     *
     * <p>注册抛异常时也会尝试退订，因为底层可能已经登记了部分监听信息。
     */
    private void run() {
        try {
            subscriber.subscribe(roomId, this);
            awaitRetirement();
        } catch (InterruptedException stopped) {
            // 停机时退出等待，仍需执行退订。
        } catch (RuntimeException failure) {
            log.warn("房间 {} 订阅失败", roomId, failure);
        } finally {
            lock.lock();
            try {
                state = State.RETIRING;
                changed.signalAll();
            } finally {
                lock.unlock();
            }
            // 断线后持续无法重新确认时，结束旧连接，避免保留无法接收弹幕的观众。
            for (WebSocketConnection member : members.values()) {
                member.stopSending();
            }
            Thread.interrupted(); // 清除停机中断标记，以便 Redis 客户端能完成清理。
            try {
                subscriber.unsubscribe(roomId, this);
            } finally {
                lock.lock();
                try {
                    rooms.remove(roomId, this);
                    state = State.CLOSED;
                    changed.signalAll();
                } finally {
                    lock.unlock();
                }
            }
        }
    }

    /**
     * 订阅确认超时和连续空房时间分别计算。有人重新进入后，下次从最后一次离开起计时。
     *
     * <p>等待确认时使用房间自己的截止时间。有成员且订阅正常时一直等待状态变化，不定时轮询。
     *
     * <p>空房时只等待剩余保留时间。超时后在锁内决定退订，避免刚有新成员加入就撤掉订阅。
     *
     * @throws RoomSubscribeException 本轮订阅未能按时确认
     * @throws InterruptedException 停机时房间线程被中断
     */
    private void awaitRetirement() throws InterruptedException {
        lock.lock();
        try {
            while (state == State.SUBSCRIBING || state == State.ACTIVE) {
                if (state == State.SUBSCRIBING) {
                    awaitChange(confirmDeadline);
                } else if (!members.isEmpty()) {
                    changed.await();
                } else {
                    long remaining = emptyDelayNanos - (System.nanoTime() - emptySince);
                    if (remaining <= 0) {
                        state = State.RETIRING;
                        return;
                    }
                    changed.awaitNanos(remaining);
                }
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * 接收 Redis 的首次订阅或重连确认。忽略迟到和重复的确认，防止已退订的房间重新生效。
     *
     * <p>一次确认可能同时满足多个连接的等待条件，因此唤醒全部等待者。
     *
     * <p>每条连接醒来后仍需判断自身是否已经关闭。
     */
    @Override
    public void onSubscribed() {
        lock.lock();
        try {
            // 确认与超时可能同时发生，不能仅凭房间线程还没退出就接受过期确认。
            if (state == State.SUBSCRIBING && System.nanoTime() - confirmDeadline < 0) {
                state = State.ACTIVE;
                changed.signalAll();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * 撤销已确认状态并重新计时。保留现有成员，等待底层客户端恢复订阅。
     *
     * <p>重复的断线通知不会再次延长确认时间。若一直没有收到新确认，房间线程超时后进入清理流程。
     */
    void onConnectionLost() {
        lock.lock();
        try {
            if (state == State.ACTIVE) {
                state = State.SUBSCRIBING;
                confirmDeadline = System.nanoTime() + CONFIRM_TIMEOUT;
                changed.signalAll();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * 订阅有效时把同一条弹幕分发到本地成员各自的队列。回调线程不负责网络发送。
     *
     * <p>遍历成员期间允许并发进出房间。刚离开的连接可能仍在本次遍历中，由连接再次检查状态。
     *
     * @param payload 一条完整的弹幕 JSON，暂不解析或合批
     */
    @Override
    public void onMessage(String payload) {
        if (isActive()) {
            for (WebSocketConnection member : members.values()) {
                member.offerMessage(payload);
            }
        }
    }

    /**
     * 停机时跳过空房保留期。未启动的房间直接移除，已启动的房间由工作线程完成退订。
     *
     * <p>房间已在退订时不再次中断，避免打断正在进行的移除操作。调用方在释放锁后单独等待线程退出。
     */
    void stop() {
        lock.lock();
        try {
            if (state != State.CLOSED && state != State.RETIRING) {
                state = State.RETIRING;
                changed.signalAll();
                if (worker.getState() == Thread.State.NEW) {
                    rooms.remove(roomId, this);
                    state = State.CLOSED;
                } else {
                    worker.interrupt();
                }
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * 限时等待房间线程退出。未启动的线程无需等待，超时返回 false。
     *
     * @param timeout 停机流程留给当前房间的剩余等待时长
     * @return 无需启动或线程已退出时返回 true
     * @throws InterruptedException 等待方被中断
     */
    boolean awaitExit(Duration timeout) throws InterruptedException {
        return worker.getState() == Thread.State.NEW || worker.join(timeout);
    }

    /** 返回房间 ID，供停机时定位未及时退出的线程。 */
    UUID id() {
        return roomId;
    }

    /** 只有当前订阅已确认且尚未进入退订流程时才允许广播。 */
    boolean isActive() {
        return state == State.ACTIVE;
    }

    /** 返回本实例已登记的连接数，包括尚未写出认证响应的连接。 */
    int size() {
        return members.size();
    }

    /** 复制成员列表供调用方查看，后续成员增删不会修改已返回的列表。 */
    List<WebSocketConnection> snapshot() {
        return List.copyOf(members.values());
    }
}
