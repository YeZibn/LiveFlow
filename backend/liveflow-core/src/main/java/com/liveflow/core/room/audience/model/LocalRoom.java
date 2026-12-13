package com.liveflow.core.room.audience.model;

import com.liveflow.core.room.connection.model.WebSocketConnection;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 一代本地房间的成员和订阅状态。房间 ID 相同的两代对象不能共享状态。
 * 观众服务和订阅服务共用房间锁修改数据，广播线程只读取状态和并发成员视图。
 */
public final class LocalRoom {
    /** 断线时从 ACTIVE 回到 SUBSCRIBING，开始退订后不再接受新观众。 */
    public enum State {
        /** 首次订阅或断线后等待频道确认。 */
        SUBSCRIBING,
        /** 频道已确认，可向就绪成员分发消息。 */
        ACTIVE,
        /** 停止接纳新成员，等待本轮退订完成。 */
        RETIRING,
        /** 当前对象已退出，不能复用。 */
        CLOSED
    }

    /** 对外房间标识，同一房间重新订阅时保持不变。 */
    private final UUID id;
    /** 按连接标识而非账号标识登记本地观众。 */
    private final Map<String, WebSocketConnection> members = new ConcurrentHashMap<>();
    /** 供广播遍历的只读实时视图，避免按消息复制成员集合。 */
    private final Collection<WebSocketConnection> audience = Collections.unmodifiableCollection(members.values());
    /** 只保护当前房间，不在持锁期间执行网络操作。 */
    private final ReentrantLock lock = new ReentrantLock();
    /** 成员或订阅状态改变时唤醒等待线程。 */
    private final Condition changed = lock.newCondition();
    /** 当前生命周期阶段。 */
    private volatile State state = State.SUBSCRIBING;
    /** 本轮订阅确认的截止值，单位为单调时钟纳秒。 */
    private long confirmDeadline;
    /** 最后一位成员离开的时间，用于延迟回收。 */
    private long emptySince;
    /** 本对象绑定的唯一虚拟线程，启动前完成登记。 */
    private Thread worker;

    /** 为当前实例创建独立的房间状态，首位成员登记后才启动订阅。 */
    public LocalRoom(UUID id) {
        this.id = id;
    }

    /** 返回对外房间标识。不同订阅代次可共用同一个标识。 */
    public UUID id() { return id; }
    /** 保护本房间的成员及订阅状态，访问网络前必须释放。 */
    public ReentrantLock lock() { return lock; }
    /** 唤醒等待确认或回收的线程，调用方持有房间锁并循环核验条件。 */
    public Condition changed() { return changed; }
    /** 读取当前订阅状态。涉及多步判断和修改时需要持有房间锁。 */
    public State state() { return state; }
    /** 本轮频道确认的单调时钟截止值，单位为纳秒。 */
    public long confirmDeadline() { return confirmDeadline; }
    /** 最后一位成员移除时的单调时钟读数，仅在无人时用于计算保留时间。 */
    public long emptySince() { return emptySince; }
    /** 返回当前订阅线程，首位成员登记前为 null。 */
    public Thread worker() { return worker; }

    /** 只读实时视图。广播可直接遍历，查询快照时由调用方复制。 */
    public Collection<WebSocketConnection> members() { return audience; }

    /** 在房间锁内绑定本代唯一的订阅线程，线程由服务启动。 */
    public void bindWorker(Thread worker) {
        if (this.worker != null) {
            throw new IllegalStateException("房间已绑定订阅线程");
        }
        this.worker = worker;
    }

    /** 成员索引按连接区分，同一用户可以建立多个连接。 */
    public void add(WebSocketConnection connection) {
        members.put(connection.connectionId(), connection);
    }

    /** 只有最后一个成员实际离开时记录时间，重复离开不会延长保留期。 */
    public boolean removeAndCheckEmpty(String connectionId, long now) {
        if (members.remove(connectionId) == null || !members.isEmpty()) {
            return false;
        }
        emptySince = now;
        return true;
    }

    /** 首次订阅或断线重连时开始新一轮确认，普通观众加入不刷新期限。 */
    public void awaitingConfirmation(long deadline) {
        confirmDeadline = deadline;
        state = State.SUBSCRIBING;
    }

    /** 在房间锁内记录有效确认，随后由订阅服务唤醒等待者。 */
    public void activate() { state = State.ACTIVE; }
    /** 标记本代房间停止接纳成员，索引保留到退订清理结束。 */
    public void retire() { state = State.RETIRING; }
    /** 标记本代房间已从索引移除，后续加入需重新查找。 */
    public void close() { state = State.CLOSED; }
}
