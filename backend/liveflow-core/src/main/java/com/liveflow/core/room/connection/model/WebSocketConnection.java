package com.liveflow.core.room.connection.model;

import com.liveflow.core.room.connection.queue.WebSocketMessageQueue;
import com.liveflow.core.room.connection.transport.WebSocketTransport;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 一条连接的身份、通道、消息队列和状态。状态变更按连接串行，锁内不等待网络。
 * 连接服务和房间成员表引用同一个对象，关闭后仍保留绑定信息供离房使用。
 */
public final class WebSocketConnection {
    /** 首帧只允许提交一次，身份绑定后还需写出认证确认，关闭为终态。 */
    private enum State {
        /** 握手已完成，等待认证文本。 */
        WAITING,
        /** 已提交首帧，身份尚未绑定。 */
        AUTHENTICATING,
        /** 已绑定房间，等待订阅确认和认证响应写出。 */
        JOINED,
        /** 可以接收广播并加入发送队列。 */
        READY,
        /** 当前对象已退出，不能复用。 */
        CLOSED
    }

    /** 当前连接独占的协议适配器。 */
    private final WebSocketTransport webSocketTransport;
    /** 本连接独立的有界待发队列。 */
    private final WebSocketMessageQueue webSocketMessageQueue;
    /** 基于单调时钟的鉴权截止值，避免系统时间调整影响等待。 */
    private final long authDeadlineNanos;
    /** 当前生命周期阶段。 */
    private State state = State.WAITING;
    /** 兑换成功后绑定的身份，关闭后保留供离房清理。 */
    private RoomTicketBinding binding;
    /** 只传递到达信号，首帧取走后不会在信号对象中保留 Ticket 原文。 */
    private final CountDownLatch frameReady = new CountDownLatch(1);
    /** 待连接线程取走的认证文本，读取或关闭后清除。 */
    private String firstFrame;
    /** 本对象绑定的唯一虚拟线程，启动前完成登记。 */
    private Thread worker;
    /** 最近一次收到客户端 Pong 控制帧的单调时钟读数；无锁更新，供心跳循环判活。 */
    private volatile long lastPongNanos = System.nanoTime();

    /** 从握手完成开始计算鉴权期限，首帧等待和 Ticket 兑换共用该期限。 */
    public WebSocketConnection(WebSocketTransport webSocketTransport, int capacity, Duration authTimeout) {
        this.webSocketTransport = Objects.requireNonNull(webSocketTransport);
        this.webSocketMessageQueue = new WebSocketMessageQueue(capacity);
        this.authDeadlineNanos = System.nanoTime() + authTimeout.toNanos();
    }

    /** 构造可注入写入行为的会话替身。 */
    public WebSocketTransport webSocketTransport() { return webSocketTransport; }
    /** 返回握手生成的连接标识，用于定位同一会话的后续回调。 */
    public String connectionId() { return webSocketTransport.connectionId(); }
    /** 返回该连接的有界队列，取批过程不得持有连接锁。 */
    public WebSocketMessageQueue webSocketMessageQueue() { return webSocketMessageQueue; }
    /** 查看当前待发内容的快照，不移除消息。 */
    public List<String> messageSnapshot() { return webSocketMessageQueue.snapshot(); }
    /** 首帧提交和连接关闭都会唤醒等待者，唤醒后仍需检查实际载荷。 */
    public CountDownLatch frameReady() { return frameReady; }
    /** 返回工作线程以便中断或等待退出，绑定之前为 null。 */
    public synchronized Thread worker() { return worker; }
    /** 返回已核验的账号标识，尚未绑定身份时为 null。 */
    public synchronized Long userId() { return binding == null ? null : binding.userId(); }
    /** 返回 Ticket 所属的登录会话标识，尚未绑定时为 null。 */
    public synchronized UUID sessionId() { return binding == null ? null : binding.sessionId(); }
    /** 返回已登记的房间标识，未登记时为 null，关闭后仍可用于离房。 */
    public synchronized UUID roomId() { return binding == null ? null : binding.roomId(); }
    /** 认证响应已写出且尚未关闭时才允许接收弹幕。 */
    public synchronized boolean isReady() { return state == State.READY; }
    /** 判断是否已经进入终态，底层资源可能仍在释放。 */
    public synchronized boolean isClosed() { return state == State.CLOSED; }
    /** 返回最近一次收到 Pong 的单调时钟读数。 */
    public long lastPongNanos() { return lastPongNanos; }
    /** 收到 Pong 或进入就绪态时无锁刷新存活时间戳。 */
    public void recordPong() { lastPongNanos = System.nanoTime(); }
    /** 按单调时钟计算剩余鉴权时间，非正值表示期限已到。 */
    public long remainingNanos() { return authDeadlineNanos - System.nanoTime(); }

    /** 唯一工作线程在启动前绑定，防止关闭时遗漏已经登记的连接。 */
    public synchronized void bindWorker(Thread worker) {
        if (this.worker != null) {
            throw new IllegalStateException("连接已绑定工作线程");
        }
        this.worker = worker;
    }

    /** 只接收一次认证首帧，后续提交不能替换正在核验的 Ticket。 */
    public synchronized boolean submitFrame(String payload) {
        if (state != State.WAITING || remainingNanos() <= 0) {
            return false;
        }
        firstFrame = Objects.requireNonNull(payload);
        state = State.AUTHENTICATING;
        frameReady.countDown();
        return true;
    }

    /** 取走后立即释放首帧原文，尚未提交时返回 null。 */
    public synchronized String takeFrame() {
        String payload = firstFrame;
        firstFrame = null;
        return payload;
    }

    /** 仅允许已提交首帧且仍在鉴权期限内的连接绑定身份。 */
    public synchronized boolean canJoin() {
        return state == State.AUTHENTICATING && remainingNanos() > 0;
    }

    /** 在房间锁内完成身份绑定，关闭或过期的连接不得登记。 */
    public synchronized boolean tryJoin(RoomTicketBinding binding) {
        if (!canJoin()) {
            return false;
        }
        this.binding = Objects.requireNonNull(binding);
        state = State.JOINED;
        return true;
    }

    /** 认证响应写出后才能就绪，期间退出的房间不能再次开启队列。 */
    public synchronized boolean markReady() {
        if (state != State.JOINED || webSocketMessageQueue.isClosed()) {
            return false;
        }
        state = State.READY;
        recordPong();
        return true;
    }

    /** 鉴权前和关闭后的消息直接丢弃。 */
    public synchronized boolean offerMessage(String payload) {
        return state == State.READY && webSocketMessageQueue.offer(payload);
    }

    /** 只有首次转入终态的调用者负责释放资源。 */
    public synchronized boolean markClosed() {
        if (state == State.CLOSED) {
            return false;
        }
        state = State.CLOSED;
        firstFrame = null;
        frameReady.countDown();
        return true;
    }

    /** 连接登记后启动唯一的虚拟线程。先保存引用，确保断开回调可以中断等待。 */
    public synchronized void start(Runnable task) {
        Thread thread = Thread.ofVirtual().name("room-ws-" + connectionId()).unstarted(task);
        bindWorker(thread);
        thread.start();
    }

    /** 等待首帧或关闭信号。等待不占用连接锁，已收到的首帧会立即交给调用者。 */
    public String awaitFrame() throws InterruptedException, TimeoutException {
        if (!frameReady.await(remainingNanos(), TimeUnit.NANOSECONDS)) {
            throw new TimeoutException("等待认证首帧超时");
        }
        String payload = takeFrame();
        if (payload == null) {
            throw new InterruptedException("连接已关闭");
        }
        return payload;
    }

    /** 首次关闭者清空队列并唤醒工作线程。连接线程自己退出时不需要自我中断。 */
    public boolean close() {
        if (!markClosed()) {
            return false;
        }
        webSocketMessageQueue.close();
        Thread thread = worker();
        if (thread != null && thread != Thread.currentThread()) {
            thread.interrupt();
        }
        return true;
    }

    /** 房间恢复超时，关闭已就绪连接以解除阻塞写入。进房中的连接由鉴权流程返回错误码。 */
    public void stopSending() {
        synchronized (this) {
            if (!isReady()) {
                webSocketMessageQueue.close();
                return;
            }
            close();
        }
        webSocketTransport.close(WebSocketTransport.CloseReason.SERVICE_OVERLOAD);
    }
}
