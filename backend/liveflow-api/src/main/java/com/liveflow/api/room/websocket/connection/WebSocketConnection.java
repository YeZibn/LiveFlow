package com.liveflow.api.room.websocket.connection;

import com.liveflow.api.room.websocket.message.WebSocketMessageQueue;
import com.liveflow.core.room.audience.RoomMember;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.web.socket.WebSocketSession;

/**
 * 单条连接持有自己的身份、首帧、待发队列和工作线程。
 * 连接锁只保护状态变化，网络操作和房间操作都在锁外执行。
 *
 * <p>容器线程提交认证首帧，连接线程取出首帧并完成鉴权，Redis 回调线程只向队列追加弹幕。
 *
 * <p>同一连接的状态变更由 synchronized 串行处理。需要同时操作房间和连接时，先取得房间锁，
 * 再调用连接的同步方法。关闭连接后先释放连接锁，再由工作线程离房。
 */
public final class WebSocketConnection implements RoomMember {
    /**
     * 正常顺序为等待首帧、开始鉴权、登记入房、允许接收弹幕。任一阶段均可进入 CLOSED。
     *
     * <p>WAITING 等待首帧。AUTHENTICATING 表示首帧已提交，Ticket 仍需核验。
     *
     * <p>JOINED 只表示身份已绑定，可能仍在等 Redis 确认或写出认证响应。
     *
     * <p>READY 才允许弹幕入队。CLOSED 是终态，迟到的确认不能重新开启连接。
     */
    private enum State {
        WAITING, AUTHENTICATING, JOINED, READY, CLOSED
    }

    private final WebSocketSession socket;
    /** 每条连接独占一个有界队列，慢客户端只会丢弃自己的待发弹幕。 */
    private final WebSocketMessageQueue queue;
    /** 基于单调时钟的截止时间。等待首帧和登记身份共用这一期限。 */
    private final long authDeadlineNanos;
    // 只传递一次客户端首帧，取出后释放引用，避免连接长期持有 Ticket。
    private CompletableFuture<String> firstFrame = new CompletableFuture<>();
    private State state = State.WAITING;
    /** 登记成功后保留身份信息，便于关闭时找到所属房间，无需保留 Ticket 原文。 */
    private RoomTicketBinding binding;
    /** 连接管理器启动的唯一工作线程，负责首帧鉴权和后续串行发送。 */
    private Thread worker;

    /**
     * 从创建连接开始计算首帧和 Ticket 兑换共用的时限。
     *
     * @param socket 已完成握手的底层会话
     * @param capacity 本连接最多缓存的单条弹幕数，不包含已取出的批次
     * @param authTimeout 从构建连接开始计算的鉴权时长
     * @throws IllegalArgumentException 队列容量不为正数
     */
    public WebSocketConnection(WebSocketSession socket, int capacity, Duration authTimeout) {
        this.socket = Objects.requireNonNull(socket);
        this.queue = new WebSocketMessageQueue(capacity);
        this.authDeadlineNanos = System.nanoTime() + authTimeout.toNanos();
    }

    /**
     * 管理器先登记连接再启动线程，避免关闭事件遗漏尚未启动的线程。
     *
     * <p>先保存线程引用再启动，使关闭路径能找到正在等待首帧的线程。每条连接只调用一次。
     *
     * @param lifecycle 从等待首帧到退出房间的完整处理流程
     */
    synchronized void start(Runnable lifecycle) {
        worker = Thread.ofVirtual().name("room-ws-" + connectionId()).unstarted(lifecycle);
        worker.start();
    }

    /**
     * 容器线程只投递一次首帧。重复提交或超时都按协议错误处理。
     *
     * <p>状态检查和首帧交接在同一把锁内完成，后续文本帧不能覆盖之前提交的 Ticket。
     *
     * @param payload 客户端发来的完整文本，尚未解析
     * @return 成功交给工作线程时返回 true。重复提交、连接关闭或超时均返回 false
     */
    public synchronized boolean submitFrame(String payload) {
        if (state != State.WAITING || firstFrame == null || authenticationExpired()) {
            return false;
        }
        state = State.AUTHENTICATING;
        firstFrame.complete(payload);
        return true;
    }

    /**
     * 等待时不能持有连接锁，否则容器线程无法提交首帧。
     *
     * <p>即使首帧在线程开始等待前就已提交，也能直接取得结果。等待结束后清除连接对首帧的引用。
     *
     * @return 待解析的认证文本
     * @throws InterruptedException 等待期间连接被关闭或线程被中断
     * @throws TimeoutException 在剩余鉴权时间内未收到首帧
     */
    String awaitFrame() throws InterruptedException, TimeoutException {
        try {
            long remaining = authDeadlineNanos - System.nanoTime();
            return firstFrame.get(remaining, TimeUnit.NANOSECONDS);
        } catch (ExecutionException failure) {
            throw new IllegalStateException("接收认证首帧失败", failure);
        } finally {
            synchronized (this) {
                firstFrame = null;
            }
        }
    }

    /** 检查是否已超过鉴权期限。该检查不会强制中止正在执行的 Ticket 兑换。 */
    boolean authenticationExpired() {
        return System.nanoTime() - authDeadlineNanos >= 0;
    }

    /**
     * 仅在房间锁内绑定身份。此时订阅可能仍未确认，暂不允许弹幕入队。
     *
     * @param binding 兑换 Ticket 得到的用户、登录会话及房间信息
     * @return 仍处于鉴权阶段且未超时时绑定成功，其他情况不改变原状态
     */
    @Override
    public synchronized boolean tryJoin(RoomTicketBinding binding) {
        if (!canJoin()) {
            return false;
        }
        this.binding = Objects.requireNonNull(binding);
        state = State.JOINED;
        return true;
    }

    /**
     * 只有 authenticated 写出成功后才能开始接收弹幕。
     *
     * <p>这里以服务端同步写入返回为准，协议没有额外的客户端确认帧。
     *
     * @return 从 JOINED 转入 READY 时返回 true。写入期间若已关闭，返回 false
     */
    public synchronized boolean markReady() {
        if (state != State.JOINED) {
            return false;
        }
        state = State.READY;
        return true;
    }

    /**
     * 仅 READY 状态接受弹幕。认证响应写出前到达的消息直接丢弃，不会在认证后补发。
     *
     * @param payload Redis 收到的单条弹幕 JSON
     * @return 成功入队时返回 true。队满会先淘汰最旧的一条，未就绪或队列关闭时返回 false
     */
    @Override
    public synchronized boolean offerMessage(String payload) {
        return state == State.READY && queue.offer(payload);
    }

    /**
     * 房间订阅失效时停止发送，工作线程负责离房及关闭底层连接。
     *
     * <p>关闭队列会清空待发消息并唤醒取批线程。已经开始的同步写入需要等网络调用返回。
     *
     * <p>此方法不取得房间锁，也不直接移除成员，避免由房间线程代替连接线程执行离房流程。
     */
    @Override
    public void stopSending() {
        queue.close();
    }

    /**
     * 关闭队列并中断其他线程上的等待。仅首次关闭返回 true，离房和移除索引由工作线程完成。
     *
     * <p>由工作线程自己执行清理时跳过自我中断，保留已绑定的房间信息供随后离房使用。
     *
     * @return 首次进入 CLOSED 时返回 true。重复调用返回 false，避免多个调用方同时关闭会话
     */
    public synchronized boolean markClosed() {
        if (state == State.CLOSED) {
            return false;
        }
        state = State.CLOSED;
        queue.close();
        if (worker != null && worker != Thread.currentThread()) {
            worker.interrupt();
        }
        return true;
    }

    /**
     * 停机时在连接锁外限时等待工作线程真正退出。
     *
     * @param timeout 本次还能用于等待的时长
     * @return 工作线程已退出时返回 true，等待超时返回 false
     * @throws InterruptedException 发起停机的线程在等待期间被中断
     */
    boolean awaitExit(Duration timeout) throws InterruptedException {
        return worker.join(timeout);
    }

    /** 返回底层会话，供连接管理器写入认证响应或关闭连接。 */
    public WebSocketSession socket() {
        return socket;
    }

    /** 返回本次 WebSocket 连接的 ID。同一登录会话可对应多个连接。 */
    @Override
    public String connectionId() {
        return socket.getId();
    }

    /** 供本连接的发送循环取批，广播入口统一使用 {@link #offerMessage(String)}。 */
    WebSocketMessageQueue queue() {
        return queue;
    }

    /** 返回 Ticket 绑定的用户 ID，尚未登记时返回 null。 */
    public synchronized Long userId() {
        return binding == null ? null : binding.userId();
    }

    /** 返回签发 Ticket 时的登录会话 ID，尚未登记时返回 null。 */
    public synchronized UUID sessionId() {
        return binding == null ? null : binding.sessionId();
    }

    /** 未登记时返回 null，关闭后保留房间 ID 用于清理。 */
    public synchronized UUID roomId() {
        return binding == null ? null : binding.roomId();
    }

    /** 仅已提交首帧、尚未绑定房间且未超时的连接可以尝试登记。 */
    @Override
    public synchronized boolean canJoin() {
        return state == State.AUTHENTICATING && !authenticationExpired();
    }

    /** 判断认证响应是否已写出且连接仍处于 READY 状态。 */
    public synchronized boolean isReady() {
        return state == State.READY;
    }

    /** 判断是否已经发起关闭。工作线程可能仍在离房和释放资源。 */
    @Override
    public synchronized boolean isClosed() {
        return state == State.CLOSED;
    }

    /** 查看尚未取出的弹幕，不移除消息，也不包含已经取出的发送批次。 */
    public List<String> messageSnapshot() {
        return queue.snapshot();
    }
}
