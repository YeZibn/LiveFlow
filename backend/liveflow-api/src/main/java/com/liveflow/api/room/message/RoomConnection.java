package com.liveflow.api.room.message;

import com.liveflow.core.room.message.RoomTicketStore.Binding;
import io.micrometer.core.instrument.Counter;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.PingMessage;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

/**
 * 单条房间 WebSocket 连接的生命周期、控制信号、心跳与纯弹幕出站队列。
 * 私有锁仅保护内存状态，所有网络写出在锁外由专属虚拟线程串行执行，退出路径单点清理。
 */
final class RoomConnection {
    private static final Logger LOG = LoggerFactory.getLogger(RoomConnection.class);
    private static final long FALLBACK_WAIT_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final WebSocketSession socket;
    private final Config config;
    private final Metrics metrics;
    private final Function<String, TextMessage> readyFrameFactory;
    private final Runnable releaseUnauthPermit;
    private final Runnable releaseTotalPermit;
    private final Consumer<RoomConnection> onExit;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition signal = lock.newCondition();
    private final ArrayDeque<DanmakuFrame> outgoing;
    private final long openedAt = System.nanoTime();

    private LifecycleState state = LifecycleState.PENDING;
    private HeartbeatState heartbeat = HeartbeatState.IDLE;
    private Binding binding;
    private String attachedRoomId;
    private TextMessage pendingReadyFrame;
    private CloseStatus closeStatus;
    private TextMessage closeFrame;
    private boolean unauthPermitHeld = true;
    private boolean totalPermitHeld = true;
    private long lastActivityAt;
    private long pingSentAt;
    private long lastRecheckAt;
    private boolean rechecking;
    private int queuedMessages;

    RoomConnection(WebSocketSession socket, Config config, Metrics metrics,
            Function<String, TextMessage> readyFrameFactory,
            Runnable releaseUnauthPermit, Runnable releaseTotalPermit,
            Consumer<RoomConnection> onExit) {
        this.socket = socket;
        this.config = config;
        this.metrics = metrics;
        this.readyFrameFactory = readyFrameFactory;
        this.releaseUnauthPermit = releaseUnauthPermit;
        this.releaseTotalPermit = releaseTotalPermit;
        this.onExit = onExit;
        this.outgoing = new ArrayDeque<>(Math.min(config.queueCapacity(), 64));
    }

    String id() {
        return socket.getId();
    }

    String attachedRoomId() {
        lock.lock();
        try {
            return attachedRoomId;
        } finally {
            lock.unlock();
        }
    }

    void start() {
        Thread.startVirtualThread(this::writeLoop);
    }

    boolean beginAuthenticating() {
        long now = System.nanoTime();
        lock.lock();
        try {
            if (state != LifecycleState.PENDING || isAuthTimedOut(now)) {
                requestCloseLocked(CloseStatus.POLICY_VIOLATION, null);
                return false;
            }
            state = LifecycleState.AUTHENTICATING;
            return true;
        } finally {
            lock.unlock();
        }
    }

    boolean attachRoom(Binding binding) {
        long now = System.nanoTime();
        lock.lock();
        try {
            if (state != LifecycleState.AUTHENTICATING || isAuthTimedOut(now)) {
                requestCloseLocked(CloseStatus.POLICY_VIOLATION, null);
                return false;
            }
            this.binding = binding;
            this.attachedRoomId = binding.roomId();
            return true;
        } finally {
            lock.unlock();
        }
    }

    void markReady(String roomId) {
        long now = System.nanoTime();
        lock.lock();
        try {
            if (state != LifecycleState.AUTHENTICATING) return;
            if (isAuthTimedOut(now)) {
                requestCloseLocked(CloseStatus.POLICY_VIOLATION, null);
                return;
            }
            state = LifecycleState.READY;
            pendingReadyFrame = readyFrameFactory.apply(roomId);
            lastActivityAt = now;
            lastRecheckAt = now;
            heartbeat = HeartbeatState.IDLE;
            releaseUnauthLocked();
            signal.signal();
        } finally {
            lock.unlock();
        }
    }

    void enqueueDanmaku(TextMessage frame, int messageCount) {
        lock.lock();
        try {
            if (state != LifecycleState.READY) return;
            outgoing.addLast(new DanmakuFrame(frame, System.nanoTime(), messageCount));
            queuedMessages += messageCount;
            evictOverflowLocked();
            signal.signal();
        } finally {
            lock.unlock();
        }
    }

    void onPong() {
        long now = System.nanoTime();
        lock.lock();
        try {
            if (state != LifecycleState.CLOSED) {
                heartbeat = (heartbeat == HeartbeatState.SENDING)
                        ? HeartbeatState.SENDING_ACKED
                        : HeartbeatState.IDLE;
                lastActivityAt = now;
                signal.signal();
            }
        } finally {
            lock.unlock();
        }
    }

    Binding tryBeginRecheck(long now, long recheckIntervalNanos) {
        lock.lock();
        try {
            if (state == LifecycleState.READY && !rechecking && now - lastRecheckAt >= recheckIntervalNanos) {
                rechecking = true;
                return binding;
            }
            return null;
        } finally {
            lock.unlock();
        }
    }

    void finishRecheck(long checkedAt) {
        lock.lock();
        try {
            lastRecheckAt = checkedAt;
            rechecking = false;
        } finally {
            lock.unlock();
        }
    }

    void close(CloseStatus status, TextMessage errorFrame) {
        lock.lock();
        try {
            requestCloseLocked(status, errorFrame);
        } finally {
            lock.unlock();
        }
    }

    private void requestCloseLocked(CloseStatus status, TextMessage errorFrame) {
        if (state == LifecycleState.CLOSED) return;
        state = LifecycleState.CLOSED;
        heartbeat = HeartbeatState.IDLE;
        pendingReadyFrame = null;
        outgoing.clear();
        queuedMessages = 0;
        closeStatus = status != null ? status : CloseStatus.SERVER_ERROR;
        closeFrame = errorFrame;
        releaseUnauthLocked();
        signal.signal();
    }

    private void evictOverflowLocked() {
        while (queuedMessages > config.maxQueuedMessages() || outgoing.size() > config.queueCapacity()) {
            DanmakuFrame head = outgoing.peekFirst();
            if (head == null || queuedMessages - head.messageCount() < config.retainMessages()) {
                if (outgoing.size() > config.queueCapacity()) {
                    metrics.slowConnections().increment();
                    requestCloseLocked(CloseStatus.SERVICE_OVERLOAD, null);
                }
                return;
            }
            outgoing.pollFirst();
            queuedMessages -= head.messageCount();
            metrics.droppedOverflowFrames().increment();
            metrics.droppedOverflowMessages().increment(head.messageCount());
        }
    }

    private DanmakuFrame pollFreshDanmakuLocked(long now) {
        while (!outgoing.isEmpty()) {
            DanmakuFrame head = outgoing.pollFirst();
            queuedMessages -= head.messageCount();
            if (now - head.queuedAt() > config.queueStaleNanos() && queuedMessages >= config.retainMessages()) {
                metrics.droppedStaleFrames().increment();
                metrics.droppedStaleMessages().increment(head.messageCount());
                continue;
            }
            return head;
        }
        return null;
    }

    private void evaluateDeadlinesLocked(long now) {
        if (state == LifecycleState.PENDING || state == LifecycleState.AUTHENTICATING) {
            if (isAuthTimedOut(now)) {
                requestCloseLocked(CloseStatus.POLICY_VIOLATION, null);
            }
        } else if (state == LifecycleState.READY) {
            if (heartbeat == HeartbeatState.AWAITING_PONG
                    && now - pingSentAt >= config.heartbeatTimeoutNanos()) {
                requestCloseLocked(CloseStatus.SESSION_NOT_RELIABLE, null);
            } else if (heartbeat == HeartbeatState.IDLE
                    && now - lastActivityAt >= config.heartbeatIntervalNanos()) {
                heartbeat = HeartbeatState.DUE;
            }
        }
    }

    private long nextDeadlineNanosLocked(long now) {
        if (state == LifecycleState.PENDING || state == LifecycleState.AUTHENTICATING) {
            return config.authTimeoutNanos() - (now - openedAt);
        }
        if (state == LifecycleState.READY) {
            if (heartbeat == HeartbeatState.AWAITING_PONG) {
                return config.heartbeatTimeoutNanos() - (now - pingSentAt);
            }
            if (heartbeat == HeartbeatState.IDLE) {
                return config.heartbeatIntervalNanos() - (now - lastActivityAt);
            }
        }
        return FALLBACK_WAIT_NANOS;
    }

    private boolean isAuthTimedOut(long now) {
        return now - openedAt >= config.authTimeoutNanos();
    }

    private void releaseUnauthLocked() {
        if (unauthPermitHeld) {
            unauthPermitHeld = false;
            releaseUnauthPermit.run();
        }
    }

    private void releasePermitsOnExit() {
        lock.lock();
        try {
            releaseUnauthLocked();
            if (totalPermitHeld) {
                totalPermitHeld = false;
                releaseTotalPermit.run();
            }
        } finally {
            lock.unlock();
        }
    }

    private void writeLoop() {
        CloseStatus finalStatus = CloseStatus.SERVER_ERROR;
        try {
            while (true) {
                TextMessage frameToSend = null;
                boolean sendPing = false;
                CloseStatus closingStatus = null;
                TextMessage closingFrame = null;

                lock.lock();
                try {
                    while (true) {
                        long now = System.nanoTime();
                        evaluateDeadlinesLocked(now);

                        // 优先级 1：关闭（先写出可选错误帧，再退出至 finally 统一清理）
                        if (state == LifecycleState.CLOSED) {
                            closingStatus = closeStatus != null ? closeStatus : CloseStatus.SERVER_ERROR;
                            closingFrame = closeFrame;
                            closeFrame = null;
                            break;
                        }
                        // 优先级 2：首个 ready 帧（严格先于实时弹幕）
                        if (pendingReadyFrame != null) {
                            frameToSend = pendingReadyFrame;
                            pendingReadyFrame = null;
                            break;
                        }
                        // 优先级 3：到期心跳 Ping（优先于积压弹幕插队）
                        if (heartbeat == HeartbeatState.DUE) {
                            heartbeat = HeartbeatState.SENDING;
                            sendPing = true;
                            break;
                        }
                        // 优先级 4：纯弹幕帧（含 2s 滞留队头淘汰）
                        DanmakuFrame danmaku = pollFreshDanmakuLocked(now);
                        if (danmaku != null) {
                            frameToSend = danmaku.frame();
                            break;
                        }
                        long waitNanos = nextDeadlineNanosLocked(now);
                        if (waitNanos <= 0) continue;
                        signal.awaitNanos(waitNanos);
                    }
                } finally {
                    lock.unlock();
                }

                if (closingStatus != null) {
                    if (closingFrame != null && socket.isOpen()) {
                        socket.sendMessage(closingFrame);
                    }
                    finalStatus = closingStatus;
                    break;
                }
                if (sendPing) {
                    if (socket.isOpen()) {
                        socket.sendMessage(new PingMessage());
                    }
                    long sentAt = System.nanoTime();
                    lock.lock();
                    try {
                        if (state != LifecycleState.CLOSED) {
                            if (heartbeat == HeartbeatState.SENDING_ACKED) {
                                heartbeat = HeartbeatState.IDLE;
                                lastActivityAt = sentAt;
                            } else if (heartbeat == HeartbeatState.SENDING) {
                                pingSentAt = sentAt;
                                heartbeat = HeartbeatState.AWAITING_PONG;
                            }
                        }
                    } finally {
                        lock.unlock();
                    }
                    continue;
                }
                if (frameToSend != null && socket.isOpen()) {
                    socket.sendMessage(frameToSend);
                    int payloadBytes = frameToSend.getPayloadLength();
                    if (payloadBytes > 0) metrics.sentBytes().increment(payloadBytes);
                }
            }
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException failure) {
            LOG.debug("房间连接写入结束 id={}", socket.getId());
        } finally {
            close(finalStatus, null);
            try {
                if (socket.isOpen()) socket.close(finalStatus);
            } catch (IOException | RuntimeException failure) {
                LOG.debug("房间连接关闭失败 id={}", socket.getId());
            } finally {
                try {
                    onExit.accept(this);
                } finally {
                    releasePermitsOnExit();
                }
            }
        }
    }

    enum LifecycleState { PENDING, AUTHENTICATING, READY, CLOSED }

    enum HeartbeatState { IDLE, DUE, SENDING, SENDING_ACKED, AWAITING_PONG }

    private record DanmakuFrame(TextMessage frame, long queuedAt, int messageCount) {}

    record Config(int queueCapacity, int retainMessages, int maxQueuedMessages, long queueStaleNanos,
            long authTimeoutNanos, long heartbeatIntervalNanos, long heartbeatTimeoutNanos) {}

    record Metrics(Counter slowConnections, Counter sentBytes,
            Counter droppedOverflowFrames, Counter droppedOverflowMessages,
            Counter droppedStaleFrames, Counter droppedStaleMessages) {}
}
