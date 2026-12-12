package com.liveflow.api.room.websocket;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.springframework.web.socket.WebSocketSession;
import tools.jackson.databind.json.JsonMapper;

/**
 * 服务端的一条房间 WebSocket 连接。
 *
 * <p>管理 Ticket 认证、超时、房间登记、ready、关闭和单连接待发弹幕队列。
 * 正常状态流转：WAITING → AUTHENTICATING → AUTHENTICATED → READY → CLOSED。
 * authenticated 写出成功后启动单连接发送线程，按批发送待发弹幕。
 * 状态锁只保护短暂的内存操作，不在锁内执行 Redis、MySQL 或 WebSocket 网络 I/O。
 */
public final class WebSocketConnection {
    /** 一条连接的生命周期状态。 */
    private enum State {
        /** 已握手，等待认证首帧。 */
        WAITING,
        /** 已收到认证首帧，正在检查 Ticket 和连接资格。 */
        AUTHENTICATING,
        /** Ticket、Session 和房间检查通过，但还不能接收弹幕。 */
        AUTHENTICATED,
        /** 已登记房间且调用方已成功发送 authenticated，可以接收弹幕。 */
        READY,
        /** 连接已经结束，不能再次认证或接收弹幕。 */
        CLOSED
    }

    /** 这条连接对应的底层 WebSocket。 */
    private final WebSocketSession socket;
    /** 这条连接自己的待发弹幕队列。 */
    private final WebSocketMessageQueue messageQueue;
    /** 当前连接独占的微批发送器。 */
    private final WebSocketMessageSender messageSender;
    /** 基于单调时钟的 Ticket 鉴权截止时间，不覆盖后续 Redis 订阅等待。 */
    private final long authDeadlineNanos;
    /** 超时后由 Handler 执行连接清理和关闭的动作。 */
    private final Consumer<WebSocketConnection> timeoutAction;
    /** 等待认证超时的虚拟线程，不是后续弹幕发送线程。 */
    private final Thread timeoutThread;
    /** 当前连接状态；由连接对象的状态锁保护。 */
    private State state = State.WAITING;
    /** 超时线程是否已经启动；由连接对象的状态锁保护。 */
    private boolean timeoutStarted;
    /** 已登记的房间 ID；尚未登记时为 null，由连接对象的状态锁保护。 */
    private UUID roomId;

    /**
     * 创建连接状态；调用方应先放入 Handler 的连接表，再启动超时线程。
     * @param socket 当前 WebSocket
     * @param authTimeout 完成 Ticket 鉴权的最长时间
     * @param queueCapacity 待发弹幕队列容量
     * @param json JSON 映射器
     * @param batchMaxMessages 单批最多弹幕条数
     * @param batchMaxWait 等待微批的最长时间
     * @param timeoutAction 认证超时后的清理动作
     * @param sendFailureAction 弹幕发送失败后的清理动作
     * @throws IllegalArgumentException 认证超时或队列容量不合法
     */
    public WebSocketConnection(WebSocketSession socket, Duration authTimeout, int queueCapacity,
            JsonMapper json, int batchMaxMessages, Duration batchMaxWait,
            Consumer<WebSocketConnection> timeoutAction, Consumer<WebSocketConnection> sendFailureAction) {
        this.socket = Objects.requireNonNull(socket, "WebSocket 连接不能为空");
        Objects.requireNonNull(authTimeout, "认证超时时间不能为空");
        if (authTimeout.isZero() || authTimeout.isNegative()) {
            throw new IllegalArgumentException("认证超时时间必须大于 0");
        }
        this.messageQueue = new WebSocketMessageQueue(queueCapacity);
        Objects.requireNonNull(sendFailureAction, "发送失败处理动作不能为空");
        this.messageSender = new WebSocketMessageSender(socket, messageQueue, json, batchMaxMessages,
                batchMaxWait, () -> sendFailureAction.accept(this));
        this.timeoutAction = Objects.requireNonNull(timeoutAction, "认证超时处理动作不能为空");
        this.authDeadlineNanos = System.nanoTime() + authTimeout.toNanos();
        this.timeoutThread = Thread.ofVirtual().name("room-auth-timeout").unstarted(this::waitForTimeout);
    }

    /** @return 当前连接的底层 WebSocketSession */
    public WebSocketSession socket() { return socket; }

    /** @return WebSocket 连接 ID */
    public String connectionId() { return socket.getId(); }

    /** 登记后启动认证超时等待；连接已结束或已经启动时不再启动。 */
    public synchronized void startTimeout() {
        if (state != State.WAITING || timeoutStarted) {
            return;
        }
        timeoutStarted = true;
        timeoutThread.start();
    }

    /** @return 首次收到认证首帧且未超时时为 true */
    public synchronized boolean tryBeginAuthentication() {
        if (state != State.WAITING || isPastDeadline()) {
            return false;
        }
        state = State.AUTHENTICATING;
        return true;
    }

    /**
     * Ticket 和连接资格检查成功后尝试完成认证；此时仍不允许弹幕入队。
     * @return 仍在期限内且连接未关闭时为 true
     */
    public synchronized boolean tryCompleteAuthentication() {
        if (state != State.AUTHENTICATING || isPastDeadline()) {
            return false;
        }
        state = State.AUTHENTICATED;
        timeoutThread.interrupt();
        return true;
    }

    /**
     * 已认证时执行本机房间登记。登记与关闭由同一连接锁协调；
     * registration 只能执行短暂的内存操作，不允许网络或数据库 I/O。
     * @param roomId 服务端 Ticket 绑定的房间 ID
     * @param registration 将当前连接加入本机房间的动作
     * @return 成功登记为 true；状态不允许或已经登记为 false
     */
    public synchronized boolean joinIfAuthenticated(UUID roomId, Runnable registration) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        Objects.requireNonNull(registration, "房间登记动作不能为空");
        if (state != State.AUTHENTICATED || this.roomId != null) {
            return false;
        }
        registration.run();
        this.roomId = roomId;
        return true;
    }

    /**
     * authenticated 成功发送后标记 ready；调用方必须先完成订阅确认与房间登记。
     * 网络写出由调用方在锁外完成；写出期间连接已关闭时不能重新标记 ready。
     * @return 成功进入 READY 为 true，状态不允许或尚未登记房间为 false
     */
    public synchronized boolean markReady() {
        if (state != State.AUTHENTICATED || roomId == null) {
            return false;
        }
        state = State.READY;
        messageSender.start();
        return true;
    }

    /**
     * 将单条房间弹幕放入当前连接队列；只有 READY 状态允许入队。
     * 队列满时先删除一条最旧的待发弹幕。本方法不发送 WebSocket。
     * @param payload 单条弹幕的 JSON 字符串
     * @return 入队成功为 true；连接未 ready 或已经关闭为 false
     */
    public synchronized boolean offerMessage(String payload) {
        Objects.requireNonNull(payload, "弹幕消息不能为空");
        if (state != State.READY) {
            return false;
        }
        return messageQueue.offer(payload);
    }

    /**
     * 获取尚未被发送线程取出的待发队列快照，用于测试和观察。
     * @return 按入队顺序排列的不可修改快照
     */
    public synchronized List<String> messageSnapshot() { return messageQueue.snapshot(); }

    /** @return 已登记的房间 ID；未登记时返回 null */
    public synchronized UUID roomId() { return roomId; }

    /** @return 处于 READY 状态时为 true */
    public synchronized boolean isReady() { return state == State.READY; }

    /**
     * 首次标记连接关闭并清空队列；底层 Socket 和房间清理由调用方在锁外负责。
     * @return 首次标记关闭为 true；之前已关闭为 false
     */
    public synchronized boolean markClosed() {
        if (state == State.CLOSED) {
            return false;
        }
        state = State.CLOSED;
        messageQueue.close();
        if (Thread.currentThread() != timeoutThread) timeoutThread.interrupt();
        return true;
    }

    /** 等待认证截止时间；确定超时后在状态锁外调用 Handler 清理动作。 */
    private void waitForTimeout() {
        try {
            long remaining = authDeadlineNanos - System.nanoTime();
            if (remaining > 0) TimeUnit.NANOSECONDS.sleep(remaining);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return;
        }
        if (tryMarkTimedOut()) timeoutAction.accept(this);
    }

    /** 与认证完成和关闭使用同一把锁裁决；成功超时时清空队列。 */
    private synchronized boolean tryMarkTimedOut() {
        if (state != State.WAITING && state != State.AUTHENTICATING) {
            return false;
        }
        state = State.CLOSED;
        messageQueue.close();
        return true;
    }

    /** 调用方必须持有当前连接对象的状态锁。 */
    private boolean isPastDeadline() { return System.nanoTime() - authDeadlineNanos >= 0; }
}
