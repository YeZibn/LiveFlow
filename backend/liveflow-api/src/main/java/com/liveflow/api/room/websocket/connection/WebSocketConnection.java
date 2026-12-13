package com.liveflow.api.room.websocket.connection;

import com.liveflow.api.room.websocket.message.WebSocketMessageQueue;
import com.liveflow.api.room.websocket.message.WebSocketMessageSender;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.springframework.web.socket.WebSocketSession;
import tools.jackson.databind.json.JsonMapper;

/**
 * 服务端的一条房间 WebSocket 连接。
 *
 * <p>保存服务端确认的身份，管理连接状态、认证计时和独立的弹幕队列与发送器。
 * 正常状态流转：WAITING → AUTHENTICATING → AUTHENTICATED → JOINED → READY → CLOSED。
 *
 * <p>连接管理器收到首帧时调用 tryBeginAuthentication，兑换 Ticket 后调用
 * tryCompleteAuthentication。此时只确认了连接资格，订阅和房间登记仍可能失败。
 * 登记后 Redis 回调就可能找到这条连接，因此要等连接管理器写出 authenticated，
 * 再由 markReady 启动发送线程并允许弹幕入队。此前到达的弹幕直接丢弃。
 *
 * <p>任何未关闭状态都可能因断开或异常进入 CLOSED。关闭后，迟到的认证结果、
 * 订阅确认或写出回调都不能让连接重新进入 READY。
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
        /** Redis 订阅已确认，房间成员已登记，等待 authenticated 写出。 */
        JOINED,
        /** 已登记房间且调用方已成功发送 authenticated，可以接收弹幕。 */
        READY,
        /** 连接已经结束，不能再次认证或接收弹幕。 */
        CLOSED
    }

    /**
     * 连接管理器接收的生命周期事件。回调在连接锁外执行，
     * 避免清理房间时与持有房间锁的加入线程反向等待。
     */
    public interface Listener {
        /** 超时线程已经关闭队列并将连接标记为 CLOSED，管理器负责移除记录和关闭网络连接。 */
        void onAuthenticationTimeout(WebSocketConnection connection);

        /** 发送失败或意外中断时，由管理器发起统一关闭流程。 */
        void onMessageSendFailure(WebSocketConnection connection);
    }

    /** 这条连接对应的底层 WebSocket。 */
    private final WebSocketSession socket;
    /** 这条连接自己的待发弹幕队列。 */
    private final WebSocketMessageQueue messageQueue;
    /** 当前连接独占的微批发送器。 */
    private final WebSocketMessageSender messageSender;
    /** 基于单调时钟的 Ticket 鉴权截止时间，不覆盖后续 Redis 订阅等待。 */
    private final long authenticationDeadlineNanos;

    /** 由创建该连接的管理器接收超时和发送失败事件。 */
    private final Listener listener;

    /** 登记连接后才启动。引用为空表示尚未启动，后续在连接锁内检查，避免重复创建。 */
    private Thread authenticationTimeoutThread;

    /** 当前连接状态；由连接对象的状态锁保护。 */
    private State state = State.WAITING;

    /** 服务端兑换 Ticket 后确认的用户、会话和目标房间。认证前为空，不保存 Ticket 原文。 */
    private RoomTicketBinding binding;

    /**
     * 仅在本地成员登记成功后记录。关闭后仍保留，供管理器在锁外移除成员。
     * 仅有目标房间而尚未登记时，不能据此执行离房清理。
     */
    private UUID joinedRoomId;

    /**
     * 创建连接及独立的消息队列和发送器。登记连接后启动超时检查，
     * 认证响应写出后才启动弹幕发送线程。
     *
     * @param socket 底层 WebSocket 会话
     * @param authenticationTimeout 等待首帧和兑换 Ticket 共用的时限
     * @param queueCapacity 本连接最多保留的待发弹幕数量
     * @param jsonMapper 发送器使用的 JSON 映射器
     * @param batchMaxMessages 单批弹幕数量上限
     * @param batchMaxWait 等到首条弹幕后允许继续合批的最长时间
     * @param listener 处理认证超时和弹幕发送失败的监听器
     * @throws IllegalArgumentException 认证时限、队列容量或微批参数不合法
     */
    public WebSocketConnection(
            WebSocketSession socket,
            Duration authenticationTimeout,
            int queueCapacity,
            JsonMapper jsonMapper,
            int batchMaxMessages,
            Duration batchMaxWait,
            Listener listener
    ) {
        this.socket = Objects.requireNonNull(socket, "WebSocket 连接不能为空");
        this.listener = Objects.requireNonNull(listener, "连接事件监听器不能为空");
        Objects.requireNonNull(authenticationTimeout, "认证超时时间不能为空");
        if (authenticationTimeout.isZero() || authenticationTimeout.isNegative()) {
            throw new IllegalArgumentException("认证超时时间必须大于 0");
        }

        // 从创建连接开始计时，超时线程等待调度的时间也包含在内。
        this.authenticationDeadlineNanos = System.nanoTime() + authenticationTimeout.toNanos();
        this.messageQueue = new WebSocketMessageQueue(queueCapacity);
        this.messageSender = new WebSocketMessageSender(
                socket, messageQueue, jsonMapper, batchMaxMessages, batchMaxWait,
                this::handleMessageSendFailure
        );
    }

    /**
     * 登记到连接表后启动一次认证超时检查。
     * 首帧可能先于本方法到达，正在兑换 Ticket 的连接也需要超时保护。
     */
    public synchronized void startAuthenticationTimeout() {
        if (authenticationTimeoutThread != null) {
            return;
        }
        if (state != State.WAITING && state != State.AUTHENTICATING) {
            return;
        }

        authenticationTimeoutThread = Thread.ofVirtual()
                .name("room-auth-timeout")
                .start(this::waitForAuthenticationTimeout);
    }

    /**
     * 检查首帧资格并切换状态，避免重复兑换 Ticket。
     * @return 尚在期限内且首次进入认证流程时返回 true
     */
    public synchronized boolean tryBeginAuthentication() {
        if (state != State.WAITING) {
            return false;
        }
        // 即使超时线程尚未被调度，也要拒绝迟到的首帧。
        if (isAuthenticationExpired()) {
            return false;
        }
        state = State.AUTHENTICATING;
        return true;
    }

    /**
     * 原子保存认证身份并结束 Ticket 计时。Redis 订阅使用独立的等待期限。
     * @param binding 服务端兑换 Ticket 得到的身份和目标房间
     * @return 连接仍在认证且未超时时返回 true，迟到的结果不会写入连接
     */
    public synchronized boolean tryCompleteAuthentication(RoomTicketBinding binding) {
        Objects.requireNonNull(binding, "Ticket 身份绑定信息不能为空");
        // 兑换期间没有持有连接锁，客户端可能已经断开。
        if (state != State.AUTHENTICATING) {
            return false;
        }
        if (isAuthenticationExpired()) {
            return false;
        }

        this.binding = binding;
        state = State.AUTHENTICATED;
        stopAuthenticationTimeout();
        return true;
    }

    /**
     * Redis 订阅确认后，在连接锁内完成成员登记、记录房间 ID 和切换状态。
     * 关闭线程只能看到登记前或登记后的完整结果，避免遗漏房间清理。
     *
     * @param roomId 准备登记的房间，必须与 Ticket 绑定一致
     * @param registerMember 仅更新本地成员表，禁止在此回调中执行网络或数据库操作
     * @return 成功进入 JOINED 时返回 true，重复登记或房间不匹配时返回 false
     */
    public synchronized boolean joinIfAuthenticated(UUID roomId, Runnable registerMember) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        Objects.requireNonNull(registerMember, "房间成员登记动作不能为空");
        if (state != State.AUTHENTICATED) {
            return false;
        }
        if (!binding.roomId().equals(roomId)) {
            return false;
        }

        registerMember.run();
        joinedRoomId = roomId;
        state = State.JOINED;
        return true;
    }

    /**
     * authenticated 成功发送后标记 ready；调用方必须先完成订阅确认与房间登记。
     * 网络写出由调用方在锁外完成；写出期间连接已关闭时不能重新标记 ready。
     * @return 成功进入 READY 为 true，状态不允许或尚未登记房间为 false
     */
    public synchronized boolean markReady() {
        if (state != State.JOINED) {
            return false;
        }
        state = State.READY;
        // 启动和关闭由同一把锁协调，重复调用 markReady 不会再次启动线程。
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
        // 保持连接锁直到入队结束，避免通过状态检查后与关闭清空队列交错。
        return messageQueue.offer(payload);
    }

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
        stopAuthenticationTimeout();
        return true;
    }

    /** 等待认证截止时间；确定超时后在状态锁外调用连接管理器清理动作。 */
    private void waitForAuthenticationTimeout() {
        try {
            // 只等待截止时间之前剩余的时长，避免把调度延迟再加到超时时间上。
            long remainingNanos = authenticationDeadlineNanos - System.nanoTime();
            if (remainingNanos > 0) {
                TimeUnit.NANOSECONDS.sleep(remainingNanos);
            }
        } catch (InterruptedException interrupted) {
            // 认证完成或连接关闭都会打断等待。恢复中断标记后退出，不再触发超时回调。
            Thread.currentThread().interrupt();
            return;
        }
        // 先在锁内确认超时并切换状态，再在锁外让连接管理器移除连接并关闭网络通道。
        if (tryMarkAuthenticationTimedOut()) {
            listener.onAuthenticationTimeout(this);
        }
    }

    /** 与认证完成和关闭使用同一把锁裁决；成功超时时清空队列。 */
    private synchronized boolean tryMarkAuthenticationTimedOut() {
        if (state != State.WAITING && state != State.AUTHENTICATING) {
            return false;
        }
        // synchronized 支持同一线程重入，检查状态和关闭之间不会插入认证操作。
        return markClosed();
    }

    /** 在连接锁内停止超时等待。尚未启动或由超时线程自身关闭时无需中断。 */
    private void stopAuthenticationTimeout() {
        if (authenticationTimeoutThread == null) {
            return;
        }
        if (Thread.currentThread() == authenticationTimeoutThread) {
            return;
        }
        authenticationTimeoutThread.interrupt();
    }

    /** 使用单调时钟比较时间差，避免系统时间调整影响超时判断。调用方须持有连接锁。 */
    private boolean isAuthenticationExpired() {
        return System.nanoTime() - authenticationDeadlineNanos >= 0;
    }

    /** 发送器只报告故障，房间和连接表由管理器统一清理。 */
    private void handleMessageSendFailure() {
        listener.onMessageSendFailure(this);
    }

    /** @return 当前连接的底层 WebSocketSession */
    public WebSocketSession socket() {
        return socket;
    }

    /** @return WebSocket 连接 ID */
    public String connectionId() {
        return socket.getId();
    }

    /** @return 已认证的用户 ID，尚未认证时返回 null */
    public synchronized Long userId() {
        if (binding == null) {
            return null;
        }
        return binding.userId();
    }

    /** @return 登录会话标识，尚未认证时返回 null */
    public synchronized UUID sessionId() {
        if (binding == null) {
            return null;
        }
        return binding.sessionId();
    }

    /** @return Ticket 指定的目标房间，尚未认证时返回 null。此值不代表已登记。 */
    public synchronized UUID roomId() {
        if (binding == null) {
            return null;
        }
        return binding.roomId();
    }

    /** @return 实际登记的房间，未登记时返回 null。关闭后仍可用于清理。 */
    public synchronized UUID joinedRoomId() {
        return joinedRoomId;
    }

    /** @return 处于 READY 状态时为 true */
    public synchronized boolean isReady() {
        return state == State.READY;
    }

    /** @return 连接已进入终态时返回 true */
    public synchronized boolean isClosed() {
        return state == State.CLOSED;
    }

    /**
     * 获取尚未被发送线程取出的待发队列快照，用于测试和观察。
     * @return 按入队顺序排列的不可修改快照
     */
    public List<String> messageSnapshot() {
        return messageQueue.snapshot();
    }
}
