package com.liveflow.core.room.connection.model;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.ScheduledFuture;

import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketSession;

import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import org.springframework.web.socket.TextMessage;


/**
 * 单条 WebSocket 连接的状态模型与底层会话封装。
 *
 * <p>生命周期按 {@code WAITING_AUTH -> AUTHENTICATING -> READY -> CLOSED} 单向迁移。
 * 所有可变状态字段均由对象锁保护；底层 {@link WebSocketSession} 的发送与关闭在锁外执行，
 * 其中 {@link #sendText(String)} 约定仅在唯一的工作虚拟线程内串行调用。
 */
public class RoomConnection {

    /** 连接生命周期状态枚举。 */
    public enum State {
        /** 已握手，等待首帧（尚未启动工作线程，挂着 5s 超时任务）。 */
        WAITING_AUTH,
        /** 首帧已受理，超时任务已取消，工作线程正在执行鉴权与准备。 */
        AUTHENTICATING,
        /** {@code authenticated} 确认帧已写出，连接正式就绪。 */
        READY,
        /** 终态，不可再向其他状态迁移。 */
        CLOSED
    }

    /** 底层 Spring WebSocket 会话，不向外直接暴露。 */
    private final WebSocketSession webSocketSession;
    /** 连接唯一标识（取自底层会话 ID）。 */
    private final String connectionId;
    /** 当前生命周期状态，由对象锁保护。 */
    private State state = State.WAITING_AUTH;
    /** 5s 首帧超时任务句柄，进入鉴权或关闭时取消。 */
    private ScheduledFuture<?> authTimeoutTask;
    /** 唯一负责鉴权与后续发送的虚拟线程，首帧受理后创建。 */
    private Thread worker;
    /** 鉴权成功后绑定的账号、会话与房间身份。 */
    private RoomTicketBinding binding;

    /**
     * 基于已建立握手的 WebSocket 会话创建连接对象。
     *
     * @param webSocketSession Spring/Tomcat 创建的会话对象，不能为空
     */
    public RoomConnection(WebSocketSession webSocketSession) {
        this.webSocketSession = Objects.requireNonNull(webSocketSession, "WebSocket 会话不能为空");
        this.connectionId = webSocketSession.getId();
    }

    /** 获取连接唯一标识。 */
    public String getConnectionId() {
        return connectionId;
    }

    /** 获取当前连接状态。 */
    public synchronized State getState() {
        return state;
    }

    /**
     * 绑定 5s 首帧超时任务；若此时已离开 {@code WAITING_AUTH}，立即取消以防止误杀。
     *
     * @param task 首帧超时调度任务
     */
    public synchronized void attachAuthTimeout(ScheduledFuture<?> task) {
        // 若连接已进入鉴权或已关闭，说明超时任务挂晚了，立刻取消防止误杀
        if (state != State.WAITING_AUTH) {
            task.cancel(false);
            return;
        }
        // 保存任务句柄，供进入鉴权或关闭时统一取消
        this.authTimeoutTask = task;
    }

    /** 判断连接是否已进入 {@code CLOSED} 终态。 */
    public synchronized boolean isClosed() {
        return state == State.CLOSED;
    }

    /** 判断是否已启动连接工作虚拟线程。 */
    public synchronized boolean hasWorker() {
        return worker != null;
    }

    /** 获取鉴权成功后绑定的身份信息，尚未绑定时为 {@code null}。 */
    public synchronized RoomTicketBinding getBinding() {
        return binding;
    }

    /**
     * 尝试将状态从 {@code WAITING_AUTH} 推进至 {@code AUTHENTICATING}。
     *
     * <p>仅在等待首帧时放行，同时取消超时任务并在锁内启动唯一的工作虚拟线程，
     * 确保外部关闭调用时不会遗漏尚未启动的线程。
     *
     * @param authTask 工作线程执行的生命周期任务
     * @return 是否成功启动工作线程；重复发帧、已超时或已关闭时返回 {@code false}
     */
    public synchronized boolean tryStartAuth(Runnable authTask) {
        // 非等待首帧状态直接拒绝，防止重复受理或已关闭后复活
        if (state != State.WAITING_AUTH) {
            return false;
        }

        // 取消首帧超时任务，切换到鉴权中并启动唯一工作线程
        cancelAuthTimeout();
        state = State.AUTHENTICATING;
        worker = Thread.ofVirtual().name("room-ws-" + connectionId).start(authTask);
        return true;
    }

    /**
     * 鉴权成功后记录身份信息（供后续进房与 {@code finally} 离房使用）。
     *
     * @param binding 服务端兑换得到的 Ticket 绑定信息，不能为空
     * @return 仅当仍处于 {@code AUTHENTICATING} 状态时绑定成功并返回 {@code true}
     */
    public synchronized boolean bind(RoomTicketBinding binding) {
        Objects.requireNonNull(binding, "binding 不能为空");
        // redeem 期间连接可能已被关闭，非鉴权态拒绝写入身份
        if (state != State.AUTHENTICATING) {
            return false;
        }
        // 记录服务端核验后的身份信息
        this.binding = binding;
        return true;
    }

    /**
     * 尝试将状态从 {@code AUTHENTICATING} 推进至 {@code READY}。
     *
     * @return 是否成功标记为就绪；若期间已被关闭则返回 {@code false}
     */
    public synchronized boolean markReady() {
        // 仅允许从鉴权中转入就绪，防止关闭后误复活
        if (state != State.AUTHENTICATING) {
            return false;
        }
        state = State.READY;
        return true;
    }

    /**
     * 将状态幂等地标记为 {@code CLOSED}，并取消尚未触发的首帧超时任务。
     *
     * @return 仅当由本次调用完成关闭迁移时返回 {@code true}，重复关闭返回 {@code false}
     */
    public synchronized boolean markClosed() {
        // 已经处于终态时直接返回 false，保证关闭动作幂等
        if (state == State.CLOSED) {
            return false;
        }
        state = State.CLOSED;
        cancelAuthTimeout();
        return true;
    }

    /**
     * 尝试将状态从 {@code WAITING_AUTH} 推进至 {@code CLOSED} 并关闭底层会话。
     *
     * <p>用于处理首帧超时与首帧受理撞车的竞态：
     * <ol>
     *     <li>若超时任务先拿到锁，则将状态置为 {@code CLOSED}，后续鉴权入口直接返回 {@code false}；</li>
     *     <li>若鉴权入口先拿到锁，则状态已变为 {@code AUTHENTICATING}，超时任务直接返回 {@code false} 不误杀。</li>
     * </ol>
     *
     * @param closeStatus 向对端发送的关闭状态码
     * @return 仅当仍处于 {@code WAITING_AUTH} 且由本次调用关闭时返回 {@code true}；已离开等待态则返回 {@code false}
     */
    public boolean markClosedWhileWaiting(CloseStatus closeStatus) {
        // 仅在等待首帧时允许关闭，防止误杀已进入鉴权或已就绪的连接
        synchronized (this) {
            if (state != State.WAITING_AUTH) {
                return false;
            }
            state = State.CLOSED;
            // 超时任务已进入执行，清空句柄引用以便 GC 回收
            authTimeoutTask = null;
        }

        // 在对象锁外关闭底层 WebSocket 会话
        closeSessionQuietly(closeStatus);
        return true;
    }

    /** 取消首帧超时任务（仅在持有对象锁时调用）。 */
    private void cancelAuthTimeout() {
        // 仅在存在未取消的任务时取消并清空引用，避免重复操作
        if (authTimeoutTask != null) {
            authTimeoutTask.cancel(false);
            authTimeoutTask = null;
        }
    }

    /**
     * 主动关闭连接（幂等）：锁内迁移状态，锁外关闭底层会话。
     *
     * @param closeStatus 向对端发送的关闭状态码
     * @return 是否由本次调用触发关闭
     */
    public boolean closeWebSocketSession(CloseStatus closeStatus) {
        // 已经关闭时直接返回 false，避免重复发送 Close 帧
        if (!markClosed()) {
            return false;
        }

        // 在对象锁外关闭底层 WebSocket 会话
        closeSessionQuietly(closeStatus);
        return true;
    }

    /**
     * 在对象锁外静默关闭底层 WebSocket 会话，忽略对端已断开引发的异常。
     *
     * @param closeStatus 向对端发送的关闭状态码
     */
    private void closeSessionQuietly(CloseStatus closeStatus) {
        try {
            if (webSocketSession.isOpen()) {
                webSocketSession.close(closeStatus);
            }
        } catch (IOException | IllegalStateException e) {
            // 对端可能刚好断开或通道正在关闭，忽略异常
        }
    }

    /**
     * 发送文本消息（约定仅在工作虚拟线程内串行调用，不加对象锁）。
     *
     * @param payload 待发送的文本载荷
     * @throws IOException 如果底层连接已关闭或写入失败
     */
    public void sendText(String payload) throws IOException {
        // 写出前检查通道状态，已关闭则直接抛出异常交由外层收尾
        if (webSocketSession.isOpen()) {
            webSocketSession.sendMessage(new TextMessage(payload));
        } else {
            throw new IOException("WebSocket 连接已关闭");
        }
    }
}
