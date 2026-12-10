package com.liveflow.api.room.websocket;

import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.springframework.web.socket.WebSocketSession;

/**
 * 单条 WebSocket 的首帧鉴权状态；每条待鉴权连接使用一个短期虚拟线程等待超时。
 * 状态锁只用于判断和切换，不在锁内执行 Redis、MySQL 或网络 I/O。
 *
 * <p>正常路径为 WAITING → AUTHENTICATING → AUTHENTICATED；等待或鉴权过程中
 * 也可能因为超时、鉴权失败或连接断开转为 CLOSED。已鉴权连接随后断开时也转为 CLOSED。
 * 每个对象有自己的锁和虚拟线程，共享 Handler 不代表不同连接共享状态。
 */
public final class PendingConnection {
    private enum State {
        /** 已握手，等待认证首帧。 */
        WAITING,
        /** 已开始处理首帧，Ticket 正在兑换。 */
        AUTHENTICATING,
        /** Ticket 已通过检查，但不代表已经加入房间广播集合。 */
        AUTHENTICATED,
        /** 连接已结束，或超时 / 认证失败。 */
        CLOSED
    }

    /** 本对象只管理这一条 Socket，不保存其他连接。 */
    private final WebSocketSession socket;
    /** 基于单调时钟的截止时间，不受系统日历时间调整影响。 */
    private final long deadlineNanos;
    /** 超时状态确认后执行的外部动作，由 Handler 负责清理和关闭 Socket。 */
    private final Consumer<PendingConnection> timeoutAction;
    /** 当前连接自己的等待线程，由虚拟线程承载，而非独立线程池。 */
    private final Thread timeoutThread;
    /** 只在持有当前对象监视器时读取或修改。 */
    private State state = State.WAITING;
    /** Thread 只能启动一次；该字段也由当前对象的锁保护。 */
    private boolean started;
    /** 已成功登记的房间；与连接状态由同一把锁保护。 */
    private UUID roomId;

    /**
     * 创建状态和尚未启动的虚拟线程。调用方应先登记连接，再启动超时等待。
     * @param socket 当前连接
     * @param timeout 建连后完成鉴权的最长时间
     * @param timeoutAction 超时状态确定后、锁外执行的清理与关闭动作
     */
    public PendingConnection(WebSocketSession socket, Duration timeout, Consumer<PendingConnection> timeoutAction) {
        this.socket = Objects.requireNonNull(socket, "WebSocket 连接不能为空");
        Objects.requireNonNull(timeout, "鉴权超时时间不能为空");
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("鉴权超时时间必须大于 0");
        }
        this.timeoutAction = Objects.requireNonNull(timeoutAction, "超时处理动作不能为空");
        // 从创建状态时开始计时，不因客户端发送首帧而重新开始计时。
        this.deadlineNanos = System.nanoTime() + timeout.toNanos();
        // 先创建但不启动：Handler 先登记连接，避免超时回调找不到对应记录。
        this.timeoutThread = Thread.ofVirtual().name("room-auth-timeout").unstarted(this::waitForTimeout);
    }

    /** @return 当前 WebSocket */
    public WebSocketSession socket() { return socket; }

    /** 登记后启动等待；连接已结束或已经启动时不再启动。 */
    public synchronized void startTimeout() {
        // 如果连接在启动前已经关闭，或者调用方重复启动，则不再启动线程。
        if (state != State.WAITING || started) return;
        started = true;
        timeoutThread.start();
    }

    /** @return 首次收到首帧且未超时时为 true */
    public synchronized boolean tryBeginAuthentication() {
        // 即使超时线程尚未得到调度，也不能接受截止时间之后到达的首帧。
        if (state != State.WAITING || isPastDeadline()) return false;
        state = State.AUTHENTICATING;
        return true;
    }

    /**
     * Ticket 兑换成功后尝试完成鉴权。
     * 即使超时线程尚未调度，也必须检查实际截止时间。
     * @return 仍在期限内且连接未关闭时为 true
     */
    public synchronized boolean tryCompleteAuthentication() {
        // 兑换可能耗时，结果返回时必须再次判断截止时间及连接状态。
        if (state != State.AUTHENTICATING || isPastDeadline()) return false;
        state = State.AUTHENTICATED;
        // 唤醒仍在 sleep 的超时虚拟线程，让它尽快结束等待。
        timeoutThread.interrupt();
        return true;
    }

    /** @return 本次首次标记关闭时为 true；重复关闭返回 false */
    public synchronized boolean markClosed() {
        if (state == State.CLOSED) return false;
        state = State.CLOSED;
        // 如果由其他线程关闭，就中断等待；避免超时线程关闭自己时中断自己。
        if (Thread.currentThread() != timeoutThread) timeoutThread.interrupt();
        return true;
    }

    /** @return 当前是否已鉴权 */
    public synchronized boolean isAuthenticated() { return state == State.AUTHENTICATED; }

    /**
     * 当连接仍已鉴权且未加入房间时执行登记。
     * 登记与关闭使用同一连接锁，避免连接关闭清理后才加入房间。
     * 回调只能做短暂内存操作，不得执行网络或数据库 I/O。
     * @param roomId 服务端绑定的房间 ID
     * @param registration 本机房间集合登记动作
     * @return 已登记返回 true；连接结束或已登记返回 false
     */
    public synchronized boolean joinIfAuthenticated(UUID roomId, Runnable registration) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        Objects.requireNonNull(registration, "房间登记动作不能为空");
        if (state != State.AUTHENTICATED || this.roomId != null) return false;
        registration.run();
        this.roomId = roomId;
        return true;
    }

    /** @return 已登记的房间 ID，未加入时返回 null */
    public synchronized UUID roomId() { return roomId; }

    /** 等待截止时间；超时后在锁外调用 Handler 的关闭动作。 */
    private void waitForTimeout() {
        try {
            // 从既定截止时间计算剩余时长，线程启动较晚时不会重新等待完整 5 秒。
            long remaining = deadlineNanos - System.nanoTime();
            if (remaining > 0) TimeUnit.NANOSECONDS.sleep(remaining);
        } catch (InterruptedException interrupted) {
            // 鉴权成功或连接提前关闭时结束等待。
            Thread.currentThread().interrupt();
            return;
        }
        // 调用外部关闭动作前已退出状态锁，避免慢 Socket 拖住状态检查。
        if (tryMarkTimedOut()) timeoutAction.accept(this);
    }

    /** 与鉴权完成和关闭使用同一把锁裁决，超时结果不能覆盖已鉴权状态。 */
    private synchronized boolean tryMarkTimedOut() {
        if (state != State.WAITING && state != State.AUTHENTICATING) return false;
        state = State.CLOSED;
        return true;
    }

    /** 调用方必须持有当前对象的锁。 */
    private boolean isPastDeadline() { return System.nanoTime() - deadlineNanos >= 0; }
}
