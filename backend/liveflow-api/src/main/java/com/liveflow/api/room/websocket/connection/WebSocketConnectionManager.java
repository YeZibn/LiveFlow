package com.liveflow.api.room.websocket.connection;

import com.liveflow.api.room.websocket.room.RoomManager;
import com.liveflow.core.auth.session.exception.SessionFailure;
import com.liveflow.core.room.exception.RoomFailure;
import com.liveflow.core.room.ticket.exception.RoomTicketFailure;
import com.liveflow.core.room.ticket.exception.RoomTicketStorageException;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.core.room.ticket.service.RoomTicketService;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import tools.jackson.databind.json.JsonMapper;

/**
 * 管理本实例从握手到断开的所有 WebSocket 连接，包括尚未认证的连接。
 *
 * <p>连接对象负责自身状态和队列，RoomManager 负责房间成员与 Redis 订阅。
 * 两个索引引用同一个连接对象，登记房间后仍要等认证响应写出才能开始发送弹幕。
 */
@Component
@Profile("mysql & redis")
public class WebSocketConnectionManager implements WebSocketConnection.Listener {
    /** 从连接建立起，必须在 5 秒内完成 Ticket 兑换。 */
    private static final Duration AUTH_TIMEOUT = Duration.ofSeconds(5);
    /** 兑换一次性 Ticket 并复查会话与房间。 */
    private final RoomTicketService roomTicketService;
    /** 协调本实例的 Redis 订阅和房间成员登记。 */
    private final RoomManager roomManager;
    /** 解析弹幕并生成发送帧。 */
    private final JsonMapper jsonMapper;
    /** 每条连接的待发弹幕队列容量。 */
    private final int messageQueueCapacity;
    /** 每次从单连接队列取出的最大弹幕条数。 */
    private final int batchMaxMessages;
    /** 空队列等到首条弹幕后允许继续合批的时间。 */
    private final Duration batchMaxWait;
    /** 按连接 ID 跟踪所有本机连接，包含尚未加入 RoomMemberRegistry 的待认证连接。 */
    private final Map<String, WebSocketConnection> connectionsById = new ConcurrentHashMap<>();
    /** 应用停止时拒绝新连接，并用于处理建连与停止之间的竞态。 */
    private final AtomicBoolean stopping = new AtomicBoolean(false);

    /**
     * 创建连接管理器。
     *
     * <p>队列容量从配置读取，默认每条连接最多积压 100 条弹幕。
     * @param roomTicketService 兑换 Ticket 并复查会话的服务
     * @param roomManager 本实例的房间订阅管理组件
     * @param jsonMapper 传递给弹幕发送器的 JSON 映射器
     * @param messageQueueCapacity 每条连接的待发弹幕队列容量
     * @param batchMaxMessages 单批最多弹幕条数
     * @param batchMaxWaitMillis 第一条弹幕到达后的最长等待毫秒数
     */
    public WebSocketConnectionManager(
            RoomTicketService roomTicketService,
            RoomManager roomManager,
            JsonMapper jsonMapper,
            @Value("${liveflow.room.websocket.queue-capacity:100}") int messageQueueCapacity,
            @Value("${liveflow.room.websocket.batch-max-messages:30}") int batchMaxMessages,
            @Value("${liveflow.room.websocket.batch-max-wait-ms:30}") long batchMaxWaitMillis) {
        this.roomTicketService = roomTicketService;
        this.roomManager = roomManager;
        if (messageQueueCapacity <= 0) {
            throw new IllegalArgumentException("WebSocket 弹幕队列容量必须大于 0");
        }
        this.messageQueueCapacity = messageQueueCapacity;
        if (batchMaxMessages <= 0) {
            throw new IllegalArgumentException("单批弹幕数量必须大于 0");
        }
        if (batchMaxWaitMillis < 0) {
            throw new IllegalArgumentException("微批等待时间不能小于 0");
        }
        this.batchMaxMessages = batchMaxMessages;
        this.batchMaxWait = Duration.ofMillis(batchMaxWaitMillis);
        this.jsonMapper = jsonMapper;
    }

    /**
     * 握手后创建连接与待发队列，登记到本机连接表并启动认证超时等待。
     * 此时连接尚未认证，不能接收弹幕。
     * @param socket 新建立的 WebSocket 连接
     */
    public void open(WebSocketSession socket) {
        if (stopping.get()) {
            closeSocketAsync(socket, CloseStatus.GOING_AWAY);
            return;
        }
        WebSocketConnection connection = new WebSocketConnection(
                socket, AUTH_TIMEOUT, messageQueueCapacity, jsonMapper,
                batchMaxMessages, batchMaxWait,
                this
        );
        // 先登记再启动虚拟线程，使超时回调可以通过 ID 移除连接。
        connectionsById.put(socket.getId(), connection);
        // 登记期间如果服务正在停止，不留下没有超时保护的连接。
        if (stopping.get()) {
            close(connection, CloseStatus.GOING_AWAY);
            return;
        }
        // 启动后再次检查停止标记，覆盖服务在登记连接期间开始关闭的情况。
        connection.startAuthenticationTimeout();
        if (stopping.get()) {
            close(connection, CloseStatus.GOING_AWAY);
        }
    }

    /**
     * 仅允许尚未超时的 WAITING 连接取得一次认证资格。
     * @param socket 提交首帧的会话
     * @return 正在认证的连接，找不到或状态不允许时关闭连接并返回 null
     */
    public WebSocketConnection beginAuthentication(WebSocketSession socket) {
        WebSocketConnection connection = connectionsById.get(socket.getId());
        if (connection == null) {
            closeSocketAsync(socket, CloseStatus.POLICY_VIOLATION);
            return null;
        }
        // 重复首帧、已关闭或已超过截止时间都不能重新开始鉴权。
        if (!connection.tryBeginAuthentication()) {
            close(connection, CloseStatus.POLICY_VIOLATION);
            return null;
        }
        return connection;
    }

    /**
     * 兑换 Ticket，完成房间订阅和成员登记，最后发送认证结果并启动弹幕发送。
     * 失败时关闭连接并清理已登记的成员，已消费的 Ticket 不可重用。
     *
     * @param connection 已进入 AUTHENTICATING 状态的连接
     * @param ticket 从首帧提取的一次性 Ticket
     */
    public void authenticate(WebSocketConnection connection, String ticket) {
        WebSocketSession socket = connection.socket();
        try {
            // 兑换可能访问 Redis 与 MySQL，始终在单连接状态锁外执行。
            RoomTicketBinding binding = roomTicketService.redeem(ticket);
            if (!connection.tryCompleteAuthentication(binding)) {
                // 兑换期间超时或断开，丢弃迟到结果；已消费的 Ticket 不能重用。
                close(connection, CloseStatus.POLICY_VIOLATION);
                return;
            }
            if (!socket.isOpen()) {
                close(connection, CloseStatus.GOING_AWAY);
                return;
            }
            // 订阅在连接状态锁外等待，登记与关闭仍由单连接状态锁协调。
            boolean joined = roomManager.join(binding.roomId(), connection);
            if (!joined) {
                close(connection, CloseStatus.GOING_AWAY);
                return;
            }
            // 仅在 Redis 订阅确认且本机登记完成后回复。
            sendAuthenticated(connection, binding.roomId());
            // 认证消息写出成功后才允许弹幕进入该连接队列。
            // 写出期间可能收到关闭事件，只有仍处于已认证状态的连接才能启动发送线程。
            if (!connection.markReady()) {
                close(connection, CloseStatus.GOING_AWAY);
            }
        } catch (RoomTicketFailure failure) {
            // Ticket 不可用或房间不存在，均终止本次认证。
            close(connection, CloseStatus.POLICY_VIOLATION);
        } catch (SessionFailure failure) {
            handleSessionFailure(connection, failure);
        } catch (RoomTicketStorageException | RoomFailure failure) {
            close(connection, CloseStatus.SERVER_ERROR);
        } catch (IOException failure) {
            close(connection, CloseStatus.SERVER_ERROR);
        } catch (RuntimeException failure) {
            // 意外故障也要关闭连接，避免保留已结束的鉴权状态。
            close(connection, CloseStatus.SERVER_ERROR);
        }
    }

    /**
     * 同步写出认证响应。此时发送线程尚未启动，不会与弹幕并发写入。
     * @throws IOException 底层连接写出失败
     */
    private void sendAuthenticated(WebSocketConnection connection, UUID roomId) throws IOException {
        String payload = "{\"type\":\"authenticated\",\"roomId\":\"" + roomId + "\"}";
        connection.socket().sendMessage(new TextMessage(payload));
    }

    /** 会话失效按策略拒绝，认证服务故障则按服务器错误关闭。 */
    private void handleSessionFailure(WebSocketConnection connection, SessionFailure failure) {
        if (failure.code() == SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE) {
            close(connection, CloseStatus.SERVER_ERROR);
            return;
        }
        close(connection, CloseStatus.POLICY_VIOLATION);
    }

    /**
     * 由当前连接的超时虚拟线程调用；状态已先被标记为关闭。
     * @param connection 已超时的连接对象
     */
    @Override
    public void onAuthenticationTimeout(WebSocketConnection connection) {
        // 超时线程已将状态改为 CLOSED，不能再走依赖 markClosed 成功的关闭路径。
        removeConnection(connection);
        closeSocket(connection.socket(), CloseStatus.POLICY_VIOLATION);
    }

    /** 发送失败时复用连接关闭与房间清理流程。 */
    @Override
    public void onMessageSendFailure(WebSocketConnection connection) {
        close(connection, CloseStatus.SERVER_ERROR);
    }

    /**
     * 根据连接状态关闭，状态缺失时仍尽力关闭 Socket。
     * @param socket 目标连接
     * @param status WebSocket 关闭状态
     */
    public void close(WebSocketSession socket, CloseStatus status) {
        WebSocketConnection connection = connectionsById.get(socket.getId());
        if (connection == null) {
            closeSocketAsync(socket, status);
        } else {
            close(connection, status);
        }
    }

    /**
     * 首次终止状态的调用方负责清理并关闭，避免并发路径重复处理。
     * 超时回调已单独负责关闭；若状态已经 CLOSED，此处不重复关闭。
     * @param connection 连接状态对象
     * @param status WebSocket 关闭状态
     */
    public void close(WebSocketConnection connection, CloseStatus status) {
        // 认证失败、发送故障和服务停止可能同时到达，只有首次关闭的调用方继续。
        if (!connection.markClosed()) {
            return;
        }
        try {
            removeConnection(connection);
        } finally {
            // 房间清理出错时，仍需尝试关闭底层连接。
            closeSocketAsync(connection.socket(), status);
        }
    }

    /** 底层连接已断开，只需释放本地资源。主动关闭可能已移除对应记录。 */
    public void onDisconnected(WebSocketSession socket) {
        WebSocketConnection connection = connectionsById.remove(socket.getId());
        if (connection == null) {
            return;
        }
        connection.markClosed();
        leaveRoom(connection);
    }

    /** 按连接 ID 和对象引用移除记录，避免迟到的回调删除其他连接。 */
    private void removeConnection(WebSocketConnection connection) {
        connectionsById.remove(connection.connectionId(), connection);
        leaveRoom(connection);
    }

    /**
     * 将已登记连接从所属房间移除；登记前断开的连接不需要处理。
     * @param connection 待清理的连接对象
     */
    private void leaveRoom(WebSocketConnection connection) {
        UUID roomId = connection.joinedRoomId();
        if (roomId != null) {
            roomManager.leave(roomId, connection.connectionId());
        }
    }

    /**
     * 在单独的虚拟线程执行可能等待的网络关闭。
     * 虚拟线程不消除关闭操作本身的等待，也不限制并发关闭任务的数量。
     * @param socket 待关闭的连接
     * @param status WebSocket 关闭状态
     */
    private void closeSocketAsync(WebSocketSession socket, CloseStatus status) {
        Thread.startVirtualThread(() -> closeSocket(socket, status));
    }

    /**
     * 尽力关闭；对端可能已断开，状态由调用方预先清理。
     * @param socket 待关闭的连接
     * @param status WebSocket 关闭状态
     */
    private void closeSocket(WebSocketSession socket, CloseStatus status) {
        try {
            if (socket.isOpen()) {
                socket.close(status);
            }
        } catch (IOException ignored) {
            // 不输出消息正文或 Ticket，避免泄漏认证凭证。
        }
    }

    /** 应用停止时禁止新连接，并结束当前管理器维护的连接。 */
    @PreDestroy
    public void shutdown() {
        // 标记后，新建连接路径会拒绝继续进入鉴权流程。
        stopping.set(true);
        for (WebSocketConnection connection : connectionsById.values()) {
            close(connection, CloseStatus.GOING_AWAY);
        }
    }
}
