package com.liveflow.api.room.websocket;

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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.BinaryMessage;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;

/**
 * 房间 WebSocket 入口：首帧 Ticket 鉴权与连接清理。
 *
 * <p>握手成功后等待认证首帧；兑换成功、订阅确认并登记本机连接后返回 authenticated。
 * authenticated 发送成功后启动微批发送；当前不实现心跳、在线 Session 复查或连接数量上限。
 */
@Component
@Profile("mysql & redis")
public class RoomWebSocketHandler extends TextWebSocketHandler {
    /** 从连接建立起，必须在 5 秒内完成 Ticket 兑换。 */
    private static final Duration AUTH_TIMEOUT = Duration.ofSeconds(5);
    /** 认证文本消息的最大载荷大小，单位为字节。 */
    private static final int AUTH_FRAME_MAX_BYTES = 1024;
    /** 房间登记成功后写入 Socket 属性的服务端 Ticket 绑定。 */
    public static final String BINDING_ATTRIBUTE = RoomTicketBinding.class.getName();
    /** 兑换一次性 Ticket 并复查会话与房间。 */
    private final RoomTicketService roomTicketService;
    /** 协调本实例的 Redis 订阅和房间成员登记。 */
    private final RoomSubscriptions roomSubscriptions;
    /** 使用严格读取选项解析客户端认证首帧。 */
    private final ObjectReader authReader;
    /** 解析弹幕并生成发送帧。 */
    private final JsonMapper json;
    /** 每条连接的待发弹幕队列容量。 */
    private final int messageQueueCapacity;
    /** 每次从单连接队列取出的最大弹幕条数。 */
    private final int batchMaxMessages;
    /** 空队列等到首条弹幕后允许继续合批的时间。 */
    private final Duration batchMaxWait;
    /** 按连接 ID 跟踪所有本机连接，包含尚未加入 RoomConnections 的待认证连接。 */
    private final Map<String, WebSocketConnection> connections = new ConcurrentHashMap<>();
    /** 应用停止时拒绝新连接，并用于处理建连与停止之间的竞态。 */
    private final AtomicBoolean stopping = new AtomicBoolean(false);

    /**
     * 创建房间 WebSocket 处理器。
     *
     * <p>队列容量从配置读取，未配置时暂用 100 作为测试初值。
     * @param roomTicketService 兑换 Ticket 并复查会话的服务
     * @param roomSubscriptions 本实例的房间订阅管理组件
     * @param json 解析认证首帧的 JSON 映射器
     * @param messageQueueCapacity 每条连接的待发弹幕队列容量
     * @param batchMaxMessages 单批最多弹幕条数
     * @param batchMaxWaitMillis 第一条弹幕到达后的最长等待毫秒数
     */
    public RoomWebSocketHandler(RoomTicketService roomTicketService, RoomSubscriptions roomSubscriptions, JsonMapper json,
            @Value("${liveflow.room.websocket.queue-capacity:100}") int messageQueueCapacity,
            @Value("${liveflow.room.websocket.batch-max-messages:30}") int batchMaxMessages,
            @Value("${liveflow.room.websocket.batch-max-wait-ms:30}") long batchMaxWaitMillis) {
        this.roomTicketService = roomTicketService;
        this.roomSubscriptions = roomSubscriptions;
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
        this.json = json;
        // 拒绝重复字段和对象后的第二个 JSON 值。
        this.authReader = json.readerFor(JsonNode.class)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    }

    /**
     * 握手后创建连接与待发队列，登记到 Handler 连接表并启动认证超时等待。
     * 此时连接尚未认证，不能接收弹幕。
     * @param socket 新建立的 WebSocket 连接
     */
    @Override
    public void afterConnectionEstablished(WebSocketSession socket) {
        if (stopping.get()) {
            closeAsync(socket, CloseStatus.GOING_AWAY);
            return;
        }
        // 认证阶段只需一条小文本，先设置容器侧消息大小上限。
        socket.setTextMessageSizeLimit(AUTH_FRAME_MAX_BYTES);
        WebSocketConnection pending = new WebSocketConnection(socket, AUTH_TIMEOUT, messageQueueCapacity,
                json, batchMaxMessages, batchMaxWait, this::onAuthenticationTimeout, this::onMessageSendFailure);
        // 先登记再启动虚拟线程，使超时回调可以通过 ID 移除连接。
        connections.put(socket.getId(), pending);
        // 登记期间如果服务正在停止，不留下没有超时保护的连接。
        if (stopping.get()) {
            closeConnection(pending, CloseStatus.GOING_AWAY);
            return;
        }
        // 启动后再次检查停止标记，覆盖服务在登记连接期间开始关闭的情况。
        pending.startTimeout();
        if (stopping.get()) {
            closeConnection(pending, CloseStatus.GOING_AWAY);
        }
    }

    /**
     * 处理客户端文本消息；当前只接受一次 auth 首帧，Ticket 绑定由服务端存储决定。
     * 认证、房间订阅和登记成功后发送 authenticated，再将连接标记为 READY。
     * @param socket 当前 WebSocket 连接
     * @param message 客户端发送的文本消息
     */
    @Override
    protected void handleTextMessage(WebSocketSession socket, TextMessage message) {
        WebSocketConnection pending = connections.get(socket.getId());
        if (pending == null) {
            closeAsync(socket, CloseStatus.POLICY_VIOLATION);
            return;
        }
        // 重复首帧、已关闭或已超过截止时间都不能重新开始鉴权。
        if (!pending.tryBeginAuthentication()) {
            closeConnection(pending, CloseStatus.POLICY_VIOLATION);
            return;
        }
        if (message.getPayloadLength() > AUTH_FRAME_MAX_BYTES) {
            closeConnection(pending, CloseStatus.TOO_BIG_TO_PROCESS);
            return;
        }
        try {
            String ticket = readTicket(message.getPayload());
            // 兑换可能访问 Redis 与 MySQL，始终在单连接状态锁外执行。
            RoomTicketBinding binding = roomTicketService.redeem(ticket);
            if (!pending.tryCompleteAuthentication()) {
                // 兑换期间超时或断开，丢弃迟到结果；已消费的 Ticket 不能重用。
                closeConnection(pending, CloseStatus.POLICY_VIOLATION);
                return;
            }
            if (!socket.isOpen()) {
                closeConnection(pending, CloseStatus.GOING_AWAY);
                return;
            }
            // 订阅在连接状态锁外等待，登记与关闭仍由单连接状态锁协调。
            boolean joined = roomSubscriptions.join(binding.roomId(), pending);
            if (!joined) {
                closeConnection(pending, CloseStatus.GOING_AWAY);
                return;
            }
            // 保存服务端确认的身份和房间信息。广播通过 RoomConnections 查找连接。
            socket.getAttributes().put(BINDING_ATTRIBUTE, binding);
            // 仅在 Redis 订阅确认且本机登记完成后回复。
            String payload = "{\"type\":\"authenticated\",\"roomId\":\"" + binding.roomId() + "\"}";
            socket.sendMessage(new TextMessage(payload));
            // 认证消息写出成功后才允许弹幕进入该连接队列。
            // 写出期间可能收到关闭事件，只有仍处于已认证状态的连接才能启动发送线程。
            if (!pending.markReady()) {
                closeConnection(pending, CloseStatus.GOING_AWAY);
            }
        } catch (JacksonException | RoomTicketFailure failure) {
            // 首帧格式错误、Ticket 不可用或房间不存在，均终止本次认证。
            closeConnection(pending, CloseStatus.POLICY_VIOLATION);
        } catch (SessionFailure failure) {
            CloseStatus status = CloseStatus.POLICY_VIOLATION;
            if (failure.code() == SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE) {
                status = CloseStatus.SERVER_ERROR;
            }
            closeConnection(pending, status);
        } catch (RoomTicketStorageException | RoomFailure failure) {
            closeConnection(pending, CloseStatus.SERVER_ERROR);
        } catch (IOException failure) {
            closeConnection(pending, CloseStatus.SERVER_ERROR);
        } catch (RuntimeException failure) {
            // 意外故障也要关闭连接，避免保留已结束的鉴权状态。
            closeConnection(pending, CloseStatus.SERVER_ERROR);
        }
    }

    /**
     * 当前协议不接受二进制消息，收到后终止连接。
     * @param socket 当前 WebSocket 连接
     * @param message 客户端发送的二进制消息
     */
    @Override
    protected void handleBinaryMessage(WebSocketSession socket, BinaryMessage message) {
        closeFromEvent(socket, CloseStatus.POLICY_VIOLATION);
    }

    /**
     * 传输错误时终止连接并清理状态。
     * @param socket 发生错误的连接
     * @param failure 底层传输异常
     */
    @Override
    public void handleTransportError(WebSocketSession socket, Throwable failure) {
        closeFromEvent(socket, CloseStatus.SERVER_ERROR);
    }

    /**
     * 客户端或服务端关闭后的幂等清理，同时中断尚在等待的认证超时线程。
     * @param socket 已关闭的连接
     * @param status WebSocket 关闭状态
     */
    @Override
    public void afterConnectionClosed(WebSocketSession socket, CloseStatus status) {
        // 此时底层连接已经关闭，只清理本地状态。主动关闭路径可能已先移除了连接。
        WebSocketConnection pending = connections.remove(socket.getId());
        if (pending != null) {
            pending.markClosed();
            removeFromRoom(pending);
        }
    }

    /**
     * 只接受包含 type 和 ticket 两个字符串字段的认证 JSON。
     * 不允许首帧自报 userId、sessionId 或 roomId；这些信息来自服务端 Ticket 绑定。
     * @param payload 客户端发送的认证 JSON
     * @return Ticket 原文
     * @throws JacksonException JSON 无法解析
     * @throws RoomTicketFailure 认证首帧结构无效
     */
    private String readTicket(String payload) {
        JsonNode input = authReader.readValue(payload);
        if (input == null || !input.isObject() || input.size() != 2
                || !input.path("type").isString() || !"auth".equals(input.get("type").asString())
                || !input.path("ticket").isString()) {
            throw new RoomTicketFailure(RoomTicketFailure.Code.TICKET_INVALID);
        }
        return input.get("ticket").asString();
    }

    /**
     * 由当前连接的超时虚拟线程调用；状态已先被标记为关闭。
     * @param pending 已超时的连接对象
     */
    private void onAuthenticationTimeout(WebSocketConnection pending) {
        // 超时线程已将状态改为 CLOSED，不能再走依赖 markClosed 成功的关闭路径。
        connections.remove(pending.socket().getId(), pending);
        removeFromRoom(pending);
        closeQuietly(pending.socket(), CloseStatus.POLICY_VIOLATION);
    }

    /** 发送失败时复用连接关闭与房间清理流程。 */
    private void onMessageSendFailure(WebSocketConnection connection) {
        closeConnection(connection, CloseStatus.SERVER_ERROR);
    }

    /**
     * 根据连接状态关闭，状态缺失时仍尽力关闭 Socket。
     * @param socket 目标连接
     * @param status WebSocket 关闭状态
     */
    private void closeFromEvent(WebSocketSession socket, CloseStatus status) {
        WebSocketConnection pending = connections.get(socket.getId());
        if (pending == null) {
            closeAsync(socket, status);
        } else {
            closeConnection(pending, status);
        }
    }

    /**
     * 首次终止状态的调用方负责清理并关闭，避免并发路径重复处理。
     * 超时回调已单独负责关闭；若状态已经 CLOSED，此处不重复关闭。
     * @param pending 连接状态对象
     * @param status WebSocket 关闭状态
     */
    private void closeConnection(WebSocketConnection pending, CloseStatus status) {
        // 认证失败、发送故障和服务停止可能同时到达，只有首次关闭的调用方继续。
        if (!pending.markClosed()) {
            return;
        }
        connections.remove(pending.socket().getId(), pending);
        removeFromRoom(pending);
        // 先完成本地清理，再异步关闭网络连接，避免关闭回调重复处理房间登记。
        closeAsync(pending.socket(), status);
    }

    /**
     * 将已登记连接从所属房间移除；登记前断开的连接不需要处理。
     * @param pending 待清理的连接对象
     */
    private void removeFromRoom(WebSocketConnection pending) {
        java.util.UUID roomId = pending.roomId();
        if (roomId != null) {
            roomSubscriptions.leave(roomId, pending.socket().getId());
        }
    }

    /**
     * 在单独的虚拟线程执行可能等待的网络关闭。
     * 虚拟线程不消除关闭操作本身的等待，也不限制并发关闭任务的数量。
     * @param socket 待关闭的连接
     * @param status WebSocket 关闭状态
     */
    private void closeAsync(WebSocketSession socket, CloseStatus status) {
        Thread.startVirtualThread(() -> closeQuietly(socket, status));
    }

    /**
     * 尽力关闭；对端可能已断开，状态由调用方预先清理。
     * @param socket 待关闭的连接
     * @param status WebSocket 关闭状态
     */
    private void closeQuietly(WebSocketSession socket, CloseStatus status) {
        try {
            if (socket.isOpen()) {
                socket.close(status);
            }
        } catch (IOException ignored) {
            // 不输出消息正文或 Ticket，避免泄漏认证凭证。
        }
    }

    /** 应用停止时禁止新连接，并结束当前 Handler 维护的连接。 */
    @PreDestroy
    public void shutdown() {
        // 标记后，新建连接路径会拒绝继续进入鉴权流程。
        stopping.set(true);
        for (WebSocketConnection pending : connections.values()) {
            closeConnection(pending, CloseStatus.GOING_AWAY);
        }
    }
}
