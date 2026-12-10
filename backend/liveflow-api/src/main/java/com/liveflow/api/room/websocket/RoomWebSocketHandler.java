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
 * <p>握手成功后等待认证首帧；兑换成功并登记本机连接后返回 authenticated。
 * 当前不实现跨实例广播、心跳、在线 Session 复查或连接数量上限。
 */
@Component
@Profile("mysql & redis")
public class RoomWebSocketHandler extends TextWebSocketHandler {
    /** 从连接建立起，必须在 5 秒内完成 Ticket 兑换。 */
    private static final Duration AUTH_TIMEOUT = Duration.ofSeconds(5);
    /** 认证文本消息的最大载荷大小，单位为字节。 */
    private static final int AUTH_FRAME_MAX_BYTES = 1024;
    /** 鉴权通过后供后续房间登记读取的可信绑定属性。 */
    public static final String BINDING_ATTRIBUTE = RoomTicketBinding.class.getName();
    /** 兑换一次性 Ticket 并复查会话与房间。 */
    private final RoomTicketService roomTicketService;
    /** 本实例的房间连接集合。 */
    private final RoomConnections roomConnections;
    /** 使用严格读取选项解析客户端认证首帧。 */
    private final ObjectReader authReader;
    /** 本机连接状态；连接关闭或失败时按 ID 删除。 */
    private final Map<String, PendingConnection> connections = new ConcurrentHashMap<>();
    /** 应用停止时拒绝新连接，并用于处理建连与停止之间的竞态。 */
    private final AtomicBoolean stopping = new AtomicBoolean(false);

    /** @param roomTicketService Ticket 服务 @param roomConnections 本机连接表 @param json JSON 映射器 */
    public RoomWebSocketHandler(RoomTicketService roomTicketService, RoomConnections roomConnections, JsonMapper json) {
        this.roomTicketService = roomTicketService;
        this.roomConnections = roomConnections;
        // 拒绝重复字段和对象后的第二个 JSON 值。
        this.authReader = json.readerFor(JsonNode.class)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    }

    /** 握手后登记连接并启动单连接的鉴权超时等待；此时连接尚未认证。 */
    @Override
    public void afterConnectionEstablished(WebSocketSession socket) {
        if (stopping.get()) {
            closeAsync(socket, CloseStatus.GOING_AWAY);
            return;
        }
        // 认证阶段只需一条小文本，先设置容器侧消息大小上限。
        socket.setTextMessageSizeLimit(AUTH_FRAME_MAX_BYTES);
        PendingConnection pending = new PendingConnection(socket, AUTH_TIMEOUT, this::onAuthenticationTimeout);
        // 先登记再启动虚拟线程，使超时回调可以通过 ID 移除连接。
        connections.put(socket.getId(), pending);
        // 登记期间如果服务正在停止，不留下没有超时保护的连接。
        if (stopping.get()) {
            closeConnection(pending, CloseStatus.GOING_AWAY);
            return;
        }
        pending.startTimeout();
        if (stopping.get()) closeConnection(pending, CloseStatus.GOING_AWAY);
    }

    /** 当前只接受一次 auth 首帧；Ticket 绑定由服务端存储决定。 */
    @Override
    protected void handleTextMessage(WebSocketSession socket, TextMessage message) {
        PendingConnection pending = connections.get(socket.getId());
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
            // 登记与关闭由单连接状态锁协调；回调只修改本机内存集合。
            boolean joined = pending.joinIfAuthenticated(binding.roomId(),
                    () -> roomConnections.join(binding.roomId(), socket));
            if (!joined) {
                closeConnection(pending, CloseStatus.GOING_AWAY);
                return;
            }
            // 绑定来自服务端 Ticket 记录，后续广播可读取此可信属性。
            socket.getAttributes().put(BINDING_ATTRIBUTE, binding);
            // 本机登记完成；跨实例订阅与广播尚未接入，暂不发送 ready。
            String payload = "{\"type\":\"authenticated\",\"roomId\":\"" + binding.roomId() + "\"}";
            socket.sendMessage(new TextMessage(payload));
        } catch (JacksonException | RoomTicketFailure failure) {
            // 首帧格式错误、Ticket 不可用或房间不存在，均终止本次认证。
            closeConnection(pending, CloseStatus.POLICY_VIOLATION);
        } catch (SessionFailure failure) {
            CloseStatus status = failure.code() == SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE
                    ? CloseStatus.SERVER_ERROR : CloseStatus.POLICY_VIOLATION;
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

    /** 当前协议不接受二进制消息。 */
    @Override
    protected void handleBinaryMessage(WebSocketSession socket, BinaryMessage message) {
        closeFromEvent(socket, CloseStatus.POLICY_VIOLATION);
    }

    /** 传输错误时终止连接并清理状态。 */
    @Override
    public void handleTransportError(WebSocketSession socket, Throwable failure) {
        closeFromEvent(socket, CloseStatus.SERVER_ERROR);
    }

    /** 客户端或服务端关闭后的幂等清理，同时中断尚在等待的虚拟线程。 */
    @Override
    public void afterConnectionClosed(WebSocketSession socket, CloseStatus status) {
        // 客户端关闭、服务端主动关闭及传输故障可能同时触发清理。
        PendingConnection pending = connections.remove(socket.getId());
        if (pending != null) {
            pending.markClosed();
            removeFromRoom(pending);
        }
    }

    /**
     * 只接受包含 type 和 ticket 两个字符串字段的认证 JSON。
     * 不允许首帧自报 userId、sessionId 或 roomId；这些信息来自服务端 Ticket 绑定。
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

    /** 由当前连接的超时虚拟线程调用；状态已先被标记为关闭。 */
    private void onAuthenticationTimeout(PendingConnection pending) {
        // 条件移除确保只删除与该回调匹配的状态，不误删其他状态对象。
        connections.remove(pending.socket().getId(), pending);
        removeFromRoom(pending);
        closeQuietly(pending.socket(), CloseStatus.POLICY_VIOLATION);
    }

    /** 根据连接状态关闭，状态缺失时仍尽力关闭 Socket。 */
    private void closeFromEvent(WebSocketSession socket, CloseStatus status) {
        PendingConnection pending = connections.get(socket.getId());
        if (pending == null) closeAsync(socket, status);
        else closeConnection(pending, status);
    }

    /**
     * 首次终止状态的调用方负责清理并关闭，避免并发路径重复处理。
     * 超时回调已单独负责关闭；若状态已经 CLOSED，此处不重复关闭。
     */
    private void closeConnection(PendingConnection pending, CloseStatus status) {
        if (!pending.markClosed()) return;
        connections.remove(pending.socket().getId(), pending);
        removeFromRoom(pending);
        closeAsync(pending.socket(), status);
    }

    /** 将已登记连接从所属房间移除；登记前断开的连接不需要处理。 */
    private void removeFromRoom(PendingConnection pending) {
        java.util.UUID roomId = pending.roomId();
        if (roomId != null) roomConnections.leave(roomId, pending.socket().getId());
    }

    /**
     * 在单独的虚拟线程执行可能等待的网络关闭。
     * 虚拟线程不消除关闭操作本身的等待，也不限制并发关闭任务的数量。
     */
    private void closeAsync(WebSocketSession socket, CloseStatus status) {
        Thread.startVirtualThread(() -> closeQuietly(socket, status));
    }

    /** 尽力关闭；对端可能已断开，状态由调用方预先清理。 */
    private void closeQuietly(WebSocketSession socket, CloseStatus status) {
        try {
            if (socket.isOpen()) socket.close(status);
        } catch (IOException ignored) {
            // 不输出消息正文或 Ticket，避免泄漏认证凭证。
        }
    }

    /** 应用停止时禁止新连接，并结束当前 Handler 维护的连接。 */
    @PreDestroy
    public void shutdown() {
        // 标记后，新建连接路径会拒绝继续进入鉴权流程。
        stopping.set(true);
        for (PendingConnection pending : connections.values()) {
            closeConnection(pending, CloseStatus.GOING_AWAY);
        }
    }
}
