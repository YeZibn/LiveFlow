package com.liveflow.api.room.websocket.connection;

import com.liveflow.api.room.websocket.message.WebSocketMessageSender;
import com.liveflow.api.room.websocket.room.RoomRegistry;
import com.liveflow.api.room.websocket.room.RoomSubscribeException;
import com.liveflow.core.auth.session.exception.SessionFailure;
import com.liveflow.core.room.ticket.exception.RoomTicketFailure;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.core.room.ticket.service.RoomTicketService;
import jakarta.annotation.PreDestroy;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;

/**
 * 一条连接只启动一个虚拟线程，按顺序完成首帧鉴权、进房、发送和离房。
 *
 * <p>握手成功后先按连接 ID 登记，便于 Spring 回调立即找到连接。只有 Ticket 兑换成功后，
 * 连接才会登记到所属房间。两个索引引用同一个连接对象，关闭时按相反顺序清理。
 */
@Component
@Profile("mysql & redis")
public class WebSocketConnectionManager {
    private static final Logger log = LoggerFactory.getLogger(WebSocketConnectionManager.class);
    /** 从创建连接到登记房间身份的期限，包含等待首帧的时间。 */
    private static final Duration AUTH_TIMEOUT = Duration.ofSeconds(5);
    /** 进入房间流程后，等待旧订阅退出和新订阅确认共用的时长。 */
    private static final Duration SUBSCRIBE_TIMEOUT = Duration.ofSeconds(5);

    private final RoomTicketService ticketService;
    private final RoomRegistry rooms;
    private final WebSocketMessageSender sender;
    private final ObjectReader authenticationReader;
    private final int capacity;
    /** 按底层连接 ID 索引所有连接，包括尚未鉴权、还未登记到房间的连接。 */
    private final Map<String, WebSocketConnection> connections = new ConcurrentHashMap<>();
    /** 由管理器自身的锁保护，防止停机取得快照后又启动新的连接线程。 */
    private boolean stopping;

    /**
     * 各连接共用首帧解析器和发送器。队列容量按条数配置，合批等待时间按毫秒配置。
     *
     * @param ticketService 兑换一次性 Ticket 并校验关联会话
     * @param rooms 保存当前实例的房间及其成员
     * @param json 创建首帧解析器和弹幕发送器所用的 JSON 工具
     * @param capacity 单连接可缓存的弹幕条数
     * @param batchSize 单个下行文本帧允许包含的最大弹幕条数
     * @param batchWaitMillis 从空队列拿到第一条消息后，最多继续等待的毫秒数
     * @throws IllegalArgumentException 容量或批次条数不为正数，或等待时间为负数
     */
    public WebSocketConnectionManager(
            RoomTicketService ticketService,
            RoomRegistry rooms,
            JsonMapper json,
            @Value("${liveflow.room.websocket.queue-capacity:100}") int capacity,
            @Value("${liveflow.room.websocket.batch-max-messages:30}") int batchSize,
            @Value("${liveflow.room.websocket.batch-max-wait-ms:30}") long batchWaitMillis
    ) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("弹幕队列容量必须大于 0");
        }
        this.capacity = capacity;
        this.ticketService = ticketService;
        this.rooms = rooms;
        this.sender = new WebSocketMessageSender(json, batchSize, Duration.ofMillis(batchWaitMillis));
        // 拒绝同名字段和拼接的多个 JSON 值，避免一条消息出现多个候选 Ticket。
        this.authenticationReader = json.readerFor(JsonNode.class)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    }

    /**
     * 登记和启动与停机快照互斥，锁内不等待首帧或网络操作。
     *
     * <p>停机开始后到达的握手会直接关闭，不再创建线程。
     *
     * @param socket 由 Spring 交给处理器的新会话
     */
    public void open(WebSocketSession socket) {
        synchronized (this) {
            if (!stopping) {
                WebSocketConnection connection = new WebSocketConnection(socket, capacity, AUTH_TIMEOUT);
                connections.put(socket.getId(), connection);
                connection.start(() -> runConnection(connection));
                return;
            }
        }
        closeSocket(socket, CloseStatus.GOING_AWAY);
    }

    /**
     * Spring 回调只负责交接首帧，重复消息不能再次兑换 Ticket。
     *
     * @param socket 发送消息的会话
     * @param message 已通过大小检查的文本消息
     */
    public void handleTextMessage(WebSocketSession socket, TextMessage message) {
        WebSocketConnection connection = connections.get(socket.getId());
        if (connection == null || !connection.submitFrame(message.getPayload())) {
            close(socket, CloseStatus.POLICY_VIOLATION);
        }
    }

    /**
     * 认证响应与弹幕由同一线程串行写出。所有退出路径都在 finally 中释放成员关系。
     *
     * <p>进入房间后仍有一段时间不能接收弹幕。此时连接已在成员表中，Redis 回调能找到它，
     * 但只有订阅确认并成功写出 authenticated 后，连接才会接受新的弹幕。
     *
     * <p>无论是鉴权失败、等待超时、正常断开还是写入失败，都从同一个 finally 退出。
     *
     * @param connection 已登记且由当前虚拟线程独占写入的连接
     */
    private void runConnection(WebSocketConnection connection) {
        // 未明确分类的故障默认按服务端错误关闭，避免把存储故障归因于客户端。
        CloseStatus status = CloseStatus.SERVER_ERROR;
        WebSocketSession socket = connection.socket();
        try {
            // 等待首帧期间连接可能被关闭。兑换前再次检查，尽量避免消耗已失效连接的 Ticket。
            String ticket = readTicket(connection.awaitFrame());
            if (connection.isClosed() || connection.authenticationExpired()) {
                status = CloseStatus.POLICY_VIOLATION;
                return;
            }
            // 兑换会访问存储，返回时客户端可能已经断开。
            RoomTicketBinding binding = ticketService.redeem(ticket);
            if (connection.isClosed() || !socket.isOpen()) {
                return;
            }
            // 登记后等待 Redis 确认。即使后续失败，已绑定的房间 ID 仍可用于离房。
            if (!rooms.join(binding, connection, SUBSCRIBE_TIMEOUT)) {
                status = CloseStatus.POLICY_VIOLATION;
                return;
            }

            // 先同步写出认证响应，再允许弹幕入队。期间若连接已关闭，markReady 会拒绝启动发送。
            String response = "{\"type\":\"authenticated\",\"roomId\":\"" + binding.roomId() + "\"}";
            socket.sendMessage(new TextMessage(response));
            if (connection.markReady()) {
                sender.sendLoop(socket, connection.queue());
            }
        } catch (TimeoutException | JacksonException | RoomTicketFailure failure) {
            status = CloseStatus.POLICY_VIOLATION;
        } catch (SessionFailure failure) {
            // 会话服务不可用时保留服务端错误。会话失效等认证问题按协议违规关闭。
            if (failure.code() != SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE) {
                status = CloseStatus.POLICY_VIOLATION;
            }
        } catch (RoomSubscribeException failure) {
            // Ticket 可能已经消费，订阅失败后客户端重连需要重新申请 Ticket。
            status = CloseStatus.SERVICE_OVERLOAD;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            status = CloseStatus.GOING_AWAY;
        } catch (IOException | RuntimeException failure) {
            if (!connection.isClosed()) {
                log.warn("连接 {} 处理失败，异常类型 {}", socket.getId(), failure.getClass().getSimpleName());
            }
        } finally {
            // 外部关闭回调可能先一步标记连接。当前线程仍要清理索引，但无需重复关闭底层会话。
            boolean shouldCloseSocket = connection.markClosed();
            try {
                if (connection.roomId() != null) {
                    rooms.leave(connection.roomId(), connection.connectionId());
                }
            } finally {
                // 仅移除本次登记的连接，离房异常也不能跳过此步骤。
                connections.remove(socket.getId(), connection);
                if (shouldCloseSocket) {
                    closeSocket(socket, status);
                }
            }
        }
    }

    /**
     * 首帧只允许 type 和 ticket 两个字段。此处检查消息结构，Ticket 的有效性由兑换服务判断。
     *
     * @param payload 客户端提交的首帧文本
     * @return ticket 字段的字符串原值
     * @throws JacksonException JSON 无法解析、字段重复或存在尾随内容
     * @throws RoomTicketFailure 消息结构、消息类型或 ticket 字段类型不符合协议
     */
    private String readTicket(String payload) {
        JsonNode input = authenticationReader.readValue(payload);
        if (input == null || !input.isObject() || input.size() != 2) {
            throw new RoomTicketFailure(RoomTicketFailure.Code.TICKET_INVALID);
        }
        JsonNode typeNode = input.path("type");
        if (!typeNode.isString() || !"auth".equals(typeNode.asString())) {
            throw new RoomTicketFailure(RoomTicketFailure.Code.TICKET_INVALID);
        }
        JsonNode ticketNode = input.path("ticket");
        if (!ticketNode.isString()) {
            throw new RoomTicketFailure(RoomTicketFailure.Code.TICKET_INVALID);
        }
        return ticketNode.asString();
    }

    /**
     * 外部故障要同时关闭底层 Socket，避免仅靠中断无法解除阻塞写入。
     *
     * @param socket 由服务端主动终止的会话
     * @param status 告知客户端的关闭原因
     */
    public void close(WebSocketSession socket, CloseStatus status) {
        WebSocketConnection connection = connections.get(socket.getId());
        if (connection == null || connection.markClosed()) {
            closeSocket(socket, status);
        }
    }

    /**
     * 底层已关闭，只需唤醒工作线程让它执行 finally。
     *
     * @param socket Spring 已通知关闭的会话。若连接已从索引移除，则无需再次清理
     */
    public void onDisconnected(WebSocketSession socket) {
        WebSocketConnection connection = connections.get(socket.getId());
        if (connection != null) {
            connection.markClosed();
        }
    }

    /** 尝试关闭仍然打开的会话。对端可能在检查之后断开，关闭失败只记录连接 ID。 */
    private void closeSocket(WebSocketSession socket, CloseStatus status) {
        try {
            if (socket.isOpen()) {
                socket.close(status);
            }
        } catch (IOException failure) {
            log.debug("连接 {} 已断开", socket.getId());
        }
    }

    /**
     * 先停止接收连接，再统一请求关闭。所有线程共享等待预算。
     *
     * <p>先向所有连接发出关闭请求，再从这一刻开始共用五秒等待时间。
     *
     * <p>等待到期只记录仍在运行的连接，不能强制终止正在进行的网络操作。
     */
    @PreDestroy
    public void shutdown() {
        List<WebSocketConnection> active;
        synchronized (this) {
            stopping = true;
            active = List.copyOf(connections.values());
        }
        for (WebSocketConnection connection : active) {
            close(connection.socket(), CloseStatus.GOING_AWAY);
        }
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        for (WebSocketConnection connection : active) {
            try {
                if (!connection.awaitExit(Duration.ofNanos(Math.max(0, deadline - System.nanoTime())))) {
                    log.warn("连接线程未及时退出 {}", connection.connectionId());
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
