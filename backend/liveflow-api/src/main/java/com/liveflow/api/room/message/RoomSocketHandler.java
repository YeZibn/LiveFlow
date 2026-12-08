package com.liveflow.api.room.message;

import com.liveflow.core.auth.AuthFailure;
import com.liveflow.core.auth.session.AuthSessionStore;
import com.liveflow.core.room.message.RoomMessageBroadcast;
import com.liveflow.core.room.message.RoomMessageFailure;
import com.liveflow.core.room.message.RoomTicketService;
import com.liveflow.core.room.message.RoomTicketStore.Binding;
import com.liveflow.core.room.service.RoomExistenceStore;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.websocket.Session;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import org.apache.tomcat.websocket.Constants;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.web.server.context.WebServerGracefulShutdownLifecycle;
import org.springframework.context.SmartLifecycle;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;
import org.springframework.web.socket.BinaryMessage;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.PongMessage;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.adapter.NativeWebSocketSession;
import org.springframework.web.socket.handler.AbstractWebSocketHandler;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;

/**
 * 房间 WebSocket 入口协调器：负责连接名额控制、连接注册表、首帧票据鉴权与启停生命周期，
 * 并将单连接写出/心跳委托给 {@link RoomConnection}，将房间订阅/微批扇出委托给 {@link RoomFanout}，
 * 将在线登录会话批量复查委托给 {@link RoomSessionRecheck}。
 */
@Component
public class RoomSocketHandler extends AbstractWebSocketHandler implements SmartLifecycle {
    private static final int AUTH_FRAME_LIMIT = 1024;
    private static final long DEFAULT_SUBSCRIPTION_GRACE_MILLIS = 5_000;

    private final RoomTicketService tickets;
    private final JsonMapper json;
    private final ObjectReader reader;
    private final long writeTimeoutMillis;
    private final Semaphore capacity;
    private final Semaphore unauthenticated;
    private final RoomConnection.Config connectionConfig;
    private final RoomConnection.Metrics connectionMetrics;
    private final Map<String, RoomConnection> connections = new ConcurrentHashMap<>();
    private final RoomFanout fanout;
    private final RoomSessionRecheck sessionRecheck;
    private volatile boolean stopped;

    public RoomSocketHandler(RoomTicketService tickets, AuthSessionStore sessions, RoomMessageBroadcast broadcast,
            MeterRegistry metrics, JsonMapper json,
            int connectionLimit, int pendingLimit, int queueCapacity,
            long authSeconds, long recheckSeconds, long writeMillis,
            long batchWindowMillis, int batchMaxSize, int batchMaxBytes) {
        this(tickets, sessions, broadcast, metrics, json,
                connectionLimit, pendingLimit, queueCapacity, authSeconds, recheckSeconds, writeMillis,
                batchWindowMillis, batchMaxSize, batchMaxBytes, 50, 100, 2, 20_000, 10_000);
    }

    public RoomSocketHandler(RoomTicketService tickets, AuthSessionStore sessions, RoomMessageBroadcast broadcast,
            MeterRegistry metrics, JsonMapper json,
            int connectionLimit, int pendingLimit, int queueCapacity,
            long authSeconds, long recheckSeconds, long writeMillis,
            long batchWindowMillis, int batchMaxSize, int batchMaxBytes,
            int retainMessages, int maxQueuedMessages, long queueStaleSeconds) {
        this(tickets, sessions, broadcast, metrics, json,
                connectionLimit, pendingLimit, queueCapacity, authSeconds, recheckSeconds, writeMillis,
                batchWindowMillis, batchMaxSize, batchMaxBytes, retainMessages, maxQueuedMessages, queueStaleSeconds,
                20_000, 10_000);
    }

    @Autowired
    public RoomSocketHandler(RoomTicketService tickets, AuthSessionStore sessions, RoomMessageBroadcast broadcast,
            MeterRegistry metrics, JsonMapper json,
            @Value("${liveflow.room-messages.connection-limit:512}") int connectionLimit,
            @Value("${liveflow.room-messages.pending-limit:64}") int pendingLimit,
            @Value("${liveflow.room-messages.queue-capacity:128}") int queueCapacity,
            @Value("${liveflow.room-messages.auth-seconds:5}") long authSeconds,
            @Value("${liveflow.room-messages.recheck-seconds:15}") long recheckSeconds,
            @Value("${liveflow.room-messages.write-millis:5000}") long writeMillis,
            @Value("${liveflow.room-messages.batch-window-millis:80}") long batchWindowMillis,
            @Value("${liveflow.room-messages.batch-max-size:20}") int batchMaxSize,
            @Value("${liveflow.room-messages.batch-max-bytes:16384}") int batchMaxBytes,
            @Value("${liveflow.room-messages.queue-retain-messages:50}") int retainMessages,
            @Value("${liveflow.room-messages.queue-max-messages:100}") int maxQueuedMessages,
            @Value("${liveflow.room-messages.queue-stale-seconds:2}") long queueStaleSeconds,
            @Value("${liveflow.room-messages.heartbeat-interval-millis:20000}") long heartbeatIntervalMillis,
            @Value("${liveflow.room-messages.heartbeat-timeout-millis:10000}") long heartbeatTimeoutMillis) {
        this(tickets, sessions, broadcast, metrics, json,
                connectionLimit, pendingLimit, queueCapacity,
                Duration.ofSeconds(authSeconds).toMillis(),
                Duration.ofSeconds(recheckSeconds).toMillis(),
                writeMillis, batchWindowMillis, batchMaxSize, batchMaxBytes,
                retainMessages, maxQueuedMessages, queueStaleSeconds,
                heartbeatIntervalMillis, heartbeatTimeoutMillis, DEFAULT_SUBSCRIPTION_GRACE_MILLIS);
    }

    RoomSocketHandler(RoomTicketService tickets, AuthSessionStore sessions, RoomMessageBroadcast broadcast,
            MeterRegistry metrics, JsonMapper json,
            int connectionLimit, int pendingLimit, int queueCapacity,
            long authMillis, long recheckMillis, long writeMillis,
            long batchWindowMillis, int batchMaxSize, int batchMaxBytes,
            int retainMessages, int maxQueuedMessages, long queueStaleSeconds,
            long heartbeatIntervalMillis, long heartbeatTimeoutMillis, long subscriptionGraceMillis) {
        if (connectionLimit < 1 || pendingLimit < 1 || queueCapacity < 1
                || authMillis < 1 || recheckMillis < 1 || writeMillis < 1
                || batchWindowMillis < 0 || batchMaxSize < 1 || batchMaxBytes < 1
                || retainMessages < 1 || maxQueuedMessages < retainMessages || queueStaleSeconds < 1
                || heartbeatIntervalMillis < 1 || heartbeatTimeoutMillis < 1 || subscriptionGraceMillis < 0) {
            throw new IllegalArgumentException("房间连接上限、队列容量、丢旧保新水位、微批参数和心跳时间参数无效");
        }
        this.tickets = tickets;
        this.json = json;
        this.reader = json.readerFor(JsonNode.class).with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.writeTimeoutMillis = writeMillis;
        this.capacity = new Semaphore(connectionLimit);
        this.unauthenticated = new Semaphore(pendingLimit);
        this.connectionConfig = new RoomConnection.Config(
                queueCapacity, retainMessages, maxQueuedMessages,
                Duration.ofSeconds(queueStaleSeconds).toNanos(),
                Duration.ofMillis(authMillis).toNanos(),
                Duration.ofMillis(heartbeatIntervalMillis).toNanos(),
                Duration.ofMillis(heartbeatTimeoutMillis).toNanos());
        this.connectionMetrics = new RoomConnection.Metrics(
                metrics.counter("liveflow.room.messages.websocket.slow"),
                metrics.counter("liveflow.room.messages.websocket.sent.bytes"),
                metrics.counter("liveflow.room.ws.dropped.frames", "reason", "overflow"),
                metrics.counter("liveflow.room.ws.dropped.messages", "reason", "overflow"),
                metrics.counter("liveflow.room.ws.dropped.frames", "reason", "stale"),
                metrics.counter("liveflow.room.ws.dropped.messages", "reason", "stale"));
        this.fanout = new RoomFanout(broadcast, json,
                Duration.ofMillis(batchWindowMillis).toNanos(), batchMaxSize, batchMaxBytes,
                Duration.ofMillis(subscriptionGraceMillis).toNanos(),
                connection -> fail(connection, "ROOM_MESSAGES_UNAVAILABLE", "弹幕订阅暂不可用", CloseStatus.SERVER_ERROR));
        this.sessionRecheck = new RoomSessionRecheck(sessions, connections::values,
                Duration.ofMillis(recheckMillis).toNanos(),
                this::failAuth,
                connection -> fail(connection, "AUTH_SERVICE_UNAVAILABLE", "认证服务暂不可用", CloseStatus.SERVER_ERROR));
    }

    /**
     * @param socket 完成协议升级的连接
     * @throws IOException 过载连接关闭失败
     */
    @Override
    public void afterConnectionEstablished(WebSocketSession socket) throws IOException {
        if (stopped || !capacity.tryAcquire()) {
            socket.close(CloseStatus.SERVICE_OVERLOAD);
            return;
        }
        if (!unauthenticated.tryAcquire()) {
            capacity.release();
            socket.close(CloseStatus.SERVICE_OVERLOAD);
            return;
        }
        socket.setTextMessageSizeLimit(AUTH_FRAME_LIMIT);
        if (socket instanceof NativeWebSocketSession nativeSocket) {
            Session tomcat = nativeSocket.getNativeSession(Session.class);
            if (tomcat != null) tomcat.getUserProperties().put(Constants.BLOCKING_SEND_TIMEOUT_PROPERTY, writeTimeoutMillis);
        }
        var connection = new RoomConnection(socket, connectionConfig, connectionMetrics,
                roomId -> text(new RoomFrame("ready", roomId)),
                unauthenticated::release, capacity::release, this::onConnectionExited);
        connections.put(socket.getId(), connection);
        if (stopped) connection.close(CloseStatus.GOING_AWAY, null);
        connection.start();
    }

    /**
     * @param socket 发来首帧的连接
     * @param frame 唯一允许的应用层上行帧
     */
    @Override
    protected void handleTextMessage(WebSocketSession socket, TextMessage frame) {
        var connection = connections.get(socket.getId());
        if (connection == null || !connection.beginAuthenticating()) return;
        try {
            JsonNode input = reader.readValue(frame.getPayload());
            if (input == null || !input.isObject() || input.size() != 2 || !input.path("type").isString()
                    || !"auth".equals(input.get("type").asString()) || !input.path("ticket").isString()) {
                throw new RoomMessageFailure(RoomMessageFailure.Code.INVALID_REQUEST);
            }
            Binding binding = tickets.redeem(input.get("ticket").asString());
            fanout.join(connection, binding);
        } catch (RoomMessageFailure failure) {
            fail(connection, failure.code().name(), failure.getMessage(), CloseStatus.POLICY_VIOLATION);
        } catch (AuthFailure failure) {
            failAuth(connection, failure);
        } catch (JacksonException failure) {
            fail(connection, "INVALID_REQUEST", "连接消息格式无效", CloseStatus.POLICY_VIOLATION);
        } catch (RoomExistenceStore.Unavailable | DataAccessException | TransactionException failure) {
            fail(connection, "ROOM_MESSAGES_UNAVAILABLE", "弹幕服务暂不可用", CloseStatus.SERVER_ERROR);
        }
    }

    /**
     * @param socket 当前连接
     * @param frame 客户端的协议心跳回复
     */
    @Override
    protected void handlePongMessage(WebSocketSession socket, PongMessage frame) {
        var connection = connections.get(socket.getId());
        if (connection != null) connection.onPong();
    }

    /**
     * @param socket 违规连接
     * @param frame 无需解析的二进制帧
     */
    @Override
    protected void handleBinaryMessage(WebSocketSession socket, BinaryMessage frame) {
        disconnect(socket, CloseStatus.BAD_DATA);
    }

    /**
     * @param socket 传输失败的连接
     * @param failure 容器异常
     */
    @Override
    public void handleTransportError(WebSocketSession socket, Throwable failure) {
        disconnect(socket, CloseStatus.SERVER_ERROR);
    }

    /**
     * @param socket 已关闭的连接
     * @param status 容器关闭状态
     */
    @Override
    public void afterConnectionClosed(WebSocketSession socket, CloseStatus status) {
        disconnect(socket, status);
    }

    /** 独立的在线登录会话批量复查入口（每批最多 100 条，Redis Pipeline）。 */
    @Scheduled(fixedDelay = 250)
    void recheckSessions() {
        sessionRecheck.recheckDue();
    }

    /** @return 先等待容器排空 HTTP，再关闭连接，最后停止 Kafka。 */
    @Override
    public int getPhase() {
        return WebServerGracefulShutdownLifecycle.SMART_LIFECYCLE_PHASE - 1;
    }

    /** 允许接收房间连接。 */
    @Override
    public synchronized void start() {
        stopped = false;
        fanout.start();
    }

    /** @return 当前实例尚未进入连接关闭阶段 */
    @Override
    public boolean isRunning() {
        return !stopped;
    }

    /** 停止接受连接，撤销订阅并逐条关闭已有连接。 */
    @Override
    public void stop() {
        stopped = true;
        fanout.stop();
        connections.values().forEach(connection -> connection.close(CloseStatus.GOING_AWAY, null));
    }

    private void onConnectionExited(RoomConnection connection) {
        connections.remove(connection.id(), connection);
        fanout.leave(connection.attachedRoomId(), connection);
    }

    private void failAuth(RoomConnection connection, AuthFailure failure) {
        CloseStatus status = failure.code() == AuthFailure.Code.AUTH_SERVICE_UNAVAILABLE
                ? CloseStatus.SERVER_ERROR : CloseStatus.POLICY_VIOLATION;
        fail(connection, failure.code().name(), failure.getMessage(), status);
    }

    private void fail(RoomConnection connection, String code, String message, CloseStatus status) {
        connection.close(status, text(new ErrorFrame("error", code, message)));
    }

    private void disconnect(WebSocketSession socket, CloseStatus status) {
        var connection = connections.get(socket.getId());
        if (connection != null) connection.close(status, null);
    }

    private TextMessage text(Object body) {
        return new TextMessage(json.writeValueAsBytes(body));
    }

    private record RoomFrame(String type, String roomId) {}
    private record ErrorFrame(String type, String code, String message) {}
}
