package com.liveflow.api.room.message;

import com.liveflow.core.auth.AuthFailure;
import com.liveflow.core.auth.session.AuthSessionStore;
import com.liveflow.core.room.message.RoomEvents.Message;
import com.liveflow.core.room.message.RoomMessageBroadcast;
import com.liveflow.core.room.message.RoomMessageFailure;
import com.liveflow.core.room.service.RoomExistenceStore;
import com.liveflow.core.room.message.RoomTicketService;
import com.liveflow.core.room.message.RoomTicketStore.Binding;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.websocket.Session;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.tomcat.websocket.Constants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.transaction.TransactionException;
import org.springframework.context.SmartLifecycle;
import org.springframework.boot.web.server.context.WebServerGracefulShutdownLifecycle;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.BinaryMessage;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.PingMessage;
import org.springframework.web.socket.PongMessage;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.adapter.NativeWebSocketSession;
import org.springframework.web.socket.handler.AbstractWebSocketHandler;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;

/**
 * 在单房间锁中为订阅确认、ready 与广播排序。连接锁独立管理发送预算；
 * Redis、MySQL 和容器网络调用均在这两层锁之外。
 */
@Component
public class RoomSocketHandler extends AbstractWebSocketHandler implements SmartLifecycle {
    private static final Logger LOG = LoggerFactory.getLogger(RoomSocketHandler.class);
    private static final long SUBSCRIPTION_GRACE = Duration.ofSeconds(5).toNanos();
    private static final int AUTH_FRAME_LIMIT = 1024;
    private final RoomTicketService tickets;
    private final AuthSessionStore sessions;
    private final RoomMessageBroadcast broadcast;
    private final JsonMapper json;
    private final ObjectReader reader;
    private final int queueCapacity;
    private final int retainMessages;
    private final int maxQueuedMessages;
    private final long queueStaleNanos;
    private final long authTimeout;
    private final long recheckInterval;
    private final long writeTimeoutMillis;
    private final long batchWindowNanos;
    private final int batchMaxSize;
    private final int batchMaxBytes;
    private final long heartbeatIntervalNanos;
    private final long heartbeatTimeoutNanos;
    private final Semaphore capacity;
    private final Semaphore unauthenticated;
    private final Counter slowConnections;
    private final Counter sentBytes;
    private final Counter droppedOverflowFrames;
    private final Counter droppedOverflowMessages;
    private final Counter droppedStaleFrames;
    private final Counter droppedStaleMessages;
    private final Map<String, Connection> connections = new ConcurrentHashMap<>();
    private final Map<String, Room> rooms = new ConcurrentHashMap<>();
    private volatile ScheduledThreadPoolExecutor batchFlusher;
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

    @org.springframework.beans.factory.annotation.Autowired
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
        if (connectionLimit < 1 || pendingLimit < 1 || queueCapacity < 1
                || authSeconds < 1 || recheckSeconds < 1 || writeMillis < 1
                || batchWindowMillis < 0 || batchMaxSize < 1 || batchMaxBytes < 1
                || retainMessages < 1 || maxQueuedMessages < retainMessages || queueStaleSeconds < 1
                || heartbeatIntervalMillis < 1 || heartbeatTimeoutMillis < 1) {
            throw new IllegalArgumentException("房间连接上限、队列容量、丢旧保新水位、微批参数和心跳时间参数无效");
        }
        this.tickets = tickets;
        this.sessions = sessions;
        this.broadcast = broadcast;
        this.json = json;
        this.reader = json.readerFor(JsonNode.class).with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.capacity = new Semaphore(connectionLimit);
        this.unauthenticated = new Semaphore(pendingLimit);
        this.slowConnections = metrics.counter("liveflow.room.messages.websocket.slow");
        this.sentBytes = metrics.counter("liveflow.room.messages.websocket.sent.bytes");
        this.droppedOverflowFrames = metrics.counter("liveflow.room.ws.dropped.frames", "reason", "overflow");
        this.droppedOverflowMessages = metrics.counter("liveflow.room.ws.dropped.messages", "reason", "overflow");
        this.droppedStaleFrames = metrics.counter("liveflow.room.ws.dropped.frames", "reason", "stale");
        this.droppedStaleMessages = metrics.counter("liveflow.room.ws.dropped.messages", "reason", "stale");
        this.queueCapacity = queueCapacity;
        this.retainMessages = retainMessages;
        this.maxQueuedMessages = maxQueuedMessages;
        this.queueStaleNanos = Duration.ofSeconds(queueStaleSeconds).toNanos();
        this.authTimeout = Duration.ofSeconds(authSeconds).toNanos();
        this.recheckInterval = Duration.ofSeconds(recheckSeconds).toNanos();
        this.writeTimeoutMillis = writeMillis;
        this.batchWindowNanos = Duration.ofMillis(batchWindowMillis).toNanos();
        this.batchMaxSize = batchMaxSize;
        this.batchMaxBytes = batchMaxBytes;
        this.heartbeatIntervalNanos = Duration.ofMillis(heartbeatIntervalMillis).toNanos();
        this.heartbeatTimeoutNanos = Duration.ofMillis(heartbeatTimeoutMillis).toNanos();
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
        var connection = new Connection(socket, queueCapacity);
        connections.put(socket.getId(), connection);
        if (stopped) close(connection, CloseStatus.GOING_AWAY, null);
        Thread.startVirtualThread(() -> writeLoop(connection));
    }

    /**

     * @param socket 发来首帧的连接

     * @param frame 唯一允许的应用层上行帧

     */
    @Override
    protected void handleTextMessage(WebSocketSession socket, TextMessage frame) {
        var connection = connections.get(socket.getId());
        if (connection == null) return;
        connection.lock.lock();
        try {
            if (connection.state != State.PENDING || timedOut(connection)) {
                closeLocked(connection, CloseStatus.POLICY_VIOLATION, null);
                return;
            }
            connection.state = State.AUTHENTICATING;
        } finally {
            connection.lock.unlock();
        }
        try {
            JsonNode input = reader.readValue(frame.getPayload());
            if (input == null || !input.isObject() || input.size() != 2 || !input.path("type").isString()
                    || !"auth".equals(input.get("type").asString()) || !input.path("ticket").isString()) {
                throw new RoomMessageFailure(RoomMessageFailure.Code.INVALID_REQUEST);
            }
            Binding binding = tickets.redeem(input.get("ticket").asString());
            attach(connection, binding);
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

    private void attach(Connection connection, Binding binding) {
        String id = binding.roomId();
        while (!stopped) {
            Room room = rooms.computeIfAbsent(id, Room::new);
            boolean start = false;
            synchronized (room) {
                if (rooms.get(id) != room) continue;
                if (room.retiring) {
                    // 同频道只有一个代次在 Redis 注册。先完成旧退订，再为新代次等待确认。
                    room.retired.thenRunAsync(() -> attach(connection, binding), Thread::startVirtualThread);
                    return;
                }
                connection.lock.lock();
                try {
                    if (connection.state != State.AUTHENTICATING || timedOut(connection)) {
                        closeLocked(connection, CloseStatus.POLICY_VIOLATION, null);
                        return;
                    }
                    connection.binding = binding;
                    room.members.add(connection);
                    room.emptySince = 0;
                    if (room.ready) readyLocked(connection, id);
                    if (!room.subscribing) {
                        room.subscribing = true;
                        start = true;
                    }
                } finally {
                    connection.lock.unlock();
                }
            }
            if (start) Thread.startVirtualThread(() -> subscribe(room));
            return;
        }
        close(connection, CloseStatus.GOING_AWAY, null);
    }

    private void subscribe(Room room) {
        try {
            Runnable cancel = broadcast.subscribe(room.id, message -> deliver(room, message),
                    () -> subscribed(room), () -> disconnected(room));
            synchronized (room) {
                if (rooms.get(room.id) == room && !stopped) {
                    room.cancel = cancel;
                    return;
                }
            }
            cancel.run();
        } catch (RuntimeException failure) {
            synchronized (room) {
                room.ready = false;
                room.subscribing = false;
                room.members.forEach(member -> fail(member, "ROOM_MESSAGES_UNAVAILABLE",
                        "弹幕订阅暂不可用", CloseStatus.SERVER_ERROR));
            }
        }
    }

    private void disconnected(Room room) {
        synchronized (room) {
            if (rooms.get(room.id) == room && !room.retiring) {
                room.ready = false;
                clearPendingLocked(room);
            }
        }
    }

    private void subscribed(Room room) {
        synchronized (room) {
            if (rooms.get(room.id) != room || room.retiring || stopped) return;
            room.ready = true;
            // 首次订阅确认后，ready 排在同房间的消息帧前；恢复仅继续分发。
            for (var member : room.members) {
                member.lock.lock();
                try {
                    readyLocked(member, room.id);
                } finally {
                    member.lock.unlock();
                }
            }
        }
    }

    private void readyLocked(Connection connection, String roomId) {
        if (connection.state != State.AUTHENTICATING) return;
        if (timedOut(connection)) {
            closeLocked(connection, CloseStatus.POLICY_VIOLATION, null);
            return;
        }
        if (offerLocked(connection, text(new RoomFrame("ready", roomId)), 0, false)) {
            long now = System.nanoTime();
            connection.state = State.READY;
            connection.lastActivityAt = now;
            connection.lastCheck = now;
            connection.pingDue = false;
            connection.pingInFlight = false;
            connection.pongReceivedInFlight = false;
            connection.awaitingPong = false;
            unauthenticated.release();
        }
    }

    private void deliver(Room room, Message message) {
        var item = new MessageItem(message.roomSeq(), message.messageId(),
                message.senderName(), message.content(), message.sentAt());
        int itemBytes = estimateBytes(item);
        synchronized (room) {
            if (rooms.get(room.id) != room || room.retiring || !room.ready || stopped) return;
            if (batchWindowNanos == 0) {
                dispatchFrameLocked(room, text(new MessageFrame("message", item.roomSeq(), item.messageId(),
                        item.senderName(), item.content(), item.sentAt())), 1);
                return;
            }
            boolean opened = room.pending.isEmpty();
            room.pending.add(item);
            room.pendingBytes += itemBytes;
            if (room.pending.size() >= batchMaxSize || room.pendingBytes >= batchMaxBytes) {
                flushLocked(room);
                return;
            }
            if (opened) {
                // 仅首条入队时调度精确延时刷出任务，后续消息不重置期限，避免窗口饿死。
                long generation = ++room.batchGeneration;
                var flusher = ensureBatchFlusher();
                if (flusher != null) {
                    try {
                        room.flushTask = flusher.schedule(() -> flushBatch(room, generation),
                                batchWindowNanos, TimeUnit.NANOSECONDS);
                    } catch (RejectedExecutionException ignored) {
                        clearPendingLocked(room);
                    }
                }
            }
        }
    }

    /** 事件驱动精确延时回调：仅当代次仍匹配当前待刷批次时执行合并刷出。 */
    private void flushBatch(Room room, long expectedGeneration) {
        synchronized (room) {
            if (rooms.get(room.id) != room || room.retiring || !room.ready || stopped
                    || room.pending.isEmpty() || room.batchGeneration != expectedGeneration) {
                return;
            }
            flushLocked(room);
        }
    }

    private void flushLocked(Room room) {
        if (room.pending.isEmpty()) return;
        int messageCount = room.pending.size();
        TextMessage frame;
        if (messageCount == 1) {
            var item = room.pending.getFirst();
            frame = text(new MessageFrame("message", item.roomSeq(), item.messageId(),
                    item.senderName(), item.content(), item.sentAt()));
        } else {
            frame = text(new BatchMessageFrame("messages", List.copyOf(room.pending)));
        }
        clearPendingLocked(room);
        dispatchFrameLocked(room, frame, messageCount);
    }

    private void dispatchFrameLocked(Room room, TextMessage frame, int messageCount) {
        for (var member : room.members) {
            member.lock.lock();
            try {
                if (member.state == State.READY) offerLocked(member, frame, messageCount, true);
            } finally {
                member.lock.unlock();
            }
        }
    }

    private static void clearPendingLocked(Room room) {
        room.pending.clear();
        room.pendingBytes = 0;
        room.batchGeneration++;
        var task = room.flushTask;
        room.flushTask = null;
        if (task != null) task.cancel(false);
    }

    private static int estimateBytes(MessageItem item) {
        return item.content().length() * 3 + item.senderName().length() * 3 + 160;
    }

    /**

     * @param socket 当前连接

     * @param frame 客户端的协议心跳回复

     */
    @Override
    protected void handlePongMessage(WebSocketSession socket, PongMessage frame) {
        var connection = connections.get(socket.getId());
        if (connection == null) return;
        long now = System.nanoTime();
        connection.lock.lock();
        try {
            if (connection.pingInFlight) {
                connection.pongReceivedInFlight = true;
            }
            connection.awaitingPong = false;
            connection.lastActivityAt = now;
        } finally {
            connection.lock.unlock();
        }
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

    private static final int RECHECK_BATCH_SIZE = 100;

    /** 驱动首帧期限、心跳、批量会话复查及空房间退订。 */
    @Scheduled(fixedDelay = 250)
    public void maintain() {
        long now = System.nanoTime();
        List<Connection> dueRechecks = new ArrayList<>();
        for (var connection : connections.values()) {
            connection.lock.lock();
            try {
                if (connection.state == State.READY) maintainReadyLocked(connection, now, dueRechecks);
                else if (timedOut(connection)) closeLocked(connection, CloseStatus.POLICY_VIOLATION, null);
            } finally {
                connection.lock.unlock();
            }
        }
        for (int start = 0; start < dueRechecks.size(); start += RECHECK_BATCH_SIZE) {
            var batch = List.copyOf(dueRechecks.subList(start, Math.min(start + RECHECK_BATCH_SIZE, dueRechecks.size())));
            Thread.startVirtualThread(() -> recheckBatch(batch));
        }
        for (Room room : rooms.values()) {
            Runnable cancel;
            synchronized (room) {
                room.members.removeIf(member -> member.state == State.CLOSED);
                if (room.retiring || !room.members.isEmpty()) continue;
                if (room.emptySince == 0) room.emptySince = now;
                if (now - room.emptySince < SUBSCRIPTION_GRACE || room.subscribing && room.cancel == null) continue;
                room.retiring = true;
                clearPendingLocked(room);
                cancel = room.cancel;
            }
            if (cancel != null) cancelSubscription(cancel);
            rooms.remove(room.id, room);
            room.retired.complete(null);
        }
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
        if (batchWindowNanos > 0 && (batchFlusher == null || batchFlusher.isShutdown())) {
            batchFlusher = newBatchFlusher();
        }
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
        ScheduledThreadPoolExecutor flusher;
        synchronized (this) {
            flusher = batchFlusher;
            batchFlusher = null;
        }
        if (flusher != null) flusher.shutdownNow();
        connections.values().forEach(connection -> close(connection, CloseStatus.GOING_AWAY, null));
        for (Room room : rooms.values()) {
            Runnable cancel;
            synchronized (room) {
                rooms.remove(room.id, room);
                clearPendingLocked(room);
                room.retired.complete(null);
                cancel = room.cancel;
            }
            if (cancel != null) cancelSubscription(cancel);
        }
    }

    private ScheduledThreadPoolExecutor ensureBatchFlusher() {
        var current = batchFlusher;
        if (current != null && !current.isShutdown()) return current;
        synchronized (this) {
            if (stopped) return null;
            if (batchFlusher == null || batchFlusher.isShutdown()) {
                batchFlusher = newBatchFlusher();
            }
            return batchFlusher;
        }
    }

    private static ScheduledThreadPoolExecutor newBatchFlusher() {
        var executor = new ScheduledThreadPoolExecutor(1, task -> {
            var thread = new Thread(task, "room-batch-flusher");
            thread.setDaemon(true);
            return thread;
        });
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    private void maintainReadyLocked(Connection connection, long now, List<Connection> dueRechecks) {
        if (connection.awaitingPong && now - connection.pingSentAt >= heartbeatTimeoutNanos) {
            closeLocked(connection, CloseStatus.SESSION_NOT_RELIABLE, null);
            return;
        } else if (!connection.awaitingPong && !connection.pingDue && !connection.pingInFlight
                && now - connection.lastActivityAt >= heartbeatIntervalNanos) {
            connection.pingDue = true;
            connection.notEmpty.signal();
        }
        if (connection.state == State.READY && !connection.checking && now - connection.lastCheck >= recheckInterval) {
            connection.checking = true;
            dueRechecks.add(connection);
        }
    }

    private void recheckBatch(List<Connection> batch) {
        var targets = batch.stream()
                .map(c -> new AuthSessionStore.SessionTarget(c.binding.userId(), c.binding.sessionId()))
                .toList();
        try {
            var states = sessions.checkCurrentBatch(targets);
            for (int i = 0; i < batch.size(); i++) {
                var connection = batch.get(i);
                var state = states.get(i);
                if (state == AuthSessionStore.SessionState.INACTIVE) {
                    failAuth(connection, new AuthFailure(AuthFailure.Code.AUTH_SESSION_INACTIVE));
                } else if (state == AuthSessionStore.SessionState.REPLACED) {
                    failAuth(connection, new AuthFailure(AuthFailure.Code.AUTH_SESSION_REPLACED));
                }
            }
        } catch (AuthFailure failure) {
            for (var connection : batch) failAuth(connection, failure);
        } catch (RuntimeException failure) {
            for (var connection : batch) {
                fail(connection, "AUTH_SERVICE_UNAVAILABLE", "认证服务暂不可用", CloseStatus.SERVER_ERROR);
            }
        } finally {
            long checkedAt = System.nanoTime();
            for (var connection : batch) {
                connection.lock.lock();
                try {
                    connection.lastCheck = checkedAt;
                    connection.checking = false;
                } finally {
                    connection.lock.unlock();
                }
            }
        }
    }

    // 调用者持有连接锁。双水位丢旧保新：控制帧永不丢弃，仅在控制帧独自撑爆槽位时触发 1013 关闭。
    private boolean offerLocked(Connection connection, WebSocketMessage<?> frame, int messageCount, boolean droppable) {
        if (connection.state == State.CLOSED) return false;
        connection.outgoing.addLast(new Output(frame, null, System.nanoTime(), messageCount, droppable));
        if (droppable) connection.droppableMessages += messageCount;
        while (connection.droppableMessages > maxQueuedMessages || connection.outgoing.size() > queueCapacity) {
            Output candidate = null;
            Iterator<Output> iterator = connection.outgoing.iterator();
            while (iterator.hasNext()) {
                Output item = iterator.next();
                if (item.droppable()) {
                    candidate = item;
                    break;
                }
            }
            if (candidate == null) {
                slowConnections.increment();
                closeLocked(connection, CloseStatus.SERVICE_OVERLOAD, null);
                return false;
            }
            if (connection.droppableMessages - candidate.messageCount() >= retainMessages) {
                iterator.remove();
                connection.droppableMessages -= candidate.messageCount();
                droppedOverflowFrames.increment();
                droppedOverflowMessages.increment(candidate.messageCount());
            } else {
                if (connection.outgoing.size() > queueCapacity) {
                    slowConnections.increment();
                    closeLocked(connection, CloseStatus.SERVICE_OVERLOAD, null);
                    return false;
                }
                break;
            }
        }
        connection.notEmpty.signal();
        return true;
    }

    private void failAuth(Connection connection, AuthFailure failure) {
        CloseStatus status = failure.code() == AuthFailure.Code.AUTH_SERVICE_UNAVAILABLE
                ? CloseStatus.SERVER_ERROR : CloseStatus.POLICY_VIOLATION;
        fail(connection, failure.code().name(), failure.getMessage(), status);
    }

    private void fail(Connection connection, String code, String message, CloseStatus status) {
        close(connection, status, text(new ErrorFrame("error", code, message)));
    }

    private void disconnect(WebSocketSession socket, CloseStatus status) {
        var connection = connections.get(socket.getId());
        if (connection != null) close(connection, status, null);
    }

    private void close(Connection connection, CloseStatus status, TextMessage frame) {
        connection.lock.lock();
        try {
            closeLocked(connection, status, frame);
        } finally {
            connection.lock.unlock();
        }
    }

    private void closeLocked(Connection connection, CloseStatus status, TextMessage frame) {
        if (connection.state == State.CLOSED) return;
        if (connection.state != State.READY) unauthenticated.release();
        connection.state = State.CLOSED;
        connection.pingDue = false;
        connection.awaitingPong = false;
        connection.outgoing.clear();
        connection.droppableMessages = 0;
        connection.outgoing.addLast(new Output(frame, status, System.nanoTime(), 0, false));
        connection.notEmpty.signal();
    }

    private void writeLoop(Connection connection) {
        CloseStatus status = CloseStatus.SERVER_ERROR;
        try {
            while (true) {
                Output output = null;
                boolean sendPing = false;
                connection.lock.lock();
                try {
                    while (connection.outgoing.isEmpty() && !(connection.state != State.CLOSED && connection.pingDue)) {
                        connection.notEmpty.await();
                    }
                    if (connection.state != State.CLOSED && connection.pingDue) {
                        connection.pingDue = false;
                        connection.pingInFlight = true;
                        connection.pongReceivedInFlight = false;
                        sendPing = true;
                    } else {
                        long now = System.nanoTime();
                        while (!connection.outgoing.isEmpty()) {
                            Output head = connection.outgoing.pollFirst();
                            if (head.droppable()) {
                                connection.droppableMessages -= head.messageCount();
                            }
                            if (connection.state == State.CLOSED && head.closeStatus() == null) {
                                continue;
                            }
                            if (head.droppable()
                                    && now - head.queuedAt() > queueStaleNanos
                                    && connection.droppableMessages >= retainMessages) {
                                droppedStaleFrames.increment();
                                droppedStaleMessages.increment(head.messageCount());
                                continue;
                            }
                            output = head;
                            break;
                        }
                    }
                } finally {
                    connection.lock.unlock();
                }
                if (sendPing) {
                    if (connection.socket.isOpen()) {
                        connection.socket.sendMessage(new PingMessage());
                    }
                    long sentAt = System.nanoTime();
                    connection.lock.lock();
                    try {
                        connection.pingInFlight = false;
                        if (connection.state != State.CLOSED) {
                            if (connection.pongReceivedInFlight) {
                                connection.pongReceivedInFlight = false;
                                connection.awaitingPong = false;
                                connection.lastActivityAt = sentAt;
                            } else {
                                connection.pingSentAt = sentAt;
                                connection.awaitingPong = true;
                            }
                        }
                    } finally {
                        connection.lock.unlock();
                    }
                    continue;
                }
                if (output == null) continue;
                if (output.frame() != null && connection.socket.isOpen()) {
                    connection.socket.sendMessage(output.frame());
                    int payloadBytes = output.frame().getPayloadLength();
                    if (payloadBytes > 0) sentBytes.increment(payloadBytes);
                }
                if (output.closeStatus() != null) {
                    status = output.closeStatus();
                    break;
                }
            }
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException failure) {
            LOG.debug("房间连接写入结束 id={}", connection.socket.getId());
        } finally {
            close(connection, status, null);
            try {
                if (connection.socket.isOpen()) connection.socket.close(status);
            } catch (IOException | RuntimeException failure) {
                LOG.debug("房间连接关闭失败 id={}", connection.socket.getId());
            } finally {
                connections.remove(connection.socket.getId(), connection);
                capacity.release();
            }
        }
    }

    private boolean timedOut(Connection connection) {
        return System.nanoTime() - connection.openedAt >= authTimeout;
    }

    private TextMessage text(Object body) {
        return new TextMessage(json.writeValueAsBytes(body));
    }

    private static void cancelSubscription(Runnable cancel) {
        try {
            cancel.run();
        } catch (RuntimeException failure) {
            LOG.debug("房间退订未确认 failure={}", failure.getClass().getSimpleName());
        }
    }

    private enum State { PENDING, AUTHENTICATING, READY, CLOSED }

    /** Room 实例本身作为订阅代次。旧订阅的延迟回调会被实例身份校验过滤。 */
    private static final class Room {
        final String id;
        final Set<Connection> members = new HashSet<>();
        final List<MessageItem> pending = new ArrayList<>();
        final CompletableFuture<Void> retired = new CompletableFuture<>();
        boolean ready;
        boolean subscribing;
        boolean retiring;
        long emptySince;
        long batchGeneration;
        int pendingBytes;
        ScheduledFuture<?> flushTask;
        Runnable cancel;

        Room(String id) { this.id = id; }
    }

    private static final class Connection {
        final WebSocketSession socket;
        final ReentrantLock lock = new ReentrantLock();
        final Condition notEmpty = lock.newCondition();
        final ArrayDeque<Output> outgoing;
        final long openedAt = System.nanoTime();
        volatile State state = State.PENDING;
        Binding binding;
        long lastCheck;
        long lastActivityAt;
        long pingSentAt;
        boolean pingDue;
        boolean pingInFlight;
        boolean pongReceivedInFlight;
        boolean awaitingPong;
        boolean checking;
        int droppableMessages;

        Connection(WebSocketSession socket, int capacity) {
            this.socket = socket;
            this.outgoing = new ArrayDeque<>(Math.min(capacity, 64));
        }
    }

    private record Output(WebSocketMessage<?> frame, CloseStatus closeStatus, long queuedAt,
            int messageCount, boolean droppable) {}
    private record RoomFrame(String type, String roomId) {}
    private record MessageItem(String roomSeq, java.util.UUID messageId, String senderName,
            String content, String sentAt) {}
    private record MessageFrame(String type, String roomSeq, java.util.UUID messageId, String senderName,
            String content, String sentAt) {}
    private record BatchMessageFrame(String type, List<MessageItem> items) {}
    private record ErrorFrame(String type, String code, String message) {}
}
