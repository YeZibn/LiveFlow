package com.liveflow.core.room.connection.service;

import com.liveflow.core.auth.session.exception.SessionFailure;
import com.liveflow.core.room.audience.service.RoomAudienceService;
import com.liveflow.core.room.connection.model.WebSocketConnection;
import com.liveflow.core.room.connection.queue.WebSocketMessageQueue;
import com.liveflow.core.room.connection.transport.WebSocketTransport.CloseReason;
import com.liveflow.core.room.connection.transport.WebSocketTransport;
import com.liveflow.core.room.audience.exception.RoomSubscribeException;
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
import org.springframework.stereotype.Service;

/**
 * 一条连接只启动一个虚拟线程，按顺序完成首帧鉴权、进房、发送和离房。
 *
 * <p>握手成功后先按连接 ID 登记，便于 Spring 回调立即找到连接。只有 Ticket 兑换成功后，
 * 连接才会登记到所属房间。两个索引引用同一个连接对象，关闭时按相反顺序清理。
 */
@Service
@Profile("mysql & redis")
public class WebSocketConnectionService {
    /** 记录故障和定位信息，避免输出凭证及消息正文。 */
    private static final Logger log = LoggerFactory.getLogger(WebSocketConnectionService.class);
    /** 从创建连接到登记房间身份的期限，包含等待首帧的时间。 */
    private static final Duration AUTH_TIMEOUT = Duration.ofSeconds(5);
    /** 进入房间流程后，等待旧订阅退出和新订阅确认共用的时长。 */
    private static final Duration SUBSCRIBE_TIMEOUT = Duration.ofSeconds(5);

    /** 兑换一次性票据并复核登录会话。 */
    private final RoomTicketService roomTicketService;
    /** 管理本实例成员登记、频道就绪等待和离房。 */
    private final RoomAudienceService roomAudienceService;
    /** 按数量和时间上限取批并串行写入。 */
    private final int maxBatchMessages;
    /** 空队列收到首条弹幕后可继续等待的时长。 */
    private final Duration maxBatchWait;
    /** 每个连接最多缓存的待发弹幕条数。 */
    private final int capacity;
    /** 按底层连接 ID 索引所有连接，包括尚未鉴权、还未登记到房间的连接。 */
    private final Map<String, WebSocketConnection> connections = new ConcurrentHashMap<>();
    /** 由服务自身的锁保护，防止停机取得快照后又启动新的连接线程。 */
    private boolean stopping;

    /**
     * 每个连接由自己的虚拟线程串行写入。队列容量按条数配置，合批等待时间按毫秒配置。
     *
     * @param roomTicketService 兑换一次性 Ticket 并校验关联会话
     * @param roomAudienceService 保存当前实例的房间及其成员
     * @param capacity 单连接可缓存的弹幕条数
     * @param batchSize 单个下行文本帧允许包含的最大弹幕条数
     * @param batchWaitMillis 队头消息允许等待合批的最长毫秒数
     * @throws IllegalArgumentException 容量或批次条数不为正数，或等待时间为负数
     */
    public WebSocketConnectionService(
            RoomTicketService roomTicketService,
            RoomAudienceService roomAudienceService,
            @Value("${liveflow.room.websocket.queue-capacity:100}") int capacity,
            @Value("${liveflow.room.websocket.batch-max-messages:30}") int batchSize,
            @Value("${liveflow.room.websocket.batch-max-wait-ms:30}") long batchWaitMillis
    ) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("弹幕队列容量必须大于 0");
        }
        this.capacity = capacity;
        this.roomTicketService = roomTicketService;
        this.roomAudienceService = roomAudienceService;
        if (batchSize <= 0 || batchWaitMillis < 0) {
            throw new IllegalArgumentException("批次大小必须为正，等待时间不能为负");
        }
        this.maxBatchMessages = batchSize;
        this.maxBatchWait = Duration.ofMillis(batchWaitMillis);
    }

    /**
     * 登记和启动与停机快照互斥，锁内不等待首帧或网络操作。
     *
     * <p>停机开始后到达的握手会直接关闭，不再创建线程。
     *
     * @param webSocketTransport 由 Spring 交给处理器的新会话
     */
    public void open(WebSocketTransport webSocketTransport) {
        synchronized (this) {
            if (!stopping) {
                WebSocketConnection connection = new WebSocketConnection(webSocketTransport, capacity, AUTH_TIMEOUT);
                connections.put(webSocketTransport.connectionId(), connection);
                connection.start(() -> runConnection(connection));
                return;
            }
        }
        webSocketTransport.close(CloseReason.GOING_AWAY);
    }

    /**
     * Spring 回调只负责交接首帧，重复消息不能再次兑换 Ticket。
     *
     * @param connectionId 发送消息的会话
     * @param message 已通过大小检查的文本消息
     */
    public void handleTextMessage(String connectionId, String message) {
        WebSocketConnection connection = connections.get(connectionId);
        if (connection == null || !connection.submitFrame(message)) {
            close(connectionId, CloseReason.POLICY_VIOLATION);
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
        CloseReason status = CloseReason.SERVER_ERROR;
        WebSocketTransport webSocketTransport = connection.webSocketTransport();
        try {
            // 等待首帧期间连接可能被关闭。兑换前再次检查，尽量避免消耗已失效连接的 Ticket。
            String ticket = webSocketTransport.readTicket(connection.awaitFrame());
            if (connection.isClosed() || connection.remainingNanos() <= 0) {
                status = CloseReason.POLICY_VIOLATION;
                return;
            }
            // 兑换会访问存储，返回时客户端可能已经断开。
            RoomTicketBinding binding = roomTicketService.redeem(ticket);
            if (connection.isClosed() || !webSocketTransport.isOpen()) {
                return;
            }
            // 登记后等待 Redis 确认。即使后续失败，已绑定的房间 ID 仍可用于离房。
            if (!roomAudienceService.join(binding, connection, SUBSCRIBE_TIMEOUT)) {
                status = CloseReason.POLICY_VIOLATION;
                return;
            }

            // 先同步写出认证响应，再允许弹幕入队。期间若连接已关闭，markReady 会拒绝启动发送。
            if (connection.isClosed() || connection.webSocketMessageQueue().isClosed()
                    || !roomAudienceService.hasActiveSubscription(binding.roomId())) {
                status = CloseReason.SERVICE_OVERLOAD;
                return;
            }
            webSocketTransport.sendAuthenticated(binding.roomId());
            if (connection.markReady()) {
                sendMessages(webSocketTransport, connection.webSocketMessageQueue(), maxBatchMessages, maxBatchWait);
            }
        } catch (TimeoutException | RoomTicketFailure failure) {
            status = CloseReason.POLICY_VIOLATION;
        } catch (SessionFailure failure) {
            // 会话服务不可用时保留服务端错误。会话失效等认证问题按协议违规关闭。
            if (failure.code() != SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE) {
                status = CloseReason.POLICY_VIOLATION;
            }
        } catch (RoomSubscribeException failure) {
            // Ticket 可能已经消费，订阅失败后客户端重连需要重新申请 Ticket。
            status = CloseReason.SERVICE_OVERLOAD;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            status = CloseReason.GOING_AWAY;
        } catch (IOException | RuntimeException failure) {
            if (!connection.isClosed()) {
                log.warn("连接 {} 处理失败，异常类型 {}", webSocketTransport.connectionId(), failure.getClass().getSimpleName());
            }
        } finally {
            // 外部关闭回调可能先一步标记连接。当前线程仍要清理索引，但无需重复关闭底层会话。
            // 退订在最后一条连接线程上执行，先清除关闭中断，避免 Redis 清理被提前打断。
            boolean interrupted = Thread.interrupted();
            boolean shouldCloseSocket = connection.close();
            try {
                if (connection.roomId() != null) {
                    roomAudienceService.leave(connection.roomId(), connection.connectionId());
                }
            } finally {
                // 仅移除本次登记的连接，离房异常也不能跳过此步骤。
                connections.remove(webSocketTransport.connectionId(), connection);
                if (shouldCloseSocket) {
                    webSocketTransport.close(status);
                }
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    /** 仅首次关闭者负责通知底层通道。连接线程在 finally 中离房并移除索引。 */
    public void close(String connectionId, CloseReason status) {
        WebSocketConnection connection = connections.get(connectionId);
        if (connection != null && connection.close()) {
            connection.webSocketTransport().close(status);
        }
    }

    /**
     * 底层已关闭，只需唤醒工作线程让它执行 finally。
     *
     * @param connectionId Spring 已通知关闭的会话。若连接已从索引移除，则无需再次清理
     */
    public void onDisconnected(String connectionId) {
        WebSocketConnection connection = connections.get(connectionId);
        if (connection != null) {
            connection.close();
        }
    }

    /** 停机时拒绝新连接，关闭现有通道，并在统一的五秒期限内等待连接线程退出。 */
    @PreDestroy
    public void shutdown() {
        List<WebSocketConnection> active;
        synchronized (this) {
            stopping = true;
            active = List.copyOf(connections.values());
        }
        for (WebSocketConnection connection : active) {
            close(connection.connectionId(), CloseReason.GOING_AWAY);
        }
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        for (WebSocketConnection connection : active) {
            try {
                if (!connection.worker().join(Duration.ofNanos(Math.max(0, deadline - System.nanoTime())))) {
                    log.warn("连接线程未及时退出 {}", connection.connectionId());
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * 直接在连接线程中串行发送。队列关闭时返回，网络故障和中断交给调用方统一清理。
     * 队列锁在取批后就释放，慢客户端不会阻塞 Redis 回调入队。
     *
     * <p>调用前应已写出认证响应。队列达到单批上限或队头消息等待满 {@code maxBatchWait}
     * 时立即取出；上一批写入期间已入队的消息按其入队时间补足剩余窗口。发送失败时不把旧批次重新塞回队列。
     *
     * @param webSocketTransport 当前连接独占写入的 WebSocket 会话
     * @param webSocketMessageQueue 当前连接独立维护的弹幕队列
     * @param maxBatchMessages 单帧数量上限
     * @param maxBatchWait 队头消息允许等待合批的最长时长
     * @throws IOException 会话已关闭或同步写入失败
     * @throws InterruptedException 等待取批时线程被中断
     */
    static void sendMessages(WebSocketTransport webSocketTransport,
            WebSocketMessageQueue webSocketMessageQueue, int maxBatchMessages, Duration maxBatchWait)
            throws IOException, InterruptedException {
        while (!webSocketMessageQueue.isClosed()) {
            List<String> batch = webSocketMessageQueue.takeBatch(maxBatchMessages, maxBatchWait);
            if (batch.isEmpty()) {
                return;
            }

            if (!webSocketTransport.isOpen()) {
                throw new IOException("WebSocket 已关闭");
            }
            // 取批期间房间可能已经退出。写入前再检查一次，尽量避免发送已作废的批次。
            if (!webSocketMessageQueue.isClosed()) {
                webSocketTransport.sendMessages(batch);
            }
        }
    }
}
