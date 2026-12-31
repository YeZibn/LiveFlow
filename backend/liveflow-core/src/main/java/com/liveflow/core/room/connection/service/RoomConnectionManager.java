package com.liveflow.core.room.connection.service;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketSession;

import com.liveflow.core.auth.session.exception.SessionFailure;
import com.liveflow.core.room.audience.service.LocalRoomManager;
import com.liveflow.core.room.connection.model.RoomConnection;
import com.liveflow.core.room.ticket.exception.RoomTicketFailure;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.core.room.ticket.service.RoomTicketService;

import jakarta.annotation.PreDestroy;

/**
 * 本实例的 WebSocket 连接管理器，负责连接的登记、首帧超时控制、鉴权启动与退出清理。
 *
 * <p>生命周期约定：
 * <ul>
 *     <li>握手完成后仅登记连接并挂起 5s 首帧超时任务，不预先启动线程；</li>
 *     <li>收到唯一合法首帧后启动单条虚拟线程，串行完成 Ticket 兑换、身份绑定、确认帧写出与就绪转换；</li>
 *     <li>尚未启动工作线程的连接在关闭时当场从索引移除，已启动工作线程的连接统一在其 {@code finally} 中移除。</li>
 * </ul>
 */
@Service
@Profile("mysql & redis")
public class RoomConnectionManager {

    /** 握手完成后允许等待鉴权首帧的最长秒数。 */
    private static final long AUTH_TIMEOUT_SECONDS = 5;

    /** 按连接 ID 索引本实例当前仍处于生命周期内的全部连接（含尚未鉴权的连接）。 */
    private final Map<String, RoomConnection> connectionMap = new ConcurrentHashMap<>();

    /** 负责一次性消费房间 Ticket 并复查关联登录会话与房间。 */
    private final RoomTicketService roomTicketService;

    /** 负责管理本实例当前已加入的全部房间。 */
    private final LocalRoomManager localRoomManager;

    /** 专用于执行首帧超时检查的单线程守护调度器。 */
    private final ScheduledExecutorService authTimeoutScheduler = Executors.newScheduledThreadPool(
            2,
            Thread.ofPlatform().daemon(true).name("ws-auth-timeout-", 0).factory()
    );

    /**
     * 创建连接管理器。
     *
     * @param roomTicketService 房间 Ticket 兑换服务
     */
    public RoomConnectionManager(RoomTicketService roomTicketService, LocalRoomManager localRoomManager) {
        this.roomTicketService = Objects.requireNonNull(roomTicketService, "Ticket 服务不能为空");
        this.localRoomManager = Objects.requireNonNull(localRoomManager, "LocalRoom 管理服务不能为空");
    }

    /**
     * 登记新建立的 WebSocket 连接，并挂载首帧超时任务。
     *
     * <p>必须先写入 {@code connectionMap} 再排定超时任务，避免任务立即触发时找不到连接对象。
     *
     * @param session Spring/Tomcat 在握手完成后创建的 WebSocket 会话
     */
    public void open(WebSocketSession session) {
        Objects.requireNonNull(session, "WebSocket 会话不能为空");
        String connectionId = session.getId();
        RoomConnection roomConnection = new RoomConnection(session);

        // 先写入索引，确保超时任务立即触发时也能按 ID 找到并移除该连接
        connectionMap.put(connectionId, roomConnection);

        // 排定 5s 首帧超时任务，到期交给虚拟线程执行 markClosedWhileWaiting() 并移除索引
        ScheduledFuture<?> task = authTimeoutScheduler.schedule(
                () -> Thread.startVirtualThread(() -> {
                    // 仅当成功从 WAITING_AUTH 转为 CLOSED 时才移除索引，避免误删已进入鉴权或已就绪的连接
                    if (roomConnection.markClosedWhileWaiting(CloseStatus.POLICY_VIOLATION)) {
                        connectionMap.remove(connectionId, roomConnection);
                    }
                }),
                AUTH_TIMEOUT_SECONDS,
                TimeUnit.SECONDS
        );

        // 将任务挂回连接对象，若期间已收到首帧则在 attach 内立即取消
        roomConnection.attachAuthTimeout(task);
    }

    /**
     * 受理客户端提交的鉴权首帧，并启动唯一的连接工作虚拟线程。
     *
     * <p>若连接已不存在（例如刚超时清理）则返回 {@code false}；若连接已离开等待首帧状态
     * （如重复发帧、已超时或已关闭），则按协议违规主动关闭。
     *
     * @param webSocketSession 发送消息的 WebSocket 会话
     * @param rawTicket        由协议层从首帧 JSON 解析出的 Ticket 原文
     * @return 是否成功启动连接工作线程
     */
    public boolean tryStartAuth(WebSocketSession webSocketSession, String rawTicket) {
        Objects.requireNonNull(webSocketSession, "WebSocket 会话不能为空");
        // 连接可能刚好因超时被清理，查不到时直接返回
        RoomConnection roomConnection = connectionMap.get(webSocketSession.getId());
        if (roomConnection == null) {
            return false;
        }

        // 抢占唯一首帧权并启动工作线程；重复发帧或已离开等待态则按协议违规关闭
        if (!roomConnection.tryStartAuth(() -> runConnection(roomConnection, rawTicket))) {
            close(roomConnection, CloseStatus.POLICY_VIOLATION);
            return false;
        }

        return true;
    }

    /**
     * 按连接 ID 主动关闭连接（用于载荷超长、二进制消息、传输错误等回调入口）。
     *
     * @param connectionId 连接 ID
     * @param closeStatus  向对端发送的关闭状态码
     */
    public void close(String connectionId, CloseStatus closeStatus) {
        // 查到连接对象后再委托统一关闭入口，找不到说明已完成清理
        RoomConnection roomConnection = connectionMap.get(connectionId);
        if (roomConnection != null) {
            close(roomConnection, closeStatus);
        }
    }

    /**
     * 主动关闭指定连接（幂等）。
     *
     * <p>仅当本次调用首次将连接置为 {@code CLOSED} 且尚未启动工作线程时，才当场从索引移除；
     * 若工作线程已启动，则统一交由工作线程的 {@code finally} 清理。
     *
     * @param roomConnection 目标连接
     * @param closeStatus    向对端发送的关闭状态码
     */
    public void close(RoomConnection roomConnection, CloseStatus closeStatus) {
        // 只有首次将状态置为 CLOSED 的调用者负责后续动作，避免重复关闭或重复清理
        if (!roomConnection.closeWebSocketSession(closeStatus)) {
            return;
        }

        // 尚未启动工作线程时没有 finally 执行，必须在此处移除索引
        if (!roomConnection.hasWorker()) {
            connectionMap.remove(roomConnection.getConnectionId(), roomConnection);
        }
    }

    /**
     * 处理对端已断开或底层已关闭的被动回调（不再向对端重复发送 Close 帧）。
     *
     * <p>与 {@link #close(RoomConnection, CloseStatus)} 一致：未启动工作线程时当场移除索引，
     * 已启动工作线程时由其 {@code finally} 负责移除。
     *
     * @param connectionId 已断开的连接 ID
     */
    public void onDisconnected(String connectionId) {
        // 被动断开时底层通道已关闭，仅幂等标记 CLOSED 而不重发 Close 帧
        RoomConnection roomConnection = connectionMap.get(connectionId);
        if (roomConnection == null || !roomConnection.markClosed()) {
            return;
        }

        // 未启动工作线程时当场移除索引；已启动时交由工作线程的 finally 收尾
        if (!roomConnection.hasWorker()) {
            connectionMap.remove(roomConnection.getConnectionId(), roomConnection);
        }
    }

    /**
     * 连接工作虚拟线程的主流程：串联鉴权兑换、身份绑定、确认帧写出、就绪转换与统一收尾。
     *
     * @param roomConnection 当前连接对象
     * @param rawTicket      客户端首帧提交的 Ticket 原文
     */
    private void runConnection(RoomConnection roomConnection, String rawTicket) {
        // 默认按服务端错误兜底，避免把存储不可用或 I/O 异常误归因给客户端
        CloseStatus closeStatus = CloseStatus.SERVER_ERROR;

        try {
            // 1. 原子消费 Ticket 并复查关联会话与房间
            RoomTicketBinding binding = roomTicketService.redeem(rawTicket);

            // 2. redeem 期间连接可能已被关闭；绑定失败则直接退出并进入 finally 清理
            if (!roomConnection.bind(binding)) {
                return;
            }

            // 3. 必须先写出 authenticated，再标记 READY，保证以后接入广播时客户端不会先收到弹幕
            roomConnection.sendText("{\"type\":\"authenticated\",\"roomId\":\"" + binding.roomId() + "\"}");

            // 4. 写出确认帧期间连接也可能被关闭；转换失败则直接退出
            if (!roomConnection.markReady()) {
                return;
            }

            // 5. 用户进房
            localRoomManager.joinRoom(roomConnection, binding.roomId());

            // 6. TODO：后续在此接入进房、消息队列发送循环与心跳保活；
            //    当前阶段尚未阻塞等待消息，流程结束时先以 NORMAL 关闭而非 SERVER_ERROR
            closeStatus = CloseStatus.NORMAL;
        } catch (RoomTicketFailure failure) {
            // Ticket 格式错误、不存在、已消费、过期或房间不存在
            closeStatus = CloseStatus.POLICY_VIOLATION;
        } catch (SessionFailure failure) {
            // 会话失效属于凭证问题；Redis 不可用仍保留 SERVER_ERROR
            if (failure.code() != SessionFailure.Code.AUTH_SERVICE_UNAVAILABLE) {
                closeStatus = CloseStatus.POLICY_VIOLATION;
            }
        } catch (IOException | RuntimeException failure) {
            // 写入失败、存储故障或未预期异常，保持 SERVER_ERROR
        } finally {
            // 唯一收尾点：幂等关闭底层会话，并使用双参数 remove 防止误删同 ID 新连接
            roomConnection.closeWebSocketSession(closeStatus);
            connectionMap.remove(roomConnection.getConnectionId(), roomConnection);
            RoomTicketBinding binging = roomConnection.getBinding();
            localRoomManager.leaveRoom(roomConnection, binging.roomId());
        }
    }

    /**
     * 应用停机时立即停止首帧超时调度器，避免守护线程滞留。
     */
    @PreDestroy
    public void shutdown() {
        // 立即终止等待中的超时调度任务，释放调度线程
        authTimeoutScheduler.shutdownNow();
    }
}
