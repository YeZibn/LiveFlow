package com.liveflow.api.room.websocket.handler;

import com.liveflow.api.room.websocket.adapter.SpringWebSocketTransport;
import com.liveflow.core.room.connection.service.WebSocketConnectionService;
import com.liveflow.core.room.connection.transport.WebSocketTransport.CloseReason;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.BinaryMessage;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.PongMessage;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;
import tools.jackson.databind.json.JsonMapper;

/**
 * 房间 WebSocket 协议入口。握手只建立传输通道，客户端还需发送一条 auth 文本消息。
 * 此接口只接收认证首帧，后续弹幕由服务端主动推送。
 *
 * <p>Spring 负责通知握手、消息和断开事件。等待 Ticket、订阅确认和发送弹幕都在连接线程中执行。
 */
@Component
@Profile("mysql & redis")
public class RoomWebSocketHandler extends TextWebSocketHandler {
    /** 认证文本消息的最大载荷大小，单位为字节。 */
    private static final int AUTH_FRAME_MAX_BYTES = 1024;
    /** 管理本实例从握手到关闭的全部连接。 */
    private final WebSocketConnectionService webSocketConnectionService;
    /** 复用应用配置的 JSON 映射器，保持协议字段编码一致。 */
    private final JsonMapper jsonMapper;

    /** 所有握手、消息和关闭事件都交给同一个连接服务，按连接 ID 查找对应的连接。 */
    public RoomWebSocketHandler(WebSocketConnectionService webSocketConnectionService, JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
        this.webSocketConnectionService = webSocketConnectionService;
    }

    /**
     * 握手成功后限制首帧大小并登记连接。
     *
     * @param webSocketSession 已完成握手但尚未通过房间鉴权的会话
     */
    @Override
    public void afterConnectionEstablished(WebSocketSession webSocketSession) {
        webSocketSession.setTextMessageSizeLimit(AUTH_FRAME_MAX_BYTES);
        webSocketConnectionService.open(new SpringWebSocketTransport(webSocketSession, jsonMapper));
    }

    /**
     * 将文本首帧直接交给连接管理器线性处理。
     *
     * <p>超过限制时直接关闭，避免继续解析。是否首次提交由连接对象在锁内判断。
     *
     * @param webSocketSession 当前会话
     * @param message 客户端提交的文本消息
     */
    @Override
    protected void handleTextMessage(WebSocketSession webSocketSession, TextMessage message) {
        if (message.getPayloadLength() > AUTH_FRAME_MAX_BYTES) {
            webSocketConnectionService.close(webSocketSession.getId(), CloseReason.TOO_BIG_TO_PROCESS);
            return;
        }
        webSocketConnectionService.handleTextMessage(webSocketSession.getId(), message.getPayload());
    }

    /**
     * 当前协议不接受二进制消息。
     *
     * @param webSocketSession 当前会话
     * @param message 不受支持的二进制消息，正文不会参与鉴权
     */
    @Override
    protected void handleBinaryMessage(WebSocketSession webSocketSession, BinaryMessage message) {
        webSocketConnectionService.close(webSocketSession.getId(), CloseReason.POLICY_VIOLATION);
    }

    /**
     * 收到客户端自动回复的 Pong 控制帧，无锁刷新连接最近存活时间。
     *
     * @param socket 当前会话
     * @param message 协议层 Pong 控制帧
     */
    @Override
    protected void handlePongMessage(WebSocketSession socket, PongMessage message) {
        webSocketConnectionService.onPong(socket.getId());
    }

    /**
     * 传输错误时终止连接并清理状态。
     *
     * @param webSocketSession 出现传输故障的会话
     * @param failure 容器报告的异常，不向客户端回传异常详情
     */
    @Override
    public void handleTransportError(WebSocketSession webSocketSession, Throwable failure) {
        webSocketConnectionService.close(webSocketSession.getId(), CloseReason.SERVER_ERROR);
    }

    /**
     * 客户端或服务端关闭后的幂等清理。
     *
     * @param webSocketSession 已关闭的会话
     * @param status 容器报告的最终状态，此处无需再向对端发送关闭帧
     */
    @Override
    public void afterConnectionClosed(WebSocketSession webSocketSession, CloseStatus status) {
        webSocketConnectionService.onDisconnected(webSocketSession.getId());
    }
}
