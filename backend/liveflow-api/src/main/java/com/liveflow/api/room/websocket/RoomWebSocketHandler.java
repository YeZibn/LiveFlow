package com.liveflow.api.room.websocket;

import com.liveflow.api.room.websocket.connection.WebSocketConnectionManager;

import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.BinaryMessage;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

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
    private final WebSocketConnectionManager connectionManager;

    /** 所有握手、消息和关闭事件都交给同一个管理器，按连接 ID 查找对应的连接。 */
    public RoomWebSocketHandler(WebSocketConnectionManager connectionManager) {
        this.connectionManager = connectionManager;
    }

    /**
     * 握手成功后限制首帧大小并登记连接。
     *
     * @param socket 已完成握手但尚未通过房间鉴权的会话
     */
    @Override
    public void afterConnectionEstablished(WebSocketSession socket) {
        socket.setTextMessageSizeLimit(AUTH_FRAME_MAX_BYTES);
        connectionManager.open(socket);
    }

    /**
     * 将文本首帧直接交给连接管理器线性处理。
     *
     * <p>超过限制时直接关闭，避免继续解析。是否首次提交由连接对象在锁内判断。
     *
     * @param socket 当前会话
     * @param message 客户端提交的文本消息
     */
    @Override
    protected void handleTextMessage(WebSocketSession socket, TextMessage message) {
        if (message.getPayloadLength() > AUTH_FRAME_MAX_BYTES) {
            connectionManager.close(socket, CloseStatus.TOO_BIG_TO_PROCESS);
            return;
        }
        connectionManager.handleTextMessage(socket, message);
    }

    /**
     * 当前协议不接受二进制消息。
     *
     * @param socket 当前会话
     * @param message 不受支持的二进制消息，正文不会参与鉴权
     */
    @Override
    protected void handleBinaryMessage(WebSocketSession socket, BinaryMessage message) {
        connectionManager.close(socket, CloseStatus.POLICY_VIOLATION);
    }

    /**
     * 传输错误时终止连接并清理状态。
     *
     * @param socket 出现传输故障的会话
     * @param failure 容器报告的异常，不向客户端回传异常详情
     */
    @Override
    public void handleTransportError(WebSocketSession socket, Throwable failure) {
        connectionManager.close(socket, CloseStatus.SERVER_ERROR);
    }

    /**
     * 客户端或服务端关闭后的幂等清理。
     *
     * @param socket 已关闭的会话
     * @param status 容器报告的最终状态，此处无需再向对端发送关闭帧
     */
    @Override
    public void afterConnectionClosed(WebSocketSession socket, CloseStatus status) {
        connectionManager.onDisconnected(socket);
    }
}
