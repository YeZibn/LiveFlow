package com.liveflow.api.room.websocket;

import com.liveflow.api.room.websocket.connection.WebSocketConnection;
import com.liveflow.api.room.websocket.connection.WebSocketConnectionManager;
import com.liveflow.core.room.ticket.exception.RoomTicketFailure;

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
 * 房间 WebSocket 协议入口。客户端只允许发送一次文本认证首帧，
 * 弹幕提交仍走 HTTP。连接状态、Ticket 兑换和房间清理由连接管理器协调。
 */
@Component
@Profile("mysql & redis")
public class RoomWebSocketHandler extends TextWebSocketHandler {
    /** 认证文本消息的最大载荷大小，单位为字节。 */
    private static final int AUTH_FRAME_MAX_BYTES = 1024;
    /** 管理本实例从握手到关闭的全部连接。 */
    private final WebSocketConnectionManager connectionManager;
    /** 使用严格读取选项解析客户端认证首帧。 */
    private final ObjectReader authenticationReader;

    /**
     * @param connectionManager 连接生命周期管理器
     * @param jsonMapper 用于创建严格的认证消息读取器
     */
    public RoomWebSocketHandler(
            WebSocketConnectionManager connectionManager,
            JsonMapper jsonMapper
    ) {
        this.connectionManager = connectionManager;
        // 拒绝重复字段和对象后的第二个 JSON 值。
        this.authenticationReader = jsonMapper.readerFor(JsonNode.class)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    }

    /** 握手成功后限制文本大小，登记连接并等待认证首帧。 */
    @Override
    public void afterConnectionEstablished(WebSocketSession socket) {
        // 认证阶段只需一条小文本，先设置容器侧消息大小上限。
        socket.setTextMessageSizeLimit(AUTH_FRAME_MAX_BYTES);
        connectionManager.open(socket);
    }

    /**
     * 处理客户端文本消息；当前只接受一次 auth 首帧，Ticket 绑定由服务端存储决定。
     * 认证、房间订阅和登记成功后发送 authenticated，再将连接标记为 READY。
     * @param socket 当前 WebSocket 连接
     * @param message 客户端发送的文本消息
     */
    @Override
    protected void handleTextMessage(WebSocketSession socket, TextMessage message) {
        // 先检查连接状态，避免对重复或超时的首帧继续解析和兑换。
        WebSocketConnection connection = connectionManager.beginAuthentication(socket);
        if (connection == null) {
            return;
        }
        if (message.getPayloadLength() > AUTH_FRAME_MAX_BYTES) {
            connectionManager.close(connection, CloseStatus.TOO_BIG_TO_PROCESS);
            return;
        }

        String ticket;
        try {
            ticket = readTicket(message.getPayload());
        } catch (JacksonException | RoomTicketFailure failure) {
            connectionManager.close(connection, CloseStatus.POLICY_VIOLATION);
            return;
        }
        connectionManager.authenticate(connection, ticket);
    }

    /**
     * 当前协议不接受二进制消息，收到后终止连接。
     * @param socket 当前 WebSocket 连接
     * @param message 客户端发送的二进制消息
     */
    @Override
    protected void handleBinaryMessage(WebSocketSession socket, BinaryMessage message) {
        connectionManager.close(socket, CloseStatus.POLICY_VIOLATION);
    }

    /**
     * 传输错误时终止连接并清理状态。
     * @param socket 发生错误的连接
     * @param failure 底层传输异常
     */
    @Override
    public void handleTransportError(WebSocketSession socket, Throwable failure) {
        connectionManager.close(socket, CloseStatus.SERVER_ERROR);
    }

    /**
     * 客户端或服务端关闭后的幂等清理，同时中断尚在等待的认证超时线程。
     * @param socket 已关闭的连接
     * @param status WebSocket 关闭状态
     */
    @Override
    public void afterConnectionClosed(WebSocketSession socket, CloseStatus status) {
        connectionManager.onDisconnected(socket);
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
        JsonNode input = authenticationReader.readValue(payload);
        if (input == null || !input.isObject()) {
            throw new RoomTicketFailure(RoomTicketFailure.Code.TICKET_INVALID);
        }
        if (input.size() != 2) {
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
}
