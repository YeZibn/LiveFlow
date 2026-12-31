package com.liveflow.api.room.websocket.handler;

import com.liveflow.core.room.connection.service.RoomConnectionManager;
import java.util.Objects;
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
 * 房间 WebSocket 协议入口（薄适配层）。
 *
 * <p>只负责接收 Spring WebSocket 回调、限制首帧长度并严格解析首帧 JSON 中的 {@code ticket}，
 * 连接登记、首帧超时、鉴权线程启动与关闭清理全部委托给 {@link RoomConnectionManager}。
 */
@Component
@Profile("mysql & redis")
public class RoomWebSocketHandler extends TextWebSocketHandler {

    /** 认证首帧允许的最大载荷长度，单位为字节。 */
    private static final int AUTH_FRAME_MAX_BYTES = 1024;

    /** 管理本实例全部 WebSocket 连接的生命周期。 */
    private final RoomConnectionManager roomConnectionManager;

    /** 严格 JSON 读取器：拒绝重复键与尾随内容。 */
    private final ObjectReader authFrameReader;

    /**
     * 创建房间 WebSocket 处理器。
     *
     * @param roomConnectionManager 连接管理器
     * @param jsonMapper            应用全局 JSON 映射器
     */
    public RoomWebSocketHandler(RoomConnectionManager roomConnectionManager, JsonMapper jsonMapper) {
        this.roomConnectionManager = Objects.requireNonNull(roomConnectionManager, "连接管理器不能为空");
        Objects.requireNonNull(jsonMapper, "JSON 映射器不能为空");
        // 首帧解析开启重复字段与尾随内容校验，防止歧义载荷绕过检查
        this.authFrameReader = jsonMapper.readerFor(JsonNode.class)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    }

    /**
     * 握手成功后限制文本消息上限并登记连接。
     *
     * @param session 已完成握手但尚未鉴权的会话
     */
    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        // 先限制单条文本帧大小，再交给连接管理器登记并挂起 5s 首帧超时
        session.setTextMessageSizeLimit(AUTH_FRAME_MAX_BYTES);
        roomConnectionManager.open(session);
    }

    /**
     * 处理客户端文本消息：校验长度并解析认证首帧中的 Ticket，随后启动连接工作线程。
     *
     * @param session 当前 WebSocket 会话
     * @param message 客户端提交的文本消息
     */
    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) {
        // 超长消息直接按 TOO_BIG_TO_PROCESS 关闭，避免继续做 JSON 解析
        if (message.getPayloadLength() > AUTH_FRAME_MAX_BYTES) {
            roomConnectionManager.close(session.getId(), CloseStatus.TOO_BIG_TO_PROCESS);
            return;
        }

        // 解析首帧 JSON 结构；格式错误时不启动工作线程，直接按协议违规关闭
        String ticket = parseTicket(message.getPayload());
        if (ticket == null) {
            roomConnectionManager.close(session.getId(), CloseStatus.POLICY_VIOLATION);
            return;
        }

        // 委托管理器抢占唯一首帧权并启动鉴权线程（重复发帧由管理器主动关闭）
        roomConnectionManager.tryStartAuth(session, ticket);
    }

    /**
     * 当前协议不接受二进制消息，收到即按协议违规关闭。
     *
     * @param session 当前 WebSocket 会话
     * @param message 不受支持的二进制消息
     */
    @Override
    protected void handleBinaryMessage(WebSocketSession session, BinaryMessage message) {
        // 拒绝任何二进制帧，避免浪费资源或违反首帧协议约定
        roomConnectionManager.close(session.getId(), CloseStatus.POLICY_VIOLATION);
    }

    /**
     * 传输层出错时主动按服务端错误关闭连接。
     *
     * @param session 发生错误的会话
     * @param exception 容器报告的异常
     */
    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) {
        // 传输故障统一按 SERVER_ERROR 关闭，不向客户端暴露内部异常细节
        roomConnectionManager.close(session.getId(), CloseStatus.SERVER_ERROR);
    }

    /**
     * 底层连接已关闭后的被动清理通知（不重发 Close 帧）。
     *
     * @param session 已关闭的会话
     * @param status  容器报告的关闭状态
     */
    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        // 通知连接管理器幂等标记关闭并按规则回收索引
        roomConnectionManager.onDisconnected(session.getId());
    }

    /**
     * 严格解析认证首帧 {@code {"type":"auth","ticket":"..."}}。
     *
     * @param payload 首帧原始文本
     * @return 合法时返回 {@code ticket} 原文；结构或字段类型不合法时返回 {@code null}
     */
    private String parseTicket(String payload) {
        JsonNode root;
        try {
            root = authFrameReader.readValue(payload);
        } catch (JacksonException failure) {
            // 非法 JSON、重复键或存在尾随内容
            return null;
        }

        // 首帧必须恰好包含 type 和 ticket 两个字段
        if (root == null || !root.isObject() || root.size() != 2) {
            return null;
        }

        JsonNode typeNode = root.path("type");
        if (!typeNode.isString() || !"auth".equals(typeNode.asString())) {
            return null;
        }

        JsonNode ticketNode = root.path("ticket");
        if (!ticketNode.isString()) {
            return null;
        }

        return ticketNode.asString();
    }
}
