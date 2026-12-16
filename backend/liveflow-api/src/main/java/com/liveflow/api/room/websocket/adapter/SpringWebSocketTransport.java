package com.liveflow.api.room.websocket.adapter;

import com.liveflow.core.room.connection.transport.WebSocketTransport;
import com.liveflow.core.room.ticket.exception.RoomTicketFailure;
import java.io.IOException;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.PingMessage;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;

/** 将单个 Spring 会话适配为 Core 的连接通道，集中处理 JSON 协议和关闭状态码。 */
public final class SpringWebSocketTransport implements WebSocketTransport {
    /** 记录故障和定位信息，避免输出凭证及消息正文。 */
    private static final Logger log = LoggerFactory.getLogger(SpringWebSocketTransport.class);
    /** 当前握手建立的 Spring 会话。 */
    private final WebSocketSession webSocketSession;
    /** 复用严格解析配置，用于首帧认证解析（拒绝重复字段与尾随内容）。 */
    private final ObjectReader objectReader;

    /** 每条连接独立绑定一个会话，首帧拒绝重复字段及尾随内容。 */
    public SpringWebSocketTransport(WebSocketSession webSocketSession, JsonMapper jsonMapper) {
        this.webSocketSession = webSocketSession;
        this.objectReader = jsonMapper.readerFor(JsonNode.class)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    }

    /** 返回握手生成的连接标识，用于定位同一会话的后续回调。 */
    @Override
    public String connectionId() {
        return webSocketSession.getId();
    }

    /** 查询当前传输状态。检查后对端仍可能断开，发送方仍需处理写入失败。 */
    @Override
    public boolean isOpen() {
        return webSocketSession.isOpen();
    }

    /** 同步写出绑定房间的认证确认。写入失败时连接不得进入就绪状态。 */
    @Override
    public void sendAuthenticated(UUID roomId) throws IOException {
        String response = "{\"type\":\"authenticated\",\"roomId\":\"" + roomId + "\"}";
        webSocketSession.sendMessage(new TextMessage(response));
    }

    /** 保持批内顺序，仅发送包含有效弹幕的文本帧。 */
    @Override
    public void sendMessages(List<String> batch) throws IOException {
        String payload = buildFrame(batch);
        if (payload != null && webSocketSession.isOpen()) {
            webSocketSession.sendMessage(new TextMessage(payload));
        }
    }

    /** 同步写出协议层 Ping 控制帧；空载荷仅占 2 字节帧头，由对端浏览器自动回复 Pong。 */
    @Override
    public void sendPing() throws IOException {
        if (webSocketSession.isOpen()) {
            webSocketSession.sendMessage(new PingMessage());
        }
    }

    /** 通道可能在关闭回调到达前自行断开。关闭失败不影响房间其余连接的清理。 */
    @Override
    public void close(CloseReason reason) {
        CloseStatus status = switch (reason) {
            case GOING_AWAY -> CloseStatus.GOING_AWAY;
            case POLICY_VIOLATION -> CloseStatus.POLICY_VIOLATION;
            case TOO_BIG_TO_PROCESS -> CloseStatus.TOO_BIG_TO_PROCESS;
            case SERVER_ERROR -> CloseStatus.SERVER_ERROR;
            case SERVICE_OVERLOAD -> CloseStatus.SERVICE_OVERLOAD;
        };
        try {
            if (webSocketSession.isOpen()) {
                webSocketSession.close(status);
            }
        } catch (IOException | RuntimeException failure) {
            log.debug("关闭连接 {} 时通道不可用", connectionId(), failure);
        }
    }

    /**
     * 首帧只允许 type 和 ticket 两个字段。此处检查消息结构，Ticket 的有效性由兑换服务判断。
     *
     * @param payload 客户端提交的首帧文本
     * @return ticket 字段的字符串原值
     * @throws RoomTicketFailure 消息结构、消息类型或 ticket 字段类型不符合协议
     */
    @Override
    public String readTicket(String payload) {
        JsonNode input;
        try {
            input = objectReader.readValue(payload);
        } catch (JacksonException invalid) {
            throw new RoomTicketFailure(RoomTicketFailure.Code.TICKET_INVALID);
        }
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
     * 将已在上游校验过的单条弹幕 JSON 按原顺序直接拼装为 messages 数组帧，
     * 避免每条连接重复反序列化和重新序列化。
     *
     * @param batch 已从队列取出的单条弹幕 JSON 列表
     * @return 合并后的文本消息，批次为空时返回 null
     */
    private String buildFrame(List<String> batch) {
        if (batch.isEmpty()) {
            return null;
        }
        int estimatedLength = 32;
        for (String payload : batch) {
            estimatedLength += payload.length() + 1;
        }
        StringBuilder frame = new StringBuilder(estimatedLength);
        frame.append("{\"type\":\"messages\",\"messages\":[");
        for (int i = 0; i < batch.size(); i++) {
            if (i > 0) {
                frame.append(',');
            }
            frame.append(batch.get(i));
        }
        frame.append("]}");
        return frame.toString();
    }
}
