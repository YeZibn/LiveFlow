package com.liveflow.api.room.websocket.adapter;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.web.socket.PingMessage;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketMessage;
import org.springframework.web.socket.WebSocketSession;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 验证 Spring 传输适配器的批量 JSON 拼帧协议。 */
class SpringWebSocketTransportTest {
    /** 复用应用配置的 JSON 映射器，保持协议字段编码一致。 */
    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    /** 已校验的单条弹幕 JSON 按原顺序直接拼装为 messages 数组，并保留全部扩展字段。 */
    @Test
    void buildsBatchFrameInOrderPreservingExtensionFields() throws Exception {
        BlockingQueue<String> sent = new LinkedBlockingQueue<>();
        WebSocketSession webSocketSession = socket(message -> sent.add(message.getPayload()));
        SpringWebSocketTransport springWebSocketTransport =
                new SpringWebSocketTransport(webSocketSession, jsonMapper);
        springWebSocketTransport.sendMessages(List.of(
                "{\"id\":1,\"extra\":{\"key\":true}}", "{\"id\":2}"));
        JsonNode frame = jsonMapper.readTree(sent.poll(2, TimeUnit.SECONDS));
        assertEquals("messages", frame.get("type").asString());
        assertEquals(2, frame.get("messages").size());
        assertEquals(1, frame.get("messages").get(0).get("id").asInt());
        assertTrue(frame.get("messages").get(0).get("extra").get("key").asBoolean());
        assertEquals(2, frame.get("messages").get(1).get("id").asInt());
    }

    /** 空批次不触发 WebSocket 写入。 */
    @Test
    void skipsEmptyBatchWithoutSending() throws Exception {
        BlockingQueue<String> sent = new LinkedBlockingQueue<>();
        SpringWebSocketTransport transport = new SpringWebSocketTransport(
                socket(message -> sent.add(message.getPayload())), jsonMapper);
        transport.sendMessages(List.of());
        assertTrue(sent.isEmpty());
    }

    /** sendPing 写出协议层 PingMessage 控制帧。 */
    @Test
    void sendsProtocolPingMessage() throws Exception {
        BlockingQueue<WebSocketMessage<?>> sent = new LinkedBlockingQueue<>();
        WebSocketSession session = (WebSocketSession) Proxy.newProxyInstance(
                WebSocketSession.class.getClassLoader(),
                new Class<?>[] {WebSocketSession.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("getId")) return "test";
                    if (method.getName().equals("isOpen")) return true;
                    if (method.getName().equals("sendMessage")) {
                        sent.add((WebSocketMessage<?>) args[0]);
                        return null;
                    }
                    return null;
                });
        SpringWebSocketTransport transport = new SpringWebSocketTransport(session, jsonMapper);
        transport.sendPing();
        assertInstanceOf(PingMessage.class, sent.poll(1, TimeUnit.SECONDS));
    }

    /** 注入写入行为，用同一会话替身模拟成功、阻塞和异常。 */
    private interface SendAction {
        /** 由测试决定写入是成功、阻塞还是抛出网络异常。 */
        void send(TextMessage message) throws IOException;
    }

    /** 构造可注入写入行为的会话替身。 */
    private WebSocketSession socket(SendAction action) {
        return (WebSocketSession) Proxy.newProxyInstance(WebSocketSession.class.getClassLoader(),
                new Class<?>[] {WebSocketSession.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getId")) return "test";
                    if (method.getName().equals("isOpen")) return true;
                    if (method.getName().equals("sendMessage")) { action.send((TextMessage) args[0]); return null; }
                    return null;
                });
    }
}
