package com.liveflow.api.room.websocket;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/** 一条连接独占的虚拟线程发送器；同步发送上一批后，再从队列取下一批。 */
public final class WebSocketMessageSender {
    private static final Logger log = LoggerFactory.getLogger(WebSocketMessageSender.class);
    private final WebSocketSession socket;
    private final WebSocketMessageQueue queue;
    private final JsonMapper json;
    private final ObjectReader messageReader;
    private final int maxBatchMessages;
    private final Duration maxBatchWait;
    private final Runnable failureAction;
    private final Thread senderThread;

    /**
     * 创建但不启动发送线程；应在 authenticated 写出成功后启动。
     * @param socket 底层 WebSocket 连接
     * @param queue 当前连接的待发队列
     * @param json JSON 映射器
     * @param maxBatchMessages 单批最多消息数
     * @param maxBatchWait 空队列等到第一条后的最长合批时间
     * @param failureAction 发送失败或线程意外中断后的连接清理动作
     */
    public WebSocketMessageSender(WebSocketSession socket, WebSocketMessageQueue queue, JsonMapper json,
            int maxBatchMessages, Duration maxBatchWait, Runnable failureAction) {
        this.socket = Objects.requireNonNull(socket, "WebSocket 连接不能为空");
        this.queue = Objects.requireNonNull(queue, "弹幕队列不能为空");
        this.json = Objects.requireNonNull(json, "JSON 映射器不能为空");
        if (maxBatchMessages <= 0) throw new IllegalArgumentException("单批弹幕数量必须大于 0");
        this.maxBatchMessages = maxBatchMessages;
        this.maxBatchWait = Objects.requireNonNull(maxBatchWait, "微批等待时间不能为空");
        if (maxBatchWait.isNegative()) throw new IllegalArgumentException("微批等待时间不能小于 0");
        this.failureAction = Objects.requireNonNull(failureAction, "发送失败处理动作不能为空");
        this.messageReader = json.readerFor(JsonNode.class)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.senderThread = Thread.ofVirtual().name("room-websocket-sender").unstarted(this::sendLoop);
    }

    /** 启动当前连接唯一的发送线程，只能调用一次。 */
    public void start() { senderThread.start(); }

    /** 在队列锁外构建和发送帧，避免网络阻塞影响入队。 */
    private void sendLoop() {
        try {
            while (true) {
                List<String> batch = queue.takeBatch(maxBatchMessages, maxBatchWait);
                if (batch.isEmpty()) {
                    return;
                }
                String payload = buildFrame(batch);
                if (payload == null) continue;
                if (!socket.isOpen()) throw new IOException("WebSocket 已关闭");
                socket.sendMessage(new TextMessage(payload));
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            if (!queue.isClosed()) failureAction.run();
        } catch (IOException | RuntimeException failure) {
            log.warn("WebSocket 弹幕发送失败，连接 ID：{}，异常类型：{}", socket.getId(), failure.getClass().getSimpleName());
            failureAction.run();
        }
    }

    /** 将单条 JSON 对象合成一帧；无效消息单独跳过，不输出消息正文。 */
    private String buildFrame(List<String> batch) {
        ObjectNode frame = json.createObjectNode();
        frame.put("type", "messages");
        ArrayNode messages = frame.putArray("messages");
        for (String payload : batch) {
            try {
                JsonNode message = messageReader.readValue(payload);
                if (message == null || !message.isObject()) {
                    log.warn("跳过非对象格式的 WebSocket 弹幕");
                    continue;
                }
                messages.add(message);
            } catch (JacksonException failure) {
                log.warn("跳过格式无效的 WebSocket 弹幕");
            }
        }
        if (messages.isEmpty()) {
            return null;
        }
        return json.writeValueAsString(frame);
    }
}
