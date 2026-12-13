package com.liveflow.api.room.websocket.message;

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

/**
 * 每条连接由一个虚拟线程串行发送弹幕，保证同一连接不会并发写入两个批次。
 *
 * <p>同步发送期间，Redis 回调仍可以向本连接的队列追加消息。
 * 发送返回后再取下一批。关闭队列能唤醒等待取批的线程，无法中断正在进行的网络写入。
 */
public final class WebSocketMessageSender {
    /** 仅记录故障类型和定位连接所需的信息。 */
    private static final Logger log = LoggerFactory.getLogger(WebSocketMessageSender.class);
    /** 构造批量消息并序列化为 WebSocket 文本。 */
    private final JsonMapper json;
    /** 拒绝重复字段和尾随内容，确保每条输入只有一个 JSON 值。 */
    private final ObjectReader messageReader;
    /** 一条 WebSocket 消息最多包含的弹幕数。 */
    private final int maxBatchMessages;
    /** 从空队列等到首条弹幕后，允许继续合批的最长时间。 */
    private final Duration maxBatchWait;

    /**
     * 只保存可共享的 JSON 工具和批次配置，每次调用使用连接自己的队列。
     *
     * @param json 用于解析单条弹幕和序列化整批消息
     * @param maxBatchMessages 单帧最多包含的弹幕条数
     * @param maxBatchWait 空队列收到首条弹幕后允许的合批时间，零表示立即取出
     * @throws IllegalArgumentException 批次条数不为正数或等待时间为负数
     */
    public WebSocketMessageSender(JsonMapper json, int maxBatchMessages, Duration maxBatchWait) {
        this.json = Objects.requireNonNull(json, "JSON 映射器不能为空");
        if (maxBatchMessages <= 0) {
            throw new IllegalArgumentException("单批弹幕数量必须大于 0");
        }
        this.maxBatchMessages = maxBatchMessages;
        this.maxBatchWait = Objects.requireNonNull(maxBatchWait, "微批等待时间不能为空");
        if (maxBatchWait.isNegative()) {
            throw new IllegalArgumentException("微批等待时间不能小于 0");
        }
        this.messageReader = json.readerFor(JsonNode.class)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    }

    /**
     * 直接在连接线程中串行发送。队列关闭时返回，网络故障和中断交给调用方统一清理。
     * 队列锁在取批后就释放，慢客户端不会阻塞 Redis 回调入队。
     *
     * <p>调用前应已写出认证响应。上一批写入期间产生的积压会在下一轮直接取出，
     * 无需额外等满一个时间窗口。发送失败时不把旧批次重新塞回队列。
     *
     * @param socket 当前连接独占写入的 WebSocket 会话
     * @param queue 当前连接独立维护的弹幕队列
     * @throws IOException 会话已关闭或同步写入失败
     * @throws InterruptedException 等待取批时线程被中断
     */
    public void sendLoop(WebSocketSession socket, WebSocketMessageQueue queue)
            throws IOException, InterruptedException {
        while (!queue.isClosed()) {
            List<String> batch = queue.takeBatch(maxBatchMessages, maxBatchWait);
            if (batch.isEmpty()) {
                return;
            }

            String payload = buildFrame(batch);
            if (payload == null) {
                continue;
            }
            if (!socket.isOpen()) {
                throw new IOException("WebSocket 已关闭");
            }
            // 组帧期间房间可能已经退出。写入前再检查一次，尽量避免发送已作废的批次。
            if (!queue.isClosed()) {
                socket.sendMessage(new TextMessage(payload));
            }
        }
    }

    /**
     * 将有效的弹幕对象按原顺序放入 messages 数组，保留对象中的全部字段。
     * 单条解析失败只跳过该条，日志中不记录消息正文。
     *
     * @param batch 已从队列取出的单条弹幕 JSON 列表
     * @return 合并后的文本消息，整批都无效时返回 null
     */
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
