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
    /** 写出 authenticated 后交给当前发送线程使用的连接。 */
    private final WebSocketSession socket;
    /** 与连接共享的待发队列，关闭时通知发送循环退出。 */
    private final WebSocketMessageQueue queue;
    /** 构造批量消息并序列化为 WebSocket 文本。 */
    private final JsonMapper json;
    /** 拒绝重复字段和尾随内容，确保每条输入只有一个 JSON 值。 */
    private final ObjectReader messageReader;
    /** 一条 WebSocket 消息最多包含的弹幕数。 */
    private final int maxBatchMessages;
    /** 从空队列等到首条弹幕后，允许继续合批的最长时间。 */
    private final Duration maxBatchWait;
    /** 通知连接管理器清理异常连接及其房间登记。 */
    private final Runnable failureAction;
    /** 认证响应写出成功后才启动，避免弹幕抢在认证响应之前写出。 */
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
        if (maxBatchMessages <= 0) {
            throw new IllegalArgumentException("单批弹幕数量必须大于 0");
        }
        this.maxBatchMessages = maxBatchMessages;
        this.maxBatchWait = Objects.requireNonNull(maxBatchWait, "微批等待时间不能为空");
        if (maxBatchWait.isNegative()) {
            throw new IllegalArgumentException("微批等待时间不能小于 0");
        }
        this.failureAction = Objects.requireNonNull(failureAction, "发送失败处理动作不能为空");
        this.messageReader = json.readerFor(JsonNode.class)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.senderThread = Thread.ofVirtual().name("room-websocket-sender").unstarted(this::sendLoop);
    }

    /** 启动当前连接唯一的发送线程，只能调用一次。 */
    public void start() {
        senderThread.start();
    }

    /** 在队列锁外构建和发送帧，避免网络阻塞影响入队。 */
    private void sendLoop() {
        try {
            while (true) {
                List<String> batch = queue.takeBatch(maxBatchMessages, maxBatchWait);
                // 队列关闭是正常退出路径，不触发发送失败回调。
                if (batch.isEmpty()) {
                    return;
                }
                String payload = buildFrame(batch);
                // 整批都被过滤时继续取下一批，不发送空数组。
                if (payload == null) {
                    continue;
                }
                // 组帧期间连接可能已关闭。检查通过后仍可能断开，由下方异常分支处理。
                if (!socket.isOpen()) {
                    throw new IOException("WebSocket 已关闭");
                }
                // 同步写出完成后才进入下一轮，发送失败的批次不重新入队。
                socket.sendMessage(new TextMessage(payload));
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            // 队列已关闭说明清理已经开始，只有意外中断才需要通知连接管理器。
            if (!queue.isClosed()) {
                failureAction.run();
            }
        } catch (IOException | RuntimeException failure) {
            log.warn("WebSocket 弹幕发送失败，连接 ID：{}，异常类型：{}", socket.getId(), failure.getClass().getSimpleName());
            failureAction.run();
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
