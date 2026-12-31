package com.liveflow.infrastructure.room.subscription.redis;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.SubscriptionListener;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectReader;

/**
 * 单轮房间频道订阅适配器：负责接收 Spring Redis 的确认与消息回调，并在退订时停用移除。
 *
 * <p>每轮订阅创建独立实例，退订时清空回调并移除监听器，不跨轮复用，
 * 避免同一频道退订又重新订阅时出现确认或消息串扰。
 */
final class ChannelAdapter implements MessageListener, SubscriptionListener {

    /** 记录无效弹幕丢弃、分发队列满和退订异常，不打印消息正文。 */
    private static final Logger log = LoggerFactory.getLogger(ChannelAdapter.class);

    /** 本轮订阅所属房间 ID，用于按房间分片分发弹幕。 */
    private final UUID roomId;
    /** 本轮订阅对应的 Redis 频道，注销时传回同一对象。 */
    private final ChannelTopic topic;
    /** 负责移除当前监听器的 Spring Redis 容器。 */
    private final RedisMessageListenerContainer listenerContainer;
    /** 按房间分片串行投递弹幕的分发器。 */
    private final RoomMessageDispatcher dispatcher;
    /** 严格 JSON 对象读取器（拒绝重复键与尾随内容）。 */
    private final ObjectReader messageReader;
    /** 订阅确认回调；退订时置空。 */
    private volatile Runnable onSubscribed;
    /** 单条弹幕回调；退订时置空。 */
    private volatile Consumer<String> onMessage;

    /**
     * 创建单轮订阅适配器。
     *
     * @param roomId            房间 ID
     * @param topic             Redis 频道
     * @param listenerContainer 共享的监听容器
     * @param dispatcher        弹幕分发器
     * @param messageReader     严格 JSON 读取器
     * @param onSubscribed      频道确认回调
     * @param onMessage         弹幕消息回调
     */
    ChannelAdapter(
            UUID roomId,
            ChannelTopic topic,
            RedisMessageListenerContainer listenerContainer,
            RoomMessageDispatcher dispatcher,
            ObjectReader messageReader,
            Runnable onSubscribed,
            Consumer<String> onMessage) {
        this.roomId = Objects.requireNonNull(roomId, "房间 ID 不能为空");
        this.topic = Objects.requireNonNull(topic, "频道不能为空");
        this.listenerContainer = Objects.requireNonNull(listenerContainer, "Redis 监听容器不能为空");
        this.dispatcher = Objects.requireNonNull(dispatcher, "弹幕分发器不能为空");
        this.messageReader = Objects.requireNonNull(messageReader, "JSON 读取器不能为空");
        this.onSubscribed = onSubscribed;
        this.onMessage = onMessage;
    }

    /**
     * 收到 Redis 频道确认后直接转发（不进入弹幕分发队列）。
     *
     * @param channel Redis 确认的频道字节
     * @param count   当前连接订阅的频道总数
     */
    @Override
    public void onChannelSubscribed(byte[] channel, long count) {
        // 先读取局部引用并核对频道名，防止退订并发清空导致的空指针或错频道确认
        Runnable callback = onSubscribed;
        if (callback != null && topic.getTopic().equals(new String(channel, StandardCharsets.UTF_8))) {
            callback.run();
        }
    }

    /**
     * 收到 Redis 弹幕后投递给分片分发器，校验为合法 JSON 对象再回调业务层。
     *
     * @param message Redis 消息
     * @param pattern 模式订阅参数（频道订阅时为空）
     */
    @Override
    public void onMessage(Message message, byte[] pattern) {
        try {
            // 切离 Redis 网络回调线程，避免广播遍历阻塞确认或其他频道
            dispatcher.dispatch(roomId, () -> {
                // 任务在队列中等待期间可能已被退订，执行前再次检查回调
                Consumer<String> callback = onMessage;
                if (callback == null) {
                    return;
                }
                String payload = new String(message.getBody(), StandardCharsets.UTF_8);
                if (!isValidJsonObject(payload)) {
                    log.warn("跳过无效广播弹幕，channel={}", topic.getTopic());
                    return;
                }
                callback.accept(payload);
            });
        } catch (RejectedExecutionException overloaded) {
            // 实时弹幕允许丢失，队满不退回网络线程同步执行
            log.warn("频道 {} 消息分发队列已满或正在关闭", topic.getTopic());
        }
    }

    /**
     * 停用本轮回调并从监听容器中移除当前适配器（幂等）。
     */
    void unsubscribe() {
        // 锁内仅判断并清空回调引用，保证重复退订幂等且先切断业务回调
        synchronized (this) {
            if (onSubscribed == null && onMessage == null) {
                return;
            }
            onSubscribed = null;
            onMessage = null;
        }

        // 在对象锁外向监听容器注销当前适配器
        try {
            listenerContainer.removeMessageListener(this, topic);
        } catch (RuntimeException failure) {
            log.warn("频道 {} 移除监听器失败", topic.getTopic(), failure);
        }
    }

    /** 校验载荷为单个合法 JSON 对象（拒绝重复键、尾随内容和非对象类型）。 */
    private boolean isValidJsonObject(String payload) {
        try {
            JsonNode node = messageReader.readValue(payload);
            return node != null && node.isObject();
        } catch (JacksonException failure) {
            return false;
        }
    }
}
