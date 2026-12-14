package com.liveflow.infrastructure.room.subscription.redis;

import com.liveflow.core.room.audience.subscription.RoomSubscriber;
import com.liveflow.infrastructure.room.broadcast.redis.channel.RoomMessageChannel;
import io.lettuce.core.AbstractRedisClient;
import io.lettuce.core.RedisChannelHandler;
import io.lettuce.core.RedisConnectionStateListener;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.SubscriptionListener;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;

/**
 * Redis 房间频道订阅操作。
 *
 * <p>只负责向 {@link RedisMessageListenerContainer} 注册/移除监听器，
 * 以及通过 Lettuce 客户端监听 Pub/Sub 连接断开事件；不维护房间成员或等待超时。
 *
 * <p>同一房间退订后可能很快再次订阅。每次注册使用独立的适配器，
 * 这样即使频道名没有变化，迟到的旧确认也不会被转发给新房间。
 */
@Component
@Profile("mysql & redis")
public class RedisRoomSubscriber implements RoomSubscriber {
    /** 记录故障和定位信息，避免输出凭证及消息正文。 */
    private static final Logger log = LoggerFactory.getLogger(RedisRoomSubscriber.class);

    /** 各本地房间共享的订阅容器。 */
    private final RedisMessageListenerContainer redisMessageListenerContainer;
    /** 只分发普通弹幕，确认和断线通知在底层回调中直接处理。 */
    private final RoomMessageDispatcher roomMessageDispatcher;
    /** 复用严格解析配置，在入队前校验每条弹幕必须是单个合法 JSON 对象。 */
    private final ObjectReader messageReader;
    /** 断线后旧连接上排队的弹幕失效，防止重连后向新观众补发旧内容。 */
    private final AtomicLong generation = new AtomicLong();

    /** Pub/Sub 订阅连接断开时的通知回调。 */
    private volatile Runnable connectionLostCallback;
    /** 若底层是 Lettuce，则保存已注册的连接状态监听器以便停机移除。 */
    private final AbstractRedisClient abstractRedisClient;
    /** 监听订阅连接断开，销毁时从客户端移除。 */
    private final RedisConnectionStateListener redisConnectionStateListener;

    /**
     * 复用房间监听容器。使用 Lettuce 时额外监听 Pub/Sub 断线，便于通知房间重新等待确认。
     *
     * @param redisMessageListenerContainer 所有房间共用的 Spring Redis 消息监听容器
     * @param roomMessageDispatcher 按房间分片串行投递弹幕的有界分发器
     * @param jsonMapper 用于创建严格的弹幕 JSON 对象校验读取器
     */
    public RedisRoomSubscriber(
            @Qualifier("roomRedisListenerContainer") RedisMessageListenerContainer redisMessageListenerContainer,
            @Qualifier("roomMessageDispatcher") RoomMessageDispatcher roomMessageDispatcher,
            JsonMapper jsonMapper
    ) {
        this.roomMessageDispatcher = Objects.requireNonNull(roomMessageDispatcher, "弹幕分发器不能为空");
        this.redisMessageListenerContainer = Objects.requireNonNull(redisMessageListenerContainer, "Redis 监听容器不能为空");
        Objects.requireNonNull(jsonMapper, "JSON 映射器不能为空");
        this.messageReader = jsonMapper.readerFor(JsonNode.class)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

        AbstractRedisClient abstractRedisClient = null;
        RedisConnectionStateListener redisConnectionStateListener = null;
        if (redisMessageListenerContainer.getConnectionFactory() instanceof LettuceConnectionFactory lettuceConnectionFactory) {
            abstractRedisClient = lettuceConnectionFactory.getNativeClient();
            if (abstractRedisClient != null) {
                redisConnectionStateListener = new RedisConnectionStateListener() {
                    /** 仅订阅连接断开时撤销房间就绪状态，普通命令连接不影响订阅。 */
                    @Override
                    public void onRedisDisconnected(RedisChannelHandler<?, ?> connection) {
                        // 仅当断开的是 Pub/Sub 订阅连接时撤销房间就绪状态，忽略普通命令连接断开。
                        if (connection instanceof StatefulRedisPubSubConnection<?, ?>) {
                            notifyConnectionLost();
                        }
                    }
                };
                abstractRedisClient.addListener(redisConnectionStateListener);
            }
        }
        this.abstractRedisClient = abstractRedisClient;
        this.redisConnectionStateListener = redisConnectionStateListener;
    }

    /**
     * 注册 Pub/Sub 订阅连接断开回调。
     *
     * @param callback 由房间注册表提供的通知方法，后一次设置会覆盖前一次
     */
    @Override
    public void setConnectionLostCallback(Runnable callback) {
        this.connectionLostCallback = callback;
    }

    /** 触发断线通知（由 Lettuce Pub/Sub 断线监听器或测试调用）。 */
    public void notifyConnectionLost() {
        // 先让旧任务失效，再撤销房间就绪状态。即使队列在重连后才被消费，也能识别旧任务。
        generation.incrementAndGet();
        Runnable callback = this.connectionLostCallback;
        if (callback != null) {
            callback.run();
        }
    }

    /** 每次注册使用独立适配器。注册部分成功后抛错时，也要尝试清理该适配器。 */
    @Override
    public Subscription subscribe(UUID roomId, Runnable onSubscribed, Consumer<String> onMessage) {
        ChannelTopic topic = new ChannelTopic(RoomMessageChannel.of(roomId));
        ChannelAdapter adapter = new ChannelAdapter(roomId, topic, onSubscribed, onMessage);
        try {
            redisMessageListenerContainer.addMessageListener(adapter, topic);
            return adapter;
        } catch (RuntimeException failure) {
            boolean interrupted = Thread.interrupted();
            try {
                adapter.unsubscribe();
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            throw failure;
        }
    }

    /** 释放客户端级别的断线监听器。 */
    @PreDestroy
    public void shutdown() {
        connectionLostCallback = null;
        if (abstractRedisClient != null && redisConnectionStateListener != null) {
            abstractRedisClient.removeListener(redisConnectionStateListener);
        }
    }

    /** 句柄本身也是 Spring 监听器，退订无需另建监听器索引。 */
    private final class ChannelAdapter implements MessageListener, SubscriptionListener, Subscription {
        /** 本次订阅对应的房间 ID，用于按房间分片分发弹幕。 */
        private final UUID roomId;
        /** 本次注册使用的频道，注销时传回同一个对象。 */
        private final ChannelTopic topic;
        /** 退订前清空两个回调，避免移除失败后仍持有房间。 */
        private volatile Runnable onSubscribed;
        private volatile Consumer<String> onMessage;

        /** 保存本轮的回调，不跨代复用。 */
        private ChannelAdapter(UUID roomId, ChannelTopic topic, Runnable onSubscribed, Consumer<String> onMessage) {
            this.roomId = roomId;
            this.topic = topic;
            this.onSubscribed = onSubscribed;
            this.onMessage = onMessage;
        }

        /** 只转发当前频道的确认，包括重连后的确认。 */
        @Override
        public void onChannelSubscribed(byte[] channel, long count) {
            Runnable callback = onSubscribed;
            if (callback != null && topic.getTopic().equals(new String(channel, StandardCharsets.UTF_8))) {
                callback.run();
            }
        }

        /** 解码并校验为合法 JSON 对象后交给房间服务入队，不在 Redis 回调中写 WebSocket。 */
        @Override
        public void onMessage(Message message, byte[] pattern) {
            long receivedGeneration = generation.get();
            try {
                roomMessageDispatcher.dispatch(roomId, () -> {
                    Consumer<String> callback = onMessage;
                    if (callback == null || generation.get() != receivedGeneration) {
                        return;
                    }
                    String payload = new String(message.getBody(), StandardCharsets.UTF_8);
                    if (!isValidJsonObject(payload)) {
                        log.warn("跳过格式无效的房间广播弹幕，channel={}", topic.getTopic());
                        return;
                    }
                    callback.accept(payload);
                });
            } catch (RejectedExecutionException overloaded) {
                // 实时广播不重试。队满不能退回网络线程同步执行，否则会乱序或阻塞确认。
                log.warn("频道 {} 消息分发队列已满或正在关闭", topic.getTopic());
            }
        }

        /** 先停用，再在锁外移除。瞬时故障允许再试一次，避免无限阻塞离房。 */
        @Override
        public void unsubscribe() {
            synchronized (this) {
                if (onSubscribed == null) {
                    return;
                }
                onSubscribed = null;
                onMessage = null;
            }
            for (int attempt = 1; attempt <= 2; attempt++) {
                try {
                    redisMessageListenerContainer.removeMessageListener(this, topic);
                    return;
                } catch (RuntimeException failure) {
                    log.warn("频道 {} 第 {} 次移除监听器失败", topic.getTopic(), attempt, failure);
                }
            }
        }
    }

    /** 校验载荷为单个合法 JSON 对象（拒绝重复键、尾随内容与非对象类型），不打印原文。 */
    private boolean isValidJsonObject(String payload) {
        try {
            JsonNode node = messageReader.readValue(payload);
            return node != null && node.isObject();
        } catch (JacksonException failure) {
            return false;
        }
    }
}
