package com.liveflow.infrastructure.room.subscription.dao;

import com.liveflow.core.room.subscription.listener.RoomChannelListener;
import com.liveflow.infrastructure.room.broadcast.redis.channel.RoomMessageChannel;
import io.lettuce.core.AbstractRedisClient;
import io.lettuce.core.RedisChannelHandler;
import io.lettuce.core.RedisConnectionStateListener;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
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
public class RoomSubscriptionRedis {
    /** 记录故障和定位信息，避免输出凭证及消息正文。 */
    private static final Logger log = LoggerFactory.getLogger(RoomSubscriptionRedis.class);

    /** 各本地房间共享的订阅容器。 */
    private final RedisMessageListenerContainer redisMessageListenerContainer;
    /** 记录每个回调对象对应的 Spring 适配器，供退订时精准移除。 */
    private final Map<RoomChannelListener, ChannelAdapter> adapters = new ConcurrentHashMap<>();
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
     */
    public RoomSubscriptionRedis(
            @Qualifier("roomRedisListenerContainer") RedisMessageListenerContainer redisMessageListenerContainer
    ) {
        this.redisMessageListenerContainer = Objects.requireNonNull(redisMessageListenerContainer, "Redis 监听容器不能为空");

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
    public void setConnectionLostCallback(Runnable callback) {
        this.connectionLostCallback = callback;
    }

    /** 触发断线通知（由 Lettuce Pub/Sub 断线监听器或测试调用）。 */
    public void notifyConnectionLost() {
        Runnable callback = this.connectionLostCallback;
        if (callback != null) {
            callback.run();
        }
    }

    /**
     * 向容器注册房间频道监听器。方法返回不代表 Redis 已返回订阅确认。
     *
     * <p>调用前先保存监听器与适配器的对应关系。若注册中途抛出异常，调用方仍可在 finally 中按原对象退订。
     *
     * @param roomId 房间 ID
     * @param roomChannelListener 本次订阅对应的回调对象
     */
    public void subscribe(UUID roomId, RoomChannelListener roomChannelListener) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        Objects.requireNonNull(roomChannelListener, "房间频道监听器不能为空");

        String channelName = RoomMessageChannel.of(roomId);
        ChannelTopic topic = new ChannelTopic(channelName);
        ChannelAdapter adapter = new ChannelAdapter(channelName, roomChannelListener);
        adapters.put(roomChannelListener, adapter);
        // 注册抛异常时也可能已部分生效，保留映射供房间线程在 finally 中移除。
        redisMessageListenerContainer.addMessageListener(adapter, topic);
    }

    /**
     * 先停用回调，再请求容器移除监听器。失败时重试一次，两次都失败则记录日志。
     * 此时容器可能仍保留已停用的适配器，方法返回不保证 Redis 已完成退订。
     *
     * <p>清空引用可以阻止后续回调取得房间对象。已取得引用的回调仍可能执行，因此房间还会检查自身状态。
     *
     * @param roomId 房间 ID
     * @param roomChannelListener 订阅时传入的回调对象
     */
    public void unsubscribe(UUID roomId, RoomChannelListener roomChannelListener) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        Objects.requireNonNull(roomChannelListener, "房间频道监听器不能为空");

        ChannelAdapter adapter = adapters.get(roomChannelListener);
        if (adapter == null) {
            return;
        }
        // 先停用旧回调，避免失败的退订继续持有整个房间和连接集合。
        adapter.roomChannelListener = null;
        adapters.remove(roomChannelListener, adapter);
        ChannelTopic topic = new ChannelTopic(adapter.channelName);
        // 只重试一次，避免 Redis 持续不可用时房间线程一直停留在退订流程中。
        for (int attempt = 1; attempt <= 2; attempt++) {
            try {
                redisMessageListenerContainer.removeMessageListener(adapter, topic);
                return;
            } catch (RuntimeException failure) {
                log.warn("房间 {} 第 {} 次退订失败", roomId, attempt, failure);
            }
        }
    }

    /** 停机时移除客户端级别的断线监听器。每个频道的退订由对应房间线程负责。 */
    @PreDestroy
    public void shutdown() {
        if (abstractRedisClient != null && redisConnectionStateListener != null) {
            abstractRedisClient.removeListener(redisConnectionStateListener);
        }
    }

    /** 将 Spring 容器的 MessageListener / SubscriptionListener 转发给房间订阅回调。 */
    private static final class ChannelAdapter implements MessageListener, SubscriptionListener {
        /** 当前适配器绑定的完整频道名。 */
        private final String channelName;
        /** 退订前清空引用，让之后到达的旧回调失效，同时释放对房间的引用。 */
        private volatile RoomChannelListener roomChannelListener;

        /** 每次注册单独创建适配器，保证退订时能精确指定本次注册的监听器。 */
        private ChannelAdapter(String channelName, RoomChannelListener roomChannelListener) {
            this.channelName = channelName;
            this.roomChannelListener = roomChannelListener;
        }

        /** 只转发目标频道的确认。重复确认和超时由房间根据当前状态判断。 */
        @Override
        public void onChannelSubscribed(byte[] channel, long count) {
            String subscribedChannel = new String(channel, StandardCharsets.UTF_8);
            RoomChannelListener currentRoomChannelListener = roomChannelListener;
            if (currentRoomChannelListener != null && channelName.equals(subscribedChannel)) {
                currentRoomChannelListener.onSubscribed();
            }
        }

        /** 读取一次监听器引用，已停用时直接忽略消息，否则按 UTF-8 解码后转交房间。 */
        @Override
        public void onMessage(Message message, byte[] pattern) {
            RoomChannelListener currentRoomChannelListener = roomChannelListener;
            if (currentRoomChannelListener != null) {
                currentRoomChannelListener.onMessage(new String(message.getBody(), StandardCharsets.UTF_8));
            }
        }
    }
}
