package com.liveflow.infrastructure.room.subscription.redis;

import com.liveflow.core.room.audience.subscription.RoomSubscriber;
import com.liveflow.infrastructure.room.broadcast.redis.channel.RoomMessageChannel;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;

/**
 * 基于 {@link RedisMessageListenerContainer} 的房间频道订阅实现。
 *
 * <p>按 {@code roomId} 维护当前活跃的 {@link ChannelAdapter}，
 * 退订时清空回调并从监听容器中移除对应适配器。
 */
@Component
@Profile("mysql & redis")
public class RedisRoomSubscriber implements RoomSubscriber {

    /** 各房间共享的 Spring Redis 监听容器。 */
    private final RedisMessageListenerContainer listenerContainer;
    /** 按房间分片串行分发弹幕的有界分发器。 */
    private final RoomMessageDispatcher dispatcher;
    /** 严格 JSON 对象读取器（拒绝重复键与尾随内容）。 */
    private final ObjectReader messageReader;
    /** 按房间 ID 记录当前活跃的订阅适配器。 */
    private final Map<UUID, ChannelAdapter> adapters = new ConcurrentHashMap<>();

    /**
     * 创建 Redis 房间订阅器。
     *
     * @param listenerContainer 共享的 Redis 监听容器
     * @param dispatcher        弹幕分发器
     * @param jsonMapper        应用全局 JSON 映射器
     */
    public RedisRoomSubscriber(
            @Qualifier("roomRedisListenerContainer") RedisMessageListenerContainer listenerContainer,
            @Qualifier("roomMessageDispatcher") RoomMessageDispatcher dispatcher,
            JsonMapper jsonMapper) {
        this.listenerContainer = Objects.requireNonNull(listenerContainer, "Redis 监听容器不能为空");
        this.dispatcher = Objects.requireNonNull(dispatcher, "弹幕分发器不能为空");
        Objects.requireNonNull(jsonMapper, "JSON 映射器不能为空");
        // 入口严格校验 JSON 对象，防止重复键或尾随内容影响下游数组帧拼装
        this.messageReader = jsonMapper.readerFor(JsonNode.class)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    }

    /**
     * 为指定房间创建并注册新的频道适配器；若注册失败则清理残留记录。
     *
     * @param roomId       房间 ID
     * @param onSubscribed 频道确认回调
     * @param onMessage    弹幕消息回调
     */
    @Override
    public void subscribe(UUID roomId, Runnable onSubscribed, Consumer<String> onMessage) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        ChannelTopic topic = new ChannelTopic(RoomMessageChannel.of(roomId));
        ChannelAdapter adapter = new ChannelAdapter(
                roomId, topic, listenerContainer, dispatcher, messageReader, onSubscribed, onMessage);

        // 先登记新适配器，若该房间已有旧适配器则先退订旧的
        ChannelAdapter previous = adapters.put(roomId, adapter);
        if (previous != null) {
            previous.unsubscribe();
        }

        // 向容器注册监听器；失败时回滚 Map 记录并清理适配器
        try {
            listenerContainer.addMessageListener(adapter, topic);
        } catch (RuntimeException failure) {
            adapters.remove(roomId, adapter);
            adapter.unsubscribe();
            throw failure;
        }
    }

    /**
     * 退订指定房间频道并移除对应适配器（未订阅或重复退订无副作用）。
     *
     * @param roomId 房间 ID
     */
    @Override
    public void unsubscribe(UUID roomId) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        // 先从索引摘除再退订，避免重复调用
        ChannelAdapter adapter = adapters.remove(roomId);
        if (adapter != null) {
            adapter.unsubscribe();
        }
    }
}
