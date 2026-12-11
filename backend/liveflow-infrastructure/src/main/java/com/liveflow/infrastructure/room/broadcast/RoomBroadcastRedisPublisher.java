package com.liveflow.infrastructure.room.broadcast;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * Redis 房间广播发布器。
 *
 * <p>将一批房间消息转换为多条 Redis PUBLISH 命令，
 * 并使用 Pipeline 集中发送。
 *
 * <p>一条房间消息对应一条 PUBLISH 命令。
 * Pipeline 用于减少 Redis 命令的网络往返，
 * 不会把多条消息合并成一条消息。
 *
 * <p>本类只负责发布到 Redis，不负责：
 * <ul>
 *     <li>从 Kafka 消费消息；</li>
 *     <li>确认 Kafka 消费位点；</li>
 *     <li>向 WebSocket 客户端发送消息。</li>
 * </ul>
 */
@Component
@Profile("redis")
public class RoomBroadcastRedisPublisher {

    /**
     * 房间 Redis 频道名称前缀。
     *
     * <p>完整频道名称为：前缀 + 房间 UUID。
     * 必须与房间订阅组件使用的频道名称一致。
     */
    private static final String CHANNEL_PREFIX =
            "liveflow:room:messages:";

    /** 用于执行 Redis Pipeline。 */
    private final StringRedisTemplate redisTemplate;

    /**
     * 创建 Redis 房间广播发布器。
     *
     * @param redisTemplate 字符串 Redis 客户端
     */
    public RoomBroadcastRedisPublisher(
            StringRedisTemplate redisTemplate
    ) {
        this.redisTemplate = Objects.requireNonNull(
                redisTemplate,
                "Redis 客户端不能为空"
        );
    }

    /**
     * 将一批房间消息发布到 Redis。
     *
     * <p>每条消息根据自身的 roomId 选择目标房间频道。
     * 同一批消息可以属于不同房间。
     *
     * <p>所有消息的 PUBLISH 命令放入一个 Pipeline，
     * 方法等待 Pipeline 执行完成并检查命令结果。
     *
     * <p>如果消息列表为空，直接返回，不访问 Redis。
     *
     * <p>Pipeline 不是事务。执行过程中发生故障时，
     * 可能只有部分 PUBLISH 命令已经执行。
     * 此时调用方不能假定整批消息都没有发布。
     *
     * @param messages 待发布的房间消息列表
     * @throws NullPointerException 消息列表或其中的消息为空
     * @throws IllegalStateException Redis 发布结果数量或类型不符合预期
     * @throws org.springframework.dao.DataAccessException Redis 操作失败
     */
    public void publishBatch(
            List<RoomBroadcastMessage> messages
    ) {
        Objects.requireNonNull(
                messages,
                "待广播消息列表不能为空"
        );

        if (messages.isEmpty()) {
            return;
        }

        /*
         * 先检查每一项，避免构建 Pipeline 时才发现空消息。
         */
        for (RoomBroadcastMessage message : messages) {
            Objects.requireNonNull(
                    message,
                    "待广播消息不能为空"
            );
        }

        List<Object> results = redisTemplate.executePipelined(
                (RedisCallback<Object>) connection -> {

                    for (RoomBroadcastMessage message : messages) {
                        byte[] channel = channelOf(message);

                        byte[] payload = message.payload()
                                .getBytes(StandardCharsets.UTF_8);

                        /*
                         * 每条消息向其所属房间频道发布一次。
                         * Pipeline 中的命令结果暂不在循环内读取。
                         */
                        connection.publish(channel, payload);
                    }

                    /*
                     * Pipeline 回调本身返回 null；
                     * 各条 Redis 命令的结果由 executePipelined 返回。
                     */
                    return null;
                }
        );

        checkResults(messages.size(), results);
    }

    /**
     * 根据消息所属房间生成 Redis 频道名称。
     *
     * <p>频道使用 UTF-8 编码，
     * 与房间订阅组件使用的频道名称保持一致。
     *
     * @param message 房间广播消息
     * @return Redis PUBLISH 使用的频道字节数组
     */
    private byte[] channelOf(RoomBroadcastMessage message) {
        String channel =
                CHANNEL_PREFIX + message.roomId();

        return channel.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * 检查 Pipeline 返回的 PUBLISH 命令结果。
     *
     * <p>每条 PUBLISH 命令应返回一个订阅者数量。
     * 结果数量必须与发送的命令数量一致。
     *
     * <p>订阅者数量为 0 也属于正常结果：
     * 这表示当前没有实例订阅该房间频道，
     * 不代表 PUBLISH 命令执行失败。
     *
     * @param expectedCount 本次发送的 PUBLISH 命令数量
     * @param results Pipeline 返回的命令结果
     * @throws IllegalStateException 返回结果数量或类型不符合预期
     */
    private void checkResults(
            int expectedCount,
            List<Object> results
    ) {
        if (results.size() != expectedCount) {
            throw new IllegalStateException(
                    "Redis 房间广播结果数量不匹配"
            );
        }

        for (Object result : results) {
            if (!(result instanceof Long)) {
                throw new IllegalStateException(
                        "Redis 房间广播结果类型无效"
                );
            }
        }
    }
}
