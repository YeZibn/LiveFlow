package com.liveflow.infrastructure.room.subscription.config;

import com.liveflow.infrastructure.room.subscription.redis.ShardedRoomMessageDispatcher;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

/** 房间频道复用一个 Redis 监听容器，并按房间 ID 分片串行分发弹幕。 */
@Configuration(proxyBeanMethods = false)
@Profile("mysql & redis")
public class RoomRedisSubscriptionConfig {
    /**
     * 按 roomId 哈希分片的弹幕分发器：默认 8 分片，每分片 4096 有界队列。
     * 频道确认与断线事件不进入该队列，以免断线后收到积压的旧确认。
     * 过载时拒绝新任务，避免退回 Lettuce 网络线程插队执行。
     */
    @Bean(destroyMethod = "shutdownNow")
    ShardedRoomMessageDispatcher roomMessageDispatcher(
            @Value("${liveflow.room.websocket.dispatch-shards:8}") int shardCount,
            @Value("${liveflow.room.websocket.dispatch-capacity:4096}") int capacityPerShard) {
        return new ShardedRoomMessageDispatcher(shardCount, capacityPerShard);
    }

    /**
     * 容器注册监听器最多等待 5000 毫秒。房间能否放行观众仍由 Redis 的频道确认回调决定。
     *
     * @param redisConnectionFactory Spring 提供的 Redis 连接工厂
     * @return 在应用生命周期内由各房间共用的频道监听容器
     */
    @Bean
    RedisMessageListenerContainer roomRedisListenerContainer(
            RedisConnectionFactory redisConnectionFactory) {
        RedisMessageListenerContainer redisMessageListenerContainer = new RedisMessageListenerContainer();
        redisMessageListenerContainer.setConnectionFactory(redisConnectionFactory);
        // Lettuce 依次交付确认和断线事件。监听器直接更新确认状态，仅将弹幕投递给分片分发器。
        redisMessageListenerContainer.setTaskExecutor(Runnable::run);
        // 阻塞式订阅任务不能占用 Lettuce 的网络回调线程。
        redisMessageListenerContainer.setSubscriptionExecutor(Thread::startVirtualThread);
        redisMessageListenerContainer.setMaxSubscriptionRegistrationWaitingTime(5000);
        return redisMessageListenerContainer;
    }
}
