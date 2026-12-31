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
     * 频道确认回调不进入该队列，避免被积压的弹幕延迟。
     * 过载时拒绝新任务，避免退回 Redis 网络回调线程阻塞或乱序。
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
        // 订阅确认回调直接执行，仅将弹幕投递给分片分发器。
        redisMessageListenerContainer.setTaskExecutor(Runnable::run);
        // 阻塞式订阅任务使用虚拟线程，避免占用 Redis 网络回调线程。
        redisMessageListenerContainer.setSubscriptionExecutor(Thread::startVirtualThread);
        redisMessageListenerContainer.setMaxSubscriptionRegistrationWaitingTime(5000);
        return redisMessageListenerContainer;
    }
}
