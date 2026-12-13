package com.liveflow.infrastructure.room.subscription.config;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

/** 房间频道复用一个 Redis 监听容器。 */
@Configuration(proxyBeanMethods = false)
@Profile("mysql & redis")
public class RoomRedisSubscriptionConfig {
    /**
     * 单线程按提交顺序分发弹幕。频道确认不进入该队列，以免断线后收到积压的旧确认。
     * 使用有界队列，过载时拒绝新任务，避免在 Redis 网络线程中插队执行。
     */
    @Bean(defaultCandidate = false, destroyMethod = "shutdownNow")
    ThreadPoolExecutor roomMessageDispatcher(
            @Value("${liveflow.room.websocket.dispatch-capacity:4096}") int capacity) {
        return new ThreadPoolExecutor(
                1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(capacity),
                Thread.ofPlatform().name("room-message-dispatch").factory(),
                new ThreadPoolExecutor.AbortPolicy());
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
        // Lettuce 依次交付确认和断线事件。监听器直接更新确认状态，仅将弹幕投递给分发线程。
        redisMessageListenerContainer.setTaskExecutor(Runnable::run);
        // 阻塞式订阅任务不能占用 Lettuce 的网络回调线程。
        redisMessageListenerContainer.setSubscriptionExecutor(Thread::startVirtualThread);
        redisMessageListenerContainer.setMaxSubscriptionRegistrationWaitingTime(5000);
        return redisMessageListenerContainer;
    }
}
