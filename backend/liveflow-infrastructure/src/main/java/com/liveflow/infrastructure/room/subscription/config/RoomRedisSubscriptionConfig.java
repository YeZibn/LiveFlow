package com.liveflow.infrastructure.room.subscription.config;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Qualifier;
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
     * 单线程按提交顺序分发频道确认和房间消息。回调只更新状态或入队，不执行网络发送。
     * 使用有界队列，过载时拒绝新任务，避免在 Redis 网络线程中插队执行。
     * 若确认也被拒绝，房间会按确认超时处理，不能提前放行连接。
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
     * @param dispatcher 本实例的串行消息分发线程，随容器一起销毁
     * @return 在应用生命周期内由各房间共用的频道监听容器
     */
    @Bean
    RedisMessageListenerContainer roomRedisListenerContainer(
            RedisConnectionFactory redisConnectionFactory,
            @Qualifier("roomMessageDispatcher") ThreadPoolExecutor dispatcher) {
        RedisMessageListenerContainer redisMessageListenerContainer = new RedisMessageListenerContainer();
        redisMessageListenerContainer.setConnectionFactory(redisConnectionFactory);
        redisMessageListenerContainer.setTaskExecutor(dispatcher);
        redisMessageListenerContainer.setMaxSubscriptionRegistrationWaitingTime(5000);
        return redisMessageListenerContainer;
    }
}
