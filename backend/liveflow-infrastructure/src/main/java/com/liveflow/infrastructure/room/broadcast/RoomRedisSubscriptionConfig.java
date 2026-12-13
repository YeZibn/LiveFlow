package com.liveflow.infrastructure.room.broadcast;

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
     * 容器注册监听器最多等待 5000 毫秒。房间能否放行观众仍由 Redis 的频道确认回调决定。
     *
     * @param connectionFactory Spring 提供的 Redis 连接工厂
     * @return 在应用生命周期内由各房间共用的频道监听容器
     */
    @Bean
    RedisMessageListenerContainer roomRedisListenerContainer(RedisConnectionFactory connectionFactory) {
        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(connectionFactory);
        container.setMaxSubscriptionRegistrationWaitingTime(5000);
        return container;
    }
}
