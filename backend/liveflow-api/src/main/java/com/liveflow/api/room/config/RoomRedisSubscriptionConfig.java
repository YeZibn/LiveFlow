package com.liveflow.api.room.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

/** 房间频道复用一个 Redis 监听容器。 */
@Configuration(proxyBeanMethods = false)
@Profile("mysql & redis")
public class RoomRedisSubscriptionConfig {
    @Bean
    RedisMessageListenerContainer roomRedisListenerContainer(RedisConnectionFactory connectionFactory) {
        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(connectionFactory);
        container.setMaxSubscriptionRegistrationWaitingTime(3000);
        return container;
    }
}
