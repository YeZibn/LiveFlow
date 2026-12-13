package com.liveflow.api.room.kafka.config;

import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.CommonLoggingErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;

/**
 * 房间弹幕广播消费组的 Kafka 监听配置。
 *
 * <p>广播组使用独立的批量监听容器和错误处理策略，
 * 不改变历史消费组的监听与错误处理规则。
 */
@Configuration(proxyBeanMethods = false)
@Profile("redis & kafka")
public class BroadcastConsumerConfiguration {

    /**
     * 创建实时广播专用的监听容器，历史消费组仍使用自己的提交与重试策略。
     *
     * <p>关闭自动提交后，由监听方法直接同步提交本批分区位点。
     * MANUAL 禁止容器在监听方法返回时再按批次自动提交。
     * 提交异常交给只记录错误的处理器，不重新执行本批监听方法。
     *
     * @param configurer 应用统一的 Kafka 客户端配置
     * @param consumerFactory 用于创建消费者的工厂
     * @return 每次向监听器交付一次 poll 结果的批量监听容器工厂
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object>
            roomMessageBroadcastKafkaListenerContainerFactory(
                    ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
                    ConsumerFactory<Object, Object> consumerFactory
            ) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> concurrentKafkaListenerContainerFactory =
                new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(concurrentKafkaListenerContainerFactory, consumerFactory);
        concurrentKafkaListenerContainerFactory.setBatchListener(true);
        concurrentKafkaListenerContainerFactory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        concurrentKafkaListenerContainerFactory.setCommonErrorHandler(new CommonLoggingErrorHandler());
        return concurrentKafkaListenerContainerFactory;
    }
}
