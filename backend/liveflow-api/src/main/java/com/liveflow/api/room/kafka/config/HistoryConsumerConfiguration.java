package com.liveflow.api.room.kafka.config;

import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/** 历史组专用监听容器；与广播组的批量大小和重试策略相互独立。 */
@Configuration
@Profile("mysql & kafka")
public class HistoryConsumerConfiguration {
    /** 记录故障和定位信息，避免输出凭证及消息正文。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(HistoryConsumerConfiguration.class);

    /**
     * 创建历史组专用工厂：批量消费、手动立即确认和同步位点提交。
     * 监听器报告具体失败记录后，最多重试两次，耗尽后跳过该条并继续处理后续记录。
     * @param configurer Spring Boot 提供的 Kafka 配置器
     * @param consumerFactory 已配置字符串反序列化的消费者工厂
     * @return 历史监听容器工厂
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> roomMessageHistoryKafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer, ConsumerFactory<Object, Object> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> concurrentKafkaListenerContainerFactory = new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(concurrentKafkaListenerContainerFactory, consumerFactory);
        concurrentKafkaListenerContainerFactory.setBatchListener(true);
        concurrentKafkaListenerContainerFactory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        concurrentKafkaListenerContainerFactory.getContainerProperties().setSyncCommits(true);

        // recoverer 返回表示按当前约定跳过；不打印原始消息正文。
        DefaultErrorHandler errorHandler = new DefaultErrorHandler((ConsumerRecord<?, ?> consumerRecord, Exception failure) -> {
            LOGGER.error("历史弹幕处理失败，重试耗尽后跳过：topic={}, partition={}, offset={}, errorType={}",
                    consumerRecord.topic(), consumerRecord.partition(), consumerRecord.offset(),
                    failure.getClass().getSimpleName());
        }, new FixedBackOff(1_000L, 2L));
        // 未处理 Exception 均可重试，避免默认异常分类提前跳过。
        errorHandler.setClassifications(Map.of(Exception.class, true), true);
        // MANUAL_IMMEDIATE 下，重试耗尽且恢复处理正常返回后提交该记录的位点。
        errorHandler.setCommitRecovered(true);
        concurrentKafkaListenerContainerFactory.setCommonErrorHandler(errorHandler);
        return concurrentKafkaListenerContainerFactory;
    }
}
