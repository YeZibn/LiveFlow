package com.liveflow.infrastructure.room.kafka;

import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * 房间弹幕广播消费组的 Kafka 监听配置。
 *
 * <p>广播组使用独立的批量监听容器和错误处理策略，
 * 不改变历史消费组的监听与错误处理规则。
 */
@Configuration(proxyBeanMethods = false)
@Profile("redis & kafka")
public class RoomMessageBroadcastKafkaConfiguration {

    /** 记录重试耗尽后被跳过的 Kafka 消息元信息。 */
    private static final Logger LOGGER =
            LoggerFactory.getLogger(
                    RoomMessageBroadcastKafkaConfiguration.class
            );

    /**
     * 创建广播组专用的批量监听容器工厂。
     *
     * <p>容器行为：
     * <ul>
     *     <li>开启批量监听；</li>
     *     <li>由监听方法手动确认位点；</li>
     *     <li>使用同步位点提交；</li>
     *     <li>异常时按照 YAML 配置等待并重试；</li>
     *     <li>重试耗尽后记录消息元信息，并按跳过处理。</li>
     * </ul>
     *
     * <p>Pipeline 不是事务。发布失败后，部分消息可能已经发布；
     * 重试整批可能产生重复消息。重试耗尽后跳过批次，
     * 未成功发布的实时消息不会由广播组继续重试。
     *
     * @param configurer Spring Boot 提供的 Kafka 工厂配置器
     * @param consumerFactory Kafka 消费者工厂
     * @param retryIntervalMillis 失败后的重试间隔，单位毫秒
     * @param maxRetries 首次失败后的最大重试次数
     * @return 广播组专用的批量监听容器工厂
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object>
            roomMessageBroadcastKafkaListenerContainerFactory(
                    ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
                    ConsumerFactory<Object, Object> consumerFactory,
                    @Value("${liveflow.room.message.kafka.broadcast.retry-interval-ms}")
                    long retryIntervalMillis,
                    @Value("${liveflow.room.message.kafka.broadcast.max-retries}")
                    long maxRetries
            ) {

        if (retryIntervalMillis < 0) {
            throw new IllegalArgumentException(
                    "广播组重试间隔不能小于 0"
            );
        }

        if (maxRetries < 0) {
            throw new IllegalArgumentException(
                    "广播组重试次数不能小于 0"
            );
        }

        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        /*
         * 先应用 Spring Boot 已有的 Kafka 基础配置，
         * 再设置广播组专用行为。
         */
        configurer.configure(
                factory,
                consumerFactory
        );

        // 监听方法一次接收一批 Kafka 记录。
        factory.setBatchListener(true);

        /*
         * 正常路径由监听方法在 Redis 发布成功后手动确认。
         * 确认发生在 Kafka 监听线程。
         */
        factory.getContainerProperties().setAckMode(
                ContainerProperties.AckMode.MANUAL_IMMEDIATE
        );

        // 等待 Kafka 返回位点提交结果。
        factory.getContainerProperties().setSyncCommits(true);

        /*
         * 第一个参数是每次重试前的等待时间。
         * 第二个参数是首次失败之后允许重试的次数。
         *
         * 例如 maxRetries = 1：
         * 首次执行失败后，最多再执行一次。
         */
        FixedBackOff backOff = new FixedBackOff(
                retryIntervalMillis,
                maxRetries
        );

        /*
         * 批量监听方法抛出普通异常时，
         * Spring Kafka 会按整批进行重试。
         *
         * 重试耗尽后，恢复器会对批次中的记录执行恢复处理。
         * 这里按约定记录元信息后返回，表示允许跳过。
         */
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                (
                        ConsumerRecord<?, ?> record,
                        Exception failure
                ) -> {
                    LOGGER.error(
                            "广播弹幕重试耗尽后跳过："
                                    + "topic={}, partition={}, offset={}, errorType={}",
                            record.topic(),
                            record.partition(),
                            record.offset(),
                            failure.getClass().getSimpleName()
                    );
                },
                backOff
        );

        /*
         * 广播消费方法抛出的 Exception 按可重试处理。
         * Kafka 消息格式无效的情况由消费方法单独识别并跳过。
         */
        errorHandler.setClassifications(
                Map.of(Exception.class, true),
                true
        );

        /*
         * 恢复器正常处理后，允许监听容器推进已处理记录的位点。
         * 批量失败及位点提交行为需要通过真实 Kafka 测试验证。
         */
        errorHandler.setAckAfterHandle(true);

        factory.setCommonErrorHandler(errorHandler);

        return factory;
    }
}
