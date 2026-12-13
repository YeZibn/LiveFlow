package com.liveflow.api.room.kafka.consumer;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.room.broadcast.exception.RoomBroadcastException;
import com.liveflow.core.room.broadcast.publisher.RoomBroadcastPublisher;
import com.liveflow.infrastructure.room.broadcast.redis.publisher.RedisRoomBroadcastPublisher;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.SubscriptionListener;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import tools.jackson.databind.json.JsonMapper;

/** 真实 Kafka、Redis 验证发布前提交位点、发布失败不重试并继续消费。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_BROADCAST_KAFKA_TEST", matches = "true")
class RoomMessageBroadcastConsumerIntegrationTest {
    /** 利用真实位点验证先提交再发布，失败批次不重试且后续仍可消费。 */
    @Test
    void commitsBeforePublishingAndSkipsFailedBroadcastWithoutRetry() throws Exception {
        String bootstrap = System.getenv().getOrDefault("LIVEFLOW_KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092");
        String topic = "broadcast-test-" + UUID.randomUUID();
        String group = "broadcast-test-" + UUID.randomUUID();
        UUID roomId = UUID.randomUUID();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(15, TimeUnit.SECONDS);
            try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class, Overrides.class)
                    .profiles("redis", "kafka", "broadcast-consumer-test").web(WebApplicationType.NONE)
                    .run("--liveflow.room.message.kafka.accepted-topic=" + topic,
                            "--liveflow.room.message.kafka.broadcast.group-id=" + group,
                            "--spring.kafka.bootstrap-servers=" + bootstrap)) {
                KafkaTemplate<String, String> kafkaTemplate = context.getBean(KafkaTemplate.class);
                JsonMapper jsonMapper = context.getBean(JsonMapper.class);
                PublishProbe probe = context.getBean(PublishProbe.class);
                TopicPartition partition = new TopicPartition(topic, 0);
                KafkaListenerEndpointRegistry registry = context.getBean(KafkaListenerEndpointRegistry.class);
                waitForAssignment(registry, partition);

                RedisMessageListenerContainer redisMessageListenerContainer = new RedisMessageListenerContainer();
                redisMessageListenerContainer.setConnectionFactory(context.getBean(RedisConnectionFactory.class));
                redisMessageListenerContainer.afterPropertiesSet();
                redisMessageListenerContainer.start();
                Receiver receiver = new Receiver();
                try {
                    redisMessageListenerContainer.addMessageListener(receiver, new ChannelTopic("liveflow:room:messages:" + roomId));
                    assertTrue(receiver.subscribed.await(5, TimeUnit.SECONDS));
                    send(kafkaTemplate, topic, roomId, message(jsonMapper, roomId, 1, "失败批次"));
                    // 发布线程停在第一次 Pipeline 调用之前。此时独立查询 Broker，排除事后提交。
                    assertTrue(probe.entered.await(10, TimeUnit.SECONDS));
                    OffsetAndMetadata committed = admin.listConsumerGroupOffsets(group)
                            .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS).get(partition);
                    assertNotNull(committed);
                    assertEquals(1, committed.offset());
                    probe.proceed.countDown();
                    assertTrue(probe.failed.await(10, TimeUnit.SECONDS), "首次 Redis 发布必须实际失败");
                    send(kafkaTemplate, topic, roomId, message(jsonMapper, roomId, 2, "后续消息"));
                    String received = receiver.payload.get(10, TimeUnit.SECONDS);
                    assertEquals("后续消息", jsonMapper.readTree(received).get("content").asString());
                    assertEquals(2, awaitOffset(admin, group, partition, 2));
                    assertEquals(2, probe.attempts.get(), "失败和正常批次各发布一次");
                } finally {
                    probe.proceed.countDown();
                    redisMessageListenerContainer.destroy();
                }
            } finally {
                admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
            }
        }
    }

    /** 等待消费者获得分区，再发送需要被观察的消息。 */
    private static void waitForAssignment(KafkaListenerEndpointRegistry registry, TopicPartition partition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            for (MessageListenerContainer container : registry.getListenerContainers()) {
                Collection<TopicPartition> assigned = container.getAssignedPartitions();
                if (assigned != null && assigned.contains(partition)) return;
            }
            Thread.sleep(50);
        }
        fail("广播消费组未分配目标分区");
    }

    /** 等待消费组提交目标进度，避免将拉取位置误认为已提交位置。 */
    private static long awaitOffset(Admin admin, String group, TopicPartition partition, long expected) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        long committed = -1;
        while (System.nanoTime() < deadline) {
            OffsetAndMetadata offset = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(5, TimeUnit.SECONDS).get(partition);
            if (offset != null) committed = offset.offset();
            if (committed >= expected) return committed;
            Thread.sleep(50);
        }
        return committed;
    }

    /** 构造可追踪的测试弹幕，供批次处理断言使用。 */
    private static String message(JsonMapper jsonMapper, UUID roomId, long seq, String content) {
        return jsonMapper.writeValueAsString(Map.of("schemaVersion", 1, "messageId", UUID.randomUUID().toString(),
                "roomId", roomId.toString(), "roomSeq", Long.toString(seq), "senderId", "42",
                "content", content, "createdAt", "2026-01-01T00:00:00Z"));
    }

    /** 触发测试消息发送，供后续断言检查实际结果。 */
    private static void send(KafkaTemplate<String, String> kafkaTemplate, String topic, UUID roomId, String payload) throws Exception {
        kafkaTemplate.send(new ProducerRecord<>(topic, 0, roomId.toString(), payload)).get(10, TimeUnit.SECONDS);
    }

    /** 在订阅确认之后收集频道消息，供测试线程断言。 */
    private static final class Receiver implements MessageListener, SubscriptionListener {
        /** 频道确认后允许测试线程发送消息。 */
        final CountDownLatch subscribed = new CountDownLatch(1);
        /** 记录频道实际收到的消息载荷。 */
        final java.util.concurrent.CompletableFuture<String> payload = new java.util.concurrent.CompletableFuture<>();
        /** 释放订阅确认信号，避免在监听器就绪前发布测试消息。 */
        @Override public void onChannelSubscribed(byte[] channel, long count) { subscribed.countDown(); }
        /** 记录真实频道消息，供发布结果断言。 */
        @Override public void onMessage(Message message, byte[] pattern) {
            payload.complete(new String(message.getBody(), StandardCharsets.UTF_8));
        }
    }

    /** 在发布入口和实际 Redis 故障处设置观察点，不依赖固定睡眠判断提交先后。 */
    static class PublishProbe {
        /** 累计发布尝试次数，用于排除重复执行。 */
        final AtomicInteger attempts = new AtomicInteger();
        /** 协调消费线程和断言线程的执行顺序。 */
        final CountDownLatch entered = new CountDownLatch(1);
        /** 协调消费线程和断言线程的执行顺序。 */
        final CountDownLatch proceed = new CountDownLatch(1);
        /** 标记故障分支已执行。 */
        final CountDownLatch failed = new CountDownLatch(1);
    }

    /** 故障阶段实际连接不可用的 Redis 端口，恢复阶段委托真实 Redis 发布器。 */
    @Configuration(proxyBeanMethods = false)
    @Profile("broadcast-consumer-test")
    static class Overrides {
        /** 通过探针观察发布执行时机和调用次数。 */
        @Bean PublishProbe publishProbe() { return new PublishProbe(); }
        /** 构造故障 Redis 环境以触发发布失败。 */
        @Bean(destroyMethod = "close") BrokenRedis brokenRedis() { return new BrokenRedis(); }
        /** 提供可观察发布行为的测试实现。 */
        @Bean @Primary RoomBroadcastPublisher testBroadcastPublisher(
                StringRedisTemplate stringRedisTemplate,
                BrokenRedis brokenRedis,
                PublishProbe probe) {
            RedisRoomBroadcastPublisher failingRedisRoomBroadcastPublisher = new RedisRoomBroadcastPublisher(new StringRedisTemplate(brokenRedis.lettuceConnectionFactory));
            RedisRoomBroadcastPublisher healthyRedisRoomBroadcastPublisher = new RedisRoomBroadcastPublisher(stringRedisTemplate);
            return messages -> {
                // 从第二次调用起连接正常 Redis。若错误地重试，订阅者将先收到“失败批次”。
                if (probe.attempts.incrementAndGet() > 1) {
                    healthyRedisRoomBroadcastPublisher.publishBatch(messages);
                    return;
                }
                probe.entered.countDown();
                try {
                    if (!probe.proceed.await(15, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("等待位点检查超时");
                    }
                    failingRedisRoomBroadcastPublisher.publishBatch(messages);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                } catch (RoomBroadcastException failure) {
                    probe.failed.countDown();
                    throw failure;
                }
            };
        }
    }

    /** 用不可达的 Redis 连接观察真实发布失败路径。 */
    static final class BrokenRedis implements AutoCloseable {
        /** 故障场景使用的连接工厂。 */
        final LettuceConnectionFactory lettuceConnectionFactory = new LettuceConnectionFactory("127.0.0.1", 1);
        /** 启动指向不可用端口的连接工厂，让发布操作触发真实连接错误。 */
        BrokenRedis() { lettuceConnectionFactory.afterPropertiesSet(); lettuceConnectionFactory.start(); }
        /** 释放故障注入使用的连接资源。 */
        @Override public void close() { lettuceConnectionFactory.destroy(); }
    }
}
