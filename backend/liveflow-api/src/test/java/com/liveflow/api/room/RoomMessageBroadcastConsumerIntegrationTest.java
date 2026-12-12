package com.liveflow.api.room;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.infrastructure.room.broadcast.RoomBroadcastMessage;
import com.liveflow.infrastructure.room.broadcast.RoomBroadcastRedisPublisher;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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

/** 真实 Kafka、Redis 验证失败批次只重试一次、提交位点并继续消费。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_BROADCAST_KAFKA_TEST", matches = "true")
class RoomMessageBroadcastConsumerIntegrationTest {
    @Test
    void failedBatchRetriesOnceThenCommitsAndProcessesLaterMessage() throws Exception {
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
                            "--liveflow.room.message.kafka.broadcast.retry-interval-ms=100",
                            "--spring.kafka.bootstrap-servers=" + bootstrap)) {
                KafkaTemplate<String, String> kafka = context.getBean(KafkaTemplate.class);
                JsonMapper json = context.getBean(JsonMapper.class);
                AtomicInteger attempts = context.getBean(AtomicInteger.class);
                AtomicBoolean broken = context.getBean(AtomicBoolean.class);
                TopicPartition partition = new TopicPartition(topic, 0);
                KafkaListenerEndpointRegistry registry = context.getBean(KafkaListenerEndpointRegistry.class);
                waitForAssignment(registry, partition);

                RedisMessageListenerContainer listener = new RedisMessageListenerContainer();
                listener.setConnectionFactory(context.getBean(RedisConnectionFactory.class));
                listener.afterPropertiesSet();
                listener.start();
                Receiver receiver = new Receiver();
                try {
                    listener.addMessageListener(receiver, new ChannelTopic("liveflow:room:messages:" + roomId));
                    assertTrue(receiver.subscribed.await(5, TimeUnit.SECONDS));
                    send(kafka, topic, roomId, message(json, roomId, 1, "失败批次"));
                    assertEquals(1, awaitOffset(admin, group, partition, 1));
                    assertEquals(2, attempts.get(), "首次发布加一次重试");
                    broken.set(false);
                    send(kafka, topic, roomId, message(json, roomId, 2, "后续消息"));
                    String received = receiver.payload.get(10, TimeUnit.SECONDS);
                    assertEquals("后续消息", json.readTree(received).get("content").asString());
                    assertEquals(2, awaitOffset(admin, group, partition, 2));
                    assertEquals(2, attempts.get(), "后续正常消息不应增加失败次数");
                } finally {
                    listener.destroy();
                }
            } finally {
                admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
            }
        }
    }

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

    private static String message(JsonMapper json, UUID roomId, long seq, String content) {
        return json.writeValueAsString(Map.of("schemaVersion", 1, "messageId", UUID.randomUUID().toString(),
                "roomId", roomId.toString(), "roomSeq", Long.toString(seq), "senderId", "42",
                "content", content, "createdAt", "2026-01-01T00:00:00Z"));
    }

    private static void send(KafkaTemplate<String, String> kafka, String topic, UUID roomId, String payload) throws Exception {
        kafka.send(new ProducerRecord<>(topic, 0, roomId.toString(), payload)).get(10, TimeUnit.SECONDS);
    }

    private static final class Receiver implements MessageListener, SubscriptionListener {
        final CountDownLatch subscribed = new CountDownLatch(1);
        final java.util.concurrent.CompletableFuture<String> payload = new java.util.concurrent.CompletableFuture<>();
        @Override public void onChannelSubscribed(byte[] channel, long count) { subscribed.countDown(); }
        @Override public void onMessage(Message message, byte[] pattern) {
            payload.complete(new String(message.getBody(), StandardCharsets.UTF_8));
        }
    }

    /** 故障阶段实际连接不可用的 Redis 端口，恢复阶段委托真实 Redis 发布器。 */
    @Configuration(proxyBeanMethods = false)
    @Profile("broadcast-consumer-test")
    static class Overrides {
        @Bean AtomicInteger broadcastAttempts() { return new AtomicInteger(); }
        @Bean AtomicBoolean broadcastBroken() { return new AtomicBoolean(true); }
        @Bean(destroyMethod = "close") BrokenRedis brokenRedis() { return new BrokenRedis(); }
        @Bean @Primary RoomBroadcastRedisPublisher testBroadcastPublisher(
                StringRedisTemplate redis,
                BrokenRedis brokenRedis,
                AtomicInteger broadcastAttempts,
                AtomicBoolean broadcastBroken) {
            RoomBroadcastRedisPublisher failing = new RoomBroadcastRedisPublisher(new StringRedisTemplate(brokenRedis.factory));
            return new RoomBroadcastRedisPublisher(redis) {
                @Override public void publishBatch(List<RoomBroadcastMessage> messages) {
                    if (broadcastBroken.get()) {
                        broadcastAttempts.incrementAndGet();
                        failing.publishBatch(messages);
                        return;
                    }
                    super.publishBatch(messages);
                }
            };
        }
    }

    static final class BrokenRedis implements AutoCloseable {
        final LettuceConnectionFactory factory = new LettuceConnectionFactory("127.0.0.1", 1);
        BrokenRedis() { factory.afterPropertiesSet(); factory.start(); }
        @Override public void close() { factory.destroy(); }
    }
}
