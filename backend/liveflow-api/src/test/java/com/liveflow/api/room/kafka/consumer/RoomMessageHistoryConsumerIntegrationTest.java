package com.liveflow.api.room.kafka.consumer;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.room.history.exception.HistoryStorageException;
import com.liveflow.core.room.history.persistence.RoomMessageHistoryRepository;
import com.liveflow.core.room.message.model.RoomMessage;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

/** 真实 Kafka 和独立 MySQL 验证历史组处理与位点提交。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_HISTORY_CONSUMER_INTEGRATION", matches = "true")
class RoomMessageHistoryConsumerIntegrationTest {
    /** 验证坏消息、重复记录与数据库重试耗尽后的位点推进。 */
    @Test
    void commitsAfterBadDuplicateAndExhaustedDatabaseRetries() throws Exception {
        String bootstrapServers = System.getenv().getOrDefault("LIVEFLOW_KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092");
        String topic = "history-test-" + UUID.randomUUID();
        String group = "history-test-" + UUID.randomUUID();
        UUID roomId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrapServers))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(15, TimeUnit.SECONDS);
            try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class, TestOverrides.class)
                    .profiles("mysql", "kafka", "history-consumer-test").web(WebApplicationType.NONE)
                    .run("--liveflow.room.message.kafka.accepted-topic=" + topic,
                            "--liveflow.room.message.kafka.history-group-id=" + group,
                            "--spring.kafka.listener.auto-startup=false",
                            "--spring.kafka.bootstrap-servers=" + bootstrapServers)) {
                KafkaTemplate<String, String> kafkaTemplate = context.getBean(KafkaTemplate.class);
                JsonMapper jsonMapper = context.getBean(JsonMapper.class);
                JdbcTemplate jdbcTemplate = context.getBean(JdbcTemplate.class);
                AtomicInteger failures = context.getBean(AtomicInteger.class);
                try {
                    // 坏消息、正常消息、两类唯一键重复、持久故障、后续正常消息。
                    send(kafkaTemplate, topic, roomId, "{broken");
                    send(kafkaTemplate, topic, roomId, message(jsonMapper, roomId, messageId, 1, "正常"));
                    send(kafkaTemplate, topic, roomId, message(jsonMapper, roomId, messageId, 1, "正常"));
                    send(kafkaTemplate, topic, roomId, message(jsonMapper, roomId, UUID.randomUUID(), 1, "序号冲突"));
                    send(kafkaTemplate, topic, roomId, message(jsonMapper, roomId, UUID.randomUUID(), 2, "模拟数据库故障"));
                    send(kafkaTemplate, topic, roomId, message(jsonMapper, roomId, UUID.randomUUID(), 3, "后续正常"));
                    // 先写满测试数据，再启动监听器，覆盖同批中坏消息与数据库故障并存的情形。
                    context.getBean(KafkaListenerEndpointRegistry.class).start();
                    TopicPartition partition = new TopicPartition(topic, 0);
                    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                    long committed = -1;
                    while (System.nanoTime() < deadline) {
                        Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets(group)
                                .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
                        OffsetAndMetadata offset = offsets.get(partition);
                        if (offset != null) committed = offset.offset();
                        if (committed >= 6) break;
                        Thread.sleep(100);
                    }
                    assertEquals(6, committed, "所有记录应按约定处理并推进位点");
                    assertEquals(3, failures.get(), "首次调用加两次重试");
                    assertEquals(List.of("正常", "后续正常"), jdbcTemplate.queryForList(
                            "SELECT content FROM room_messages WHERE room_uuid = ? ORDER BY room_seq",
                            String.class, roomId.toString()));
                } finally {
                    jdbcTemplate.update("DELETE FROM room_messages WHERE room_uuid = ?", roomId.toString());
                }
            } finally {
                admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
            }
        }
    }

    /** 构造可追踪的测试弹幕，供批次处理断言使用。 */
    private static String message(JsonMapper jsonMapper, UUID roomId, UUID messageId, long sequence, String content) {
        return jsonMapper.writeValueAsString(Map.of("schemaVersion", 1, "messageId", messageId.toString(),
                "roomId", roomId.toString(), "roomSeq", Long.toString(sequence), "senderId", "42",
                "content", content, "createdAt", "2026-01-01T00:00:00Z"));
    }

    /** 触发测试消息发送，供后续断言检查实际结果。 */
    private static void send(KafkaTemplate<String, String> kafkaTemplate, String topic, UUID roomId, String payload)
            throws Exception {
        kafkaTemplate.send(new ProducerRecord<>(topic, 0, roomId.toString(), payload)).get(10, TimeUnit.SECONDS);
    }

    /** 仅测试故障消息，其余委托真实数据库仓储。 */
    @Configuration(proxyBeanMethods = false)
    @Profile("history-consumer-test")
    static class TestOverrides {
        /** 为测试记录模拟的历史写入失败次数。 */
        @Bean
        AtomicInteger historyFailureCount() { return new AtomicInteger(); }

        /** 在历史写入路径注入可观测故障，验证重试边界。 */
        @Bean
        @Primary
        RoomMessageHistoryRepository historyTestRepository(
                @Qualifier("roomMessageHistoryRepositoryImpl") RoomMessageHistoryRepository roomMessageHistoryRepository,
                AtomicInteger historyFailureCount) {
            return messages -> {
                for (RoomMessage message : messages) {
                    if ("模拟数据库故障".equals(message.content())) {
                        // 仅统计定位到单条后的尝试次数，批量探测次数取决于 poll 边界。
                        if (messages.size() == 1) {
                            historyFailureCount.incrementAndGet();
                        }
                        throw new HistoryStorageException(new DataAccessResourceFailureException("测试数据库异常"));
                    }
                }
                roomMessageHistoryRepository.saveBatch(messages);
            };
        }
    }
}
