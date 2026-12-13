package com.liveflow.api.room.integration;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.core.room.message.producer.RoomMessageProducer;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 连接独立 Kafka，验证发布确认、房间键及 JSON 消息契约。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_KAFKA_INTEGRATION", matches = "true")
class KafkaRoomMessageProducerIntegrationTest {
    /** 验证真实 Kafka 记录使用房间标识作为分区键。 */
    @Test
    void publishesRoomMessageWithRoomKey() throws Exception {
        String bootstrapServers = System.getenv().getOrDefault("LIVEFLOW_KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092");
        String topic = "liveflow-test-" + UUID.randomUUID();
        Map<String, Object> adminProperties = Map.of("bootstrap.servers", bootstrapServers);
        try (Admin admin = Admin.create(adminProperties)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(15, TimeUnit.SECONDS);
            try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class)
                    .profiles("kafka").web(WebApplicationType.NONE)
                    // 命令行参数优先于 profile 配置，确保不会写入已有业务 Topic。
                    .run("--liveflow.room.message.kafka.accepted-topic=" + topic,
                            "--spring.kafka.bootstrap-servers=" + bootstrapServers)) {
                RoomMessageProducer roomMessageProducer = context.getBean(RoomMessageProducer.class);
                UUID roomId = UUID.randomUUID();
                UUID messageId = UUID.randomUUID();
                Instant createdAt = Instant.parse("2026-01-01T00:00:00Z");
                RoomMessage roomMessage = new RoomMessage(messageId, roomId, 19, 42, "大家好", createdAt);
                roomMessageProducer.publish(roomMessage).get(15, TimeUnit.SECONDS);

                Map<String, Object> consumerProperties = Map.of(
                        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                        ConsumerConfig.GROUP_ID_CONFIG, "liveflow-test-" + UUID.randomUUID(),
                        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
                try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProperties)) {
                    consumer.subscribe(List.of(topic));
                    ConsumerRecord<String, String> found = null;
                    long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
                    while (found == null && System.nanoTime() < deadline) {
                        for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                            found = record;
                        }
                    }
                    assertNotNull(found, "应读取到已确认的弹幕");
                    assertEquals(roomId.toString(), found.key());
                    JsonNode json = context.getBean(JsonMapper.class).readTree(found.value());
                    assertEquals(1, json.get("schemaVersion").asInt());
                    assertEquals(messageId.toString(), json.get("messageId").asString());
                    assertEquals(roomId.toString(), json.get("roomId").asString());
                    assertEquals("19", json.get("roomSeq").asString());
                    assertEquals("42", json.get("senderId").asString());
                    assertEquals("大家好", json.get("content").asString());
                    assertEquals(createdAt.toString(), json.get("createdAt").asString());
                }
            } finally {
                // 只删除本次随机创建的测试 Topic，避免影响现有业务主题。
                admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
            }
        }
    }
}
