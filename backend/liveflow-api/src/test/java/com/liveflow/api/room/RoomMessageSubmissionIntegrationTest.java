package com.liveflow.api.room;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.auth.session.service.SessionService;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 使用独立测试库、Redis 和 Kafka 验证真实 HTTP 至 Kafka 的提交链路。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_SUBMISSION_INTEGRATION", matches = "true")
class RoomMessageSubmissionIntegrationTest {
    @Test
    void submitsAuthenticatedMessageAndEnforcesCooldown() throws Exception {
        String bootstrapServers = System.getenv().getOrDefault("LIVEFLOW_KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092");
        String topic = "liveflow-submit-test-" + UUID.randomUUID();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrapServers))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(15, TimeUnit.SECONDS);
            try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class)
                    .profiles("mysql", "redis", "kafka").web(WebApplicationType.SERVLET)
                    .run("--server.port=0", "--liveflow.room.message.kafka.accepted-topic=" + topic,
                            "--spring.kafka.bootstrap-servers=" + bootstrapServers)) {
                JdbcTemplate jdbcTemplate = context.getBean(JdbcTemplate.class);
                String username = "submit_" + UUID.randomUUID().toString().substring(0, 8);
                jdbcTemplate.update("INSERT INTO users(username, password_hash, created_at, updated_at) "
                        + "VALUES (?, 'test-hash', UTC_TIMESTAMP(3), UTC_TIMESTAMP(3))", username);
                long userId = jdbcTemplate.queryForObject("SELECT id FROM users WHERE username = ?", Long.class, username);
                com.liveflow.core.room.model.Room room = context.getBean(
                        com.liveflow.core.room.service.RoomService.class).create(userId, "测试房间");
                try {
                    String roomUuid = jdbcTemplate.queryForObject("SELECT room_uuid FROM rooms WHERE owner_user_id = ?",
                            String.class, userId);
                    UUID roomId = UUID.fromString(roomUuid);
                    SessionService.IssuedSession session = context.getBean(SessionService.class).issue(userId);
                    int port = ((WebServerApplicationContext) context).getWebServer().getPort();
                    URI uri = URI.create("http://127.0.0.1:" + port + "/api/v1/rooms/" + roomId + "/messages");
                    HttpRequest request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(15))
                            .header("Content-Type", "application/json")
                            .header("Cookie", "__Host-lf_session=" + session.credential().value())
                            .header("X-Session-Id", session.session().sessionId().toString())
                            .header("X-CSRF-TOKEN", session.session().csrfToken())
                            .POST(HttpRequest.BodyPublishers.ofString("{\"content\":\"  集成测试  \"}"))
                            .build();
                    HttpClient client = HttpClient.newHttpClient();
                    HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
                    assertEquals(202, response.statusCode(), response.body());
                    JsonMapper jsonMapper = context.getBean(JsonMapper.class);
                    JsonNode body = jsonMapper.readTree(response.body());
                    assertEquals("accepted", body.get("status").asString());
                    assertEquals("1", body.get("roomSeq").asString());
                    HttpResponse<String> retry = client.send(request, HttpResponse.BodyHandlers.ofString());
                    assertEquals(429, retry.statusCode(), retry.body());

                    Map<String, Object> consumerProperties = Map.of(
                            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
                    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProperties)) {
                        TopicPartition partition = new TopicPartition(topic, 0);
                        consumer.assign(List.of(partition));
                        consumer.seekToBeginning(List.of(partition));
                        ConsumerRecord<String, String> record = null;
                        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                        while (record == null && System.nanoTime() < deadline) {
                            for (ConsumerRecord<String, String> item : consumer.poll(Duration.ofMillis(500))) record = item;
                        }
                        assertNotNull(record);
                        assertEquals(roomUuid, record.key());
                        JsonNode event = jsonMapper.readTree(record.value());
                        assertEquals(body.get("messageId").asString(), event.get("messageId").asString());
                        assertEquals("1", event.get("roomSeq").asString());
                        assertEquals(Long.toString(userId), event.get("senderId").asString());
                        assertEquals("集成测试", event.get("content").asString());
                    }
                } finally {
                    // 只清理本次随机账号及房间对应的数据，不碰其他测试或业务数据。
                    StringRedisTemplate stringRedisTemplate = context.getBean(StringRedisTemplate.class);
                    stringRedisTemplate.delete(List.of("liveflow:auth:session:v3:" + userId,
                            "liveflow:room:message:cooldown:" + userId,
                            "liveflow:room:message:sequence:" + room.roomId()));
                    jdbcTemplate.update("DELETE FROM rooms WHERE owner_user_id = ?", userId);
                    jdbcTemplate.update("DELETE FROM users WHERE id = ?", userId);
                }
            } finally {
                admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
            }
        }
    }
}
