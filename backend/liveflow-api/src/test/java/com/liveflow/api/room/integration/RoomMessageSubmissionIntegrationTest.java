package com.liveflow.api.room.integration;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.api.room.websocket.RoomSocketProbe;
import com.liveflow.core.auth.session.service.SessionService;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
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
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 使用独立测试库、Redis 和 Kafka 验证同一条 HTTP 弹幕经 Kafka 分别到达 MySQL 和 WebSocket。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_SUBMISSION_INTEGRATION", matches = "true")
class RoomMessageSubmissionIntegrationTest {
    /** 从认证提交追踪同一条弹幕的实时推送和历史落库，并检查发送冷却。 */
    @Test
    void submitsAuthenticatedMessageAndEnforcesCooldown() throws Exception {
        String bootstrapServers = System.getenv().getOrDefault("LIVEFLOW_KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092");
        String topic = "liveflow-submit-test-" + UUID.randomUUID();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrapServers))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(15, TimeUnit.SECONDS);
            try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class)
                    .profiles("mysql", "redis", "kafka").web(WebApplicationType.SERVLET)
                    .run("--server.port=0",
                            "--liveflow.room.message.kafka.history-group-id=" + topic + "-history",
                            "--liveflow.room.message.kafka.broadcast.group-id=" + topic + "-broadcast",
                            "--liveflow.room.message.kafka.accepted-topic=" + topic,
                            "--spring.kafka.bootstrap-servers=" + bootstrapServers)) {
                JdbcTemplate jdbcTemplate = context.getBean(JdbcTemplate.class);
                String username = "submit_" + UUID.randomUUID().toString().substring(0, 8);
                jdbcTemplate.update("INSERT INTO users(username, password_hash, created_at, updated_at) "
                        + "VALUES (?, 'test-hash', UTC_TIMESTAMP(3), UTC_TIMESTAMP(3))", username);
                long userId = jdbcTemplate.queryForObject("SELECT id FROM users WHERE username = ?", Long.class, username);
                com.liveflow.core.room.model.Room room = context.getBean(
                        com.liveflow.core.room.service.RoomService.class).create(userId, "测试房间");
                WebSocket socket = null;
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
                    JsonMapper jsonMapper = context.getBean(JsonMapper.class);
                    // 广播组从最新位点开始。等它拿到分区，再通过真实 Ticket 建立观众连接。
                    awaitBroadcastAssignment(context, topic);
                    HttpRequest ticketRequest = HttpRequest.newBuilder(request, (name, value) -> true)
                            .uri(uri.resolve("ticket")).POST(HttpRequest.BodyPublishers.noBody()).build();
                    HttpResponse<String> ticketResponse = client.send(ticketRequest, HttpResponse.BodyHandlers.ofString());
                    assertEquals(200, ticketResponse.statusCode());
                    String ticket = jsonMapper.readTree(ticketResponse.body()).get("ticket").asString();
                    RoomSocketProbe viewer = new RoomSocketProbe();
                    socket = client.newWebSocketBuilder()
                            .buildAsync(URI.create("ws://127.0.0.1:" + port + "/ws/rooms"), viewer)
                            .get(5, TimeUnit.SECONDS);
                    socket.sendText(jsonMapper.writeValueAsString(Map.of("type", "auth", "ticket", ticket)), true).join();
                    JsonNode authenticated = jsonMapper.readTree(viewer.text.poll(5, TimeUnit.SECONDS));
                    assertEquals("authenticated", authenticated.get("type").asString());
                    assertEquals(roomUuid, authenticated.get("roomId").asString());

                    HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
                    assertEquals(202, response.statusCode(), response.body());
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

                        // 不直接向 Redis 注入数据，客户端必须收到生产者发出的完整 Kafka 事件。
                        String text = viewer.text.poll(10, TimeUnit.SECONDS);
                        assertNotNull(text, "未收到广播消费组转发的弹幕");
                        JsonNode frame = jsonMapper.readTree(text);
                        assertEquals("messages", frame.get("type").asString());
                        assertEquals(1, frame.get("messages").size());
                        assertEquals(event, frame.get("messages").get(0));
                        awaitHistory(jdbcTemplate, roomUuid, body.get("messageId").asString());
                    }
                    socket.sendClose(WebSocket.NORMAL_CLOSURE, "done").join();
                    viewer.closed.get(5, TimeUnit.SECONDS);
                } finally {
                    if (socket != null) {
                        socket.abort();
                    }
                    jdbcTemplate.update("DELETE FROM room_messages WHERE room_uuid = ?", room.roomId().toString());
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

    /** 只检查本次创建的广播组，历史组已分配不能说明广播组也已就绪。 */
    private static void awaitBroadcastAssignment(ConfigurableApplicationContext context, String topic)
            throws InterruptedException {
        KafkaListenerEndpointRegistry registry = context.getBean(KafkaListenerEndpointRegistry.class);
        TopicPartition partition = new TopicPartition(topic, 0);
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            for (MessageListenerContainer container : registry.getListenerContainers()) {
                if ((topic + "-broadcast").equals(container.getGroupId())) {
                    var assigned = container.getAssignedPartitions();
                    if (assigned != null && assigned.contains(partition)) {
                        return;
                    }
                }
            }
            Thread.sleep(50);
        }
        fail("广播消费组尚未分配测试分区");
    }

    /** 两组独立消费，先收到弹幕时历史写入可能还未提交。 */
    private static void awaitHistory(JdbcTemplate jdbcTemplate, String roomId, String messageId) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            List<String> contents = jdbcTemplate.queryForList(
                    "SELECT content FROM room_messages WHERE room_uuid = ? AND message_id = ? AND room_seq = 1",
                    String.class, roomId, messageId);
            if (!contents.isEmpty()) {
                assertEquals(List.of("集成测试"), contents);
                return;
            }
            Thread.sleep(50);
        }
        fail("历史消费组未写入本次发送的弹幕");
    }
}
