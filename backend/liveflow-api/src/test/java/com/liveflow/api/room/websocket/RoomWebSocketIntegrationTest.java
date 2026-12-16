package com.liveflow.api.room.websocket;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.service.AccountService;
import com.liveflow.core.auth.session.service.SessionService;
import com.liveflow.core.room.audience.service.RoomAudienceService;
import com.liveflow.core.room.connection.model.WebSocketConnection;
import com.liveflow.core.room.model.Room;
import com.liveflow.core.room.service.RoomService;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 使用真实 HTTP、WebSocket、MySQL 和 Redis 验证 Ticket 与订阅链路。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_WS_INTEGRATION", matches = "true")
class RoomWebSocketIntegrationTest {
    /** 从 HTTP 签票进入真实连接，验证超时、拒绝重放、按序收帧及离房退订。 */
    @Test
    void ticketAuthenticationSubscribesAndLastDisconnectUnsubscribes() throws Exception {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class)
                .profiles("mysql", "redis")
                .properties("server.port=0")
                .run("--liveflow.room.websocket.ping-interval-ms=200",
                        "--liveflow.room.websocket.pong-timeout-ms=1500")) {
            AccountService accountService = context.getBean(AccountService.class);
            SessionService sessionService = context.getBean(SessionService.class);
            RoomService roomService = context.getBean(RoomService.class);
            RoomAudienceService roomAudienceService = context.getBean(RoomAudienceService.class);
            RedisConnectionFactory redisConnectionFactory = context.getBean(RedisConnectionFactory.class);
            JdbcTemplate jdbcTemplate = context.getBean(JdbcTemplate.class);
            JsonMapper jsonMapper = context.getBean(JsonMapper.class);
            int port = ((WebServerApplicationContext) context).getWebServer().getPort();
            String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
            UserAccount user = accountService.create("ws_" + suffix, "Example42!");
            SessionService.IssuedSession login = sessionService.issue(user.id());
            try {
                Room room = roomService.create(user.id(), "测试房间");
                HttpClient client = HttpClient.newHttpClient();
                HttpRequest issueRequest = HttpRequest.newBuilder(
                                URI.create("http://127.0.0.1:" + port + "/api/v1/rooms/" + room.roomId() + "/ticket"))
                        .header("Cookie", "__Host-lf_session=" + login.credential().value())
                        .header("X-Session-Id", login.session().sessionId().toString())
                        .header("X-CSRF-TOKEN", login.session().csrfToken())
                        .POST(HttpRequest.BodyPublishers.noBody()).build();
                HttpResponse<String> issueResponse = client.send(issueRequest, HttpResponse.BodyHandlers.ofString());
                assertEquals(200, issueResponse.statusCode());
                assertEquals(java.util.List.of("no-store"), issueResponse.headers().allValues("Cache-Control"));
                JsonNode body = jsonMapper.readTree(issueResponse.body());
                String ticket = body.get("ticket").asString();
                assertEquals(30, body.get("expiresInSeconds").asInt());

                URI uri = URI.create("ws://127.0.0.1:" + port + "/ws/rooms");
                // 握手后始终不提交首帧，等待服务端触发 5 秒认证超时。
                RoomSocketProbe idle = new RoomSocketProbe();
                long started = System.nanoTime();
                WebSocket idleSocket = client.newWebSocketBuilder().buildAsync(uri, idle).get(5, TimeUnit.SECONDS);
                try {
                    assertEquals(1008, idle.closed.get(8, TimeUnit.SECONDS));
                    assertTrue(System.nanoTime() - started >= Duration.ofSeconds(5).toNanos());
                    assertTrue(idle.text.isEmpty());
                    assertTrue(roomAudienceService.isEmpty(room.roomId()));
                } finally {
                    idleSocket.abort();
                }

                // 非法首帧不能消费有效 Ticket。随后使用同一 Ticket 正常认证。
                RoomSocketProbe malformed = new RoomSocketProbe();
                WebSocket invalidSocket = client.newWebSocketBuilder()
                        .buildAsync(uri, malformed).get(5, TimeUnit.SECONDS);
                invalidSocket.sendText("{\"type\":\"auth\",\"ticket\":\"" + ticket
                        + "\",\"roomId\":\"" + room.roomId() + "\"}", true).join();
                assertEquals(1008, malformed.closed.get(5, TimeUnit.SECONDS));
                assertTrue(roomAudienceService.isEmpty(room.roomId()));

                RoomSocketProbe first = new RoomSocketProbe();
                WebSocket socket = client.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(5))
                        .buildAsync(uri, first).get(5, TimeUnit.SECONDS);
                socket.sendText("{\"type\":\"auth\",\"ticket\":\"" + ticket + "\"}", true).join();
                JsonNode authenticated = jsonMapper.readTree(first.text.poll(5, TimeUnit.SECONDS));
                assertEquals("authenticated", authenticated.get("type").asString());
                assertEquals(room.roomId().toString(), authenticated.get("roomId").asString());
                assertEquals(1, roomAudienceService.getConnectionCount(room.roomId()));
                WebSocketConnection connectionState = roomAudienceService.snapshot(room.roomId()).getFirst();
                long readyDeadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
                while (!connectionState.isReady() && System.nanoTime() < readyDeadline) Thread.sleep(10);
                assertTrue(connectionState.isReady());
                assertEquals(user.id(), connectionState.userId());
                assertEquals(login.session().sessionId(), connectionState.sessionId());
                assertEquals(room.roomId(), connectionState.roomId());

                // JDK 客户端会自动回复协议层 Ping。保持房间空闲超过一个超时窗口，
                // 验证真实 Pong 已经通过 Handler 刷新连接，随后仍能正常接收弹幕。
                long initialPongNanos = connectionState.lastPongNanos();
                Thread.sleep(1800);
                assertTrue(connectionState.lastPongNanos() > initialPongNanos);
                assertTrue(connectionState.isReady());
                assertFalse(first.closed.isDone());
                byte[] channel = ("liveflow:room:messages:" + room.roomId()).getBytes(StandardCharsets.UTF_8);
                try (RedisConnection connection = redisConnectionFactory.getConnection()) {
                    String message = "{\"messageId\":\"test\",\"content\":\"测试弹幕\"}";
                    assertEquals(1L, connection.publish(channel, message.getBytes(StandardCharsets.UTF_8)));
                    JsonNode frame = jsonMapper.readTree(first.text.poll(5, TimeUnit.SECONDS));
                    assertEquals("messages", frame.get("type").asString());
                    assertEquals(1, frame.get("messages").size());
                    assertEquals(jsonMapper.readTree(message), frame.get("messages").get(0));
                    // 使用生产监听容器连续推送多批弹幕，验证跨帧顺序及单帧上限。
                    for (int sequence = 0; sequence < 90; sequence++) {
                        byte[] payload = jsonMapper.writeValueAsBytes(java.util.Map.of("sequence", sequence));
                        assertEquals(1L, connection.publish(channel, payload));
                    }
                    int expected = 0;
                    while (expected < 90) {
                        String text = first.text.poll(5, TimeUnit.SECONDS);
                        assertNotNull(text, "未收到第 " + expected + " 条弹幕");
                        JsonNode messages = jsonMapper.readTree(text).get("messages");
                        assertTrue(messages.size() > 0 && messages.size() <= 30);
                        for (JsonNode item : messages) {
                            assertEquals(expected++, item.get("sequence").asInt());
                        }
                    }
                    assertEquals(90, expected);
                    socket.sendClose(WebSocket.NORMAL_CLOSURE, "done").join();
                    first.closed.get(5, TimeUnit.SECONDS);
                    long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
                    long subscribers;
                    do {
                        subscribers = connection.publish(channel, new byte[0]);
                        if (subscribers != 0 || !roomAudienceService.isEmpty(room.roomId())) Thread.sleep(10);
                    } while ((subscribers != 0 || !roomAudienceService.isEmpty(room.roomId()))
                            && System.nanoTime() < deadline);
                    assertEquals(0L, subscribers);
                    assertTrue(roomAudienceService.isEmpty(room.roomId()));
                    assertTrue(connectionState.isClosed());
                    assertTrue(connectionState.messageSnapshot().isEmpty());
                    assertFalse(connectionState.offerMessage("late"));
                }

                RoomSocketProbe replay = new RoomSocketProbe();
                WebSocket replaySocket = client.newWebSocketBuilder().buildAsync(uri, replay).get(5, TimeUnit.SECONDS);
                replaySocket.sendText("{\"type\":\"auth\",\"ticket\":\"" + ticket + "\"}", true).join();
                assertEquals(1008, replay.closed.get(5, TimeUnit.SECONDS));
            } finally {
                sessionService.logout(login.credential().value());
                jdbcTemplate.update("DELETE FROM rooms WHERE owner_user_id = ?", user.id());
                jdbcTemplate.update("DELETE FROM users WHERE id = ?", user.id());
            }
        }
    }
}
