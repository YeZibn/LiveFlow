package com.liveflow.api.room.websocket;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.api.room.websocket.connection.WebSocketConnection;
import com.liveflow.api.room.websocket.room.RoomMemberRegistry;
import com.liveflow.LiveFlowApplication;
import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.service.AccountService;
import com.liveflow.core.auth.session.service.SessionService;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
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
    @Test
    void ticketAuthenticationSubscribesAndLastDisconnectUnsubscribes() throws Exception {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class)
                .profiles("mysql", "redis").properties("server.port=0").run()) {
            AccountService accounts = context.getBean(AccountService.class);
            SessionService sessions = context.getBean(SessionService.class);
            RoomService rooms = context.getBean(RoomService.class);
            RoomMemberRegistry connections = context.getBean(RoomMemberRegistry.class);
            RedisConnectionFactory redis = context.getBean(RedisConnectionFactory.class);
            JdbcTemplate jdbc = context.getBean(JdbcTemplate.class);
            JsonMapper json = context.getBean(JsonMapper.class);
            int port = ((WebServerApplicationContext) context).getWebServer().getPort();
            String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
            UserAccount user = accounts.create("ws_" + suffix, "Example42!");
            SessionService.IssuedSession login = sessions.issue(user.id());
            try {
                Room room = rooms.create(user.id(), "测试房间");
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
                JsonNode body = json.readTree(issueResponse.body());
                String ticket = body.get("ticket").asString();
                assertEquals(30, body.get("expiresInSeconds").asInt());

                URI uri = URI.create("ws://127.0.0.1:" + port + "/ws/rooms");
                // 握手后始终不提交首帧，等待服务端触发 5 秒认证超时。
                Listener idle = new Listener();
                long started = System.nanoTime();
                WebSocket idleSocket = client.newWebSocketBuilder().buildAsync(uri, idle).get(5, TimeUnit.SECONDS);
                try {
                    assertEquals(1008, idle.closed.get(8, TimeUnit.SECONDS));
                    assertTrue(System.nanoTime() - started >= Duration.ofSeconds(5).toNanos());
                    assertTrue(idle.text.isEmpty());
                    assertTrue(connections.isEmpty(room.roomId()));
                } finally {
                    idleSocket.abort();
                }

                // 非法首帧不能消费有效 Ticket。随后使用同一 Ticket 正常认证。
                Listener malformed = new Listener();
                WebSocket invalidSocket = client.newWebSocketBuilder()
                        .buildAsync(uri, malformed).get(5, TimeUnit.SECONDS);
                invalidSocket.sendText("{\"type\":\"auth\",\"ticket\":\"" + ticket
                        + "\",\"roomId\":\"" + room.roomId() + "\"}", true).join();
                assertEquals(1008, malformed.closed.get(5, TimeUnit.SECONDS));
                assertTrue(connections.isEmpty(room.roomId()));

                Listener first = new Listener();
                WebSocket socket = client.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(5))
                        .buildAsync(uri, first).get(5, TimeUnit.SECONDS);
                socket.sendText("{\"type\":\"auth\",\"ticket\":\"" + ticket + "\"}", true).join();
                JsonNode authenticated = json.readTree(first.text.poll(5, TimeUnit.SECONDS));
                assertEquals("authenticated", authenticated.get("type").asString());
                assertEquals(room.roomId().toString(), authenticated.get("roomId").asString());
                assertEquals(1, connections.getConnectionCount(room.roomId()));
                WebSocketConnection connectionState = connections.snapshot(room.roomId()).getFirst();
                long readyDeadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
                while (!connectionState.isReady() && System.nanoTime() < readyDeadline) Thread.sleep(10);
                assertTrue(connectionState.isReady());
                assertEquals(user.id(), connectionState.userId());
                assertEquals(login.session().sessionId(), connectionState.sessionId());
                assertEquals(room.roomId(), connectionState.roomId());
                assertEquals(room.roomId(), connectionState.joinedRoomId());
                byte[] channel = ("liveflow:room:messages:" + room.roomId()).getBytes(StandardCharsets.UTF_8);
                try (RedisConnection connection = redis.getConnection()) {
                    String message = "{\"messageId\":\"test\",\"content\":\"测试弹幕\"}";
                    assertEquals(1L, connection.publish(channel, message.getBytes(StandardCharsets.UTF_8)));
                    JsonNode frame = json.readTree(first.text.poll(5, TimeUnit.SECONDS));
                    assertEquals("messages", frame.get("type").asString());
                    assertEquals(1, frame.get("messages").size());
                    assertEquals(json.readTree(message), frame.get("messages").get(0));
                    socket.sendClose(WebSocket.NORMAL_CLOSURE, "done").join();
                    first.closed.get(5, TimeUnit.SECONDS);
                    long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
                    long subscribers;
                    do {
                        subscribers = connection.publish(channel, new byte[0]);
                        if (subscribers != 0 || !connections.isEmpty(room.roomId())) Thread.sleep(10);
                    } while ((subscribers != 0 || !connections.isEmpty(room.roomId()))
                            && System.nanoTime() < deadline);
                    assertEquals(0L, subscribers);
                    assertTrue(connections.isEmpty(room.roomId()));
                    assertTrue(connectionState.isClosed());
                    assertTrue(connectionState.messageSnapshot().isEmpty());
                    assertFalse(connectionState.offerMessage("late"));
                }

                Listener replay = new Listener();
                WebSocket replaySocket = client.newWebSocketBuilder().buildAsync(uri, replay).get(5, TimeUnit.SECONDS);
                replaySocket.sendText("{\"type\":\"auth\",\"ticket\":\"" + ticket + "\"}", true).join();
                assertEquals(1008, replay.closed.get(5, TimeUnit.SECONDS));
            } finally {
                sessions.logout(login.credential().value());
                jdbc.update("DELETE FROM rooms WHERE owner_user_id = ?", user.id());
                jdbc.update("DELETE FROM users WHERE id = ?", user.id());
            }
        }
    }

    private static final class Listener implements WebSocket.Listener {
        private final java.util.concurrent.BlockingQueue<String> text = new java.util.concurrent.LinkedBlockingQueue<>();
        private final CompletableFuture<Integer> closed = new CompletableFuture<>();
        private final StringBuilder buffer = new StringBuilder();
        @Override public void onOpen(WebSocket socket) { socket.request(1); }
        @Override public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last) {
            buffer.append(data);
            if (last) { text.add(buffer.toString()); buffer.setLength(0); }
            socket.request(1);
            return null;
        }
        @Override public CompletionStage<?> onClose(WebSocket socket, int code, String reason) {
            closed.complete(code);
            return null;
        }
        @Override public void onError(WebSocket socket, Throwable error) {
            closed.completeExceptionally(error);
        }
    }
}
