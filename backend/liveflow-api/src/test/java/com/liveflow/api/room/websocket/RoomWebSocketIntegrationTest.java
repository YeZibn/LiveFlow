package com.liveflow.api.room.websocket;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.LiveFlowApplication;
import com.liveflow.core.auth.account.model.UserAccount;
import com.liveflow.core.auth.account.service.AccountService;
import com.liveflow.core.auth.session.service.SessionService;
import com.liveflow.core.room.model.Room;
import com.liveflow.core.room.service.RoomService;
import com.liveflow.core.room.ticket.service.RoomTicketService;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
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
import org.springframework.jdbc.core.JdbcTemplate;

/** 使用真实 Tomcat、MySQL、Redis 和 JDK WebSocket 客户端验证首帧与超时。 */
@EnabledIfEnvironmentVariable(named = "LIVEFLOW_WS_INTEGRATION", matches = "true")
class RoomWebSocketIntegrationTest {
    @Test
    void authenticatesOnceAndClosesWhenNoFirstFrame() throws Exception {
        try (ConfigurableApplicationContext context = new SpringApplicationBuilder(LiveFlowApplication.class)
                .profiles("mysql", "redis").properties("server.port=0").run()) {
            AccountService accounts = context.getBean(AccountService.class);
            RoomService rooms = context.getBean(RoomService.class);
            SessionService sessions = context.getBean(SessionService.class);
            RoomTicketService tickets = context.getBean(RoomTicketService.class);
            RoomConnections roomConnections = context.getBean(RoomConnections.class);
            JdbcTemplate jdbc = context.getBean(JdbcTemplate.class);
            int port = ((WebServerApplicationContext) context).getWebServer().getPort();
            String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
            UserAccount user = accounts.create("ws_" + suffix, "Example42!");
            SessionService.IssuedSession login = sessions.issue(user.id());
            try {
                Room room = rooms.create(user.id(), "测试房间");
                RoomTicketService.IssuedTicket ticket = tickets.issue(login.session(), room.roomId());
                HttpClient client = HttpClient.newHttpClient();
                URI uri = URI.create("ws://127.0.0.1:" + port + "/ws/rooms");
                Listener first = new Listener();
                WebSocket socket = client.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(5))
                        .buildAsync(uri, first).get(5, TimeUnit.SECONDS);
                socket.sendText("{\"type\":\"auth\",\"ticket\":\"" + ticket.ticket() + "\"}", true).join();
                String response = first.text.get(5, TimeUnit.SECONDS);
                assertTrue(response.contains("\"authenticated\""));
                assertTrue(response.contains(room.roomId().toString()));
                assertEquals(1, roomConnections.snapshot(room.roomId()).size());
                socket.sendClose(WebSocket.NORMAL_CLOSURE, "done").join();
                first.closed.get(5, TimeUnit.SECONDS);
                // 客户端收到关闭帧后，服务端清理回调仍可能正在执行。
                long cleanupDeadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
                while (!roomConnections.snapshot(room.roomId()).isEmpty()
                        && System.nanoTime() < cleanupDeadline) {
                    Thread.sleep(10);
                }
                assertTrue(roomConnections.snapshot(room.roomId()).isEmpty());

                Listener replay = new Listener();
                WebSocket replaySocket = client.newWebSocketBuilder().buildAsync(uri, replay).get(5, TimeUnit.SECONDS);
                replaySocket.sendText("{\"type\":\"auth\",\"ticket\":\"" + ticket.ticket() + "\"}", true).join();
                assertEquals(1008, replay.closed.get(5, TimeUnit.SECONDS));

                Listener idle = new Listener();
                client.newWebSocketBuilder().buildAsync(uri, idle).get(5, TimeUnit.SECONDS);
                assertEquals(1008, idle.closed.get(8, TimeUnit.SECONDS));
            } finally {
                sessions.logout(login.credential().value());
                jdbc.update("DELETE FROM rooms WHERE owner_user_id = ?", user.id());
                jdbc.update("DELETE FROM users WHERE id = ?", user.id());
            }
        }
    }

    private static final class Listener implements WebSocket.Listener {
        private final CompletableFuture<String> text = new CompletableFuture<>();
        private final CompletableFuture<Integer> closed = new CompletableFuture<>();
        private final StringBuilder buffer = new StringBuilder();
        @Override public void onOpen(WebSocket socket) { socket.request(1); }
        @Override public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last) {
            buffer.append(data);
            if (last) text.complete(buffer.toString());
            socket.request(1);
            return null;
        }
        @Override public CompletionStage<?> onClose(WebSocket socket, int code, String reason) {
            closed.complete(code);
            return null;
        }
        @Override public void onError(WebSocket socket, Throwable error) {
            text.completeExceptionally(error);
            closed.completeExceptionally(error);
        }
    }
}
