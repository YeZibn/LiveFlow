package com.liveflow.api.room.websocket.connection;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.junit.jupiter.api.Test;
import org.springframework.web.socket.WebSocketSession;
import tools.jackson.databind.json.JsonMapper;

/** 验证超时、鉴权完成和客户端关闭之间的状态裁决。 */
class WebSocketConnectionTest {
    private final RoomTicketBinding binding = new RoomTicketBinding(7L, UUID.randomUUID(), UUID.randomUUID());
    private final WebSocketSession socket = (WebSocketSession) Proxy.newProxyInstance(
            WebSocketSession.class.getClassLoader(), new Class<?>[] { WebSocketSession.class },
            (proxy, method, args) -> {
                if (method.getName().equals("isOpen")) {
                    return true;
                }
                return null;
            });

    @Test
    void acceptsOnlyReadyMessagesAndClosesQueue() {
        WebSocketConnection connection = new WebSocketConnection(socket, Duration.ofSeconds(5), 3, JsonMapper.builder().build(), 30, Duration.ofMillis(30), new RecordingConnectionListener());
        assertNull(connection.userId());
        assertNull(connection.sessionId());
        assertNull(connection.roomId());
        assertFalse(connection.offerMessage("before"));
        assertTrue(connection.tryBeginAuthentication());
        assertTrue(connection.tryCompleteAuthentication(binding));
        assertEquals(binding.userId(), connection.userId());
        assertEquals(binding.sessionId(), connection.sessionId());
        assertEquals(binding.roomId(), connection.roomId());
        assertNull(connection.joinedRoomId());
        assertFalse(connection.offerMessage("authenticated-but-not-ready"));
        assertFalse(connection.markReady());
        assertTrue(connection.joinIfAuthenticated(binding.roomId(), () -> {}));
        assertFalse(connection.joinIfAuthenticated(binding.roomId(), () -> fail("不能重复登记")));
        assertFalse(connection.offerMessage("joined-but-not-ready"));
        assertTrue(connection.markReady());
        assertTrue(connection.offerMessage("{\"messageId\":1}"));
        assertTrue(connection.markClosed());
        assertTrue(connection.messageSnapshot().isEmpty());
        assertTrue(connection.isClosed());
        assertEquals(binding.roomId(), connection.joinedRoomId());
        assertFalse(connection.offerMessage("late"));
        assertFalse(connection.markReady());
    }

    @Test
    void concurrentCloseAndOfferLeaveNoQueuedMessages() throws Exception {
        try (ExecutorService executor = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            for (int i = 0; i < 300; i++) {
                WebSocketConnection connection = new WebSocketConnection(socket, Duration.ofSeconds(5), 3, JsonMapper.builder().build(), 30, Duration.ofMillis(30), new RecordingConnectionListener());
                assertTrue(connection.tryBeginAuthentication());
                assertTrue(connection.tryCompleteAuthentication(binding));
                assertTrue(connection.joinIfAuthenticated(binding.roomId(), () -> {}));
                assertTrue(connection.markReady());
                CountDownLatch start = new CountDownLatch(1);
                Future<Boolean> offer = executor.submit(() -> { start.await(); return connection.offerMessage("{}"); });
                Future<Boolean> close = executor.submit(() -> { start.await(); return connection.markClosed(); });
                start.countDown();
                offer.get(2, TimeUnit.SECONDS);
                assertTrue(close.get(2, TimeUnit.SECONDS));
                assertTrue(connection.messageSnapshot().isEmpty());
                assertFalse(connection.offerMessage("late"));
            }
        }
    }

    @Test
    void wrongRoomNeverRegistersAndClosingBeforeJoinNeedsNoRoomCleanup() {
        WebSocketConnection connection = createConnection(5000, new RecordingConnectionListener());
        assertTrue(connection.tryBeginAuthentication());
        assertTrue(connection.tryCompleteAuthentication(binding));
        assertFalse(connection.joinIfAuthenticated(UUID.randomUUID(), () -> fail("不能进入其他房间")));
        assertTrue(connection.markClosed());
        assertNull(connection.joinedRoomId());
        assertFalse(connection.joinIfAuthenticated(binding.roomId(), () -> fail("关闭后不能登记")));
    }

    @Test
    void successCancelsTimeoutAndDoesNotAffectOtherConnections() throws Exception {
        RecordingConnectionListener firstListener = new RecordingConnectionListener();
        RecordingConnectionListener secondListener = new RecordingConnectionListener();
        WebSocketConnection first = createConnection(200, firstListener);
        WebSocketConnection second = createConnection(50, secondListener);
        first.startAuthenticationTimeout();
        second.startAuthenticationTimeout();
        assertTrue(first.tryBeginAuthentication());
        assertFalse(first.tryBeginAuthentication());
        assertTrue(first.tryCompleteAuthentication(binding));
        assertSame(second, secondListener.timedOut.get(2, TimeUnit.SECONDS));
        assertFalse(second.tryBeginAuthentication());
        // 等过第一条连接的截止时间，确认认证成功后等待订阅不会被认证线程关闭。
        assertThrows(TimeoutException.class, () -> firstListener.timedOut.get(250, TimeUnit.MILLISECONDS));
        assertFalse(first.isReady());
        assertTrue(first.markClosed());
        assertFalse(first.markClosed());
    }

    @Test
    void timeoutPreventsLateSuccessAndEarlyCloseSuppressesTimeout() throws Exception {
        RecordingConnectionListener listener = new RecordingConnectionListener();
        WebSocketConnection pending = createConnection(100, listener);
        // 模拟连接已登记，首帧先于启动计时的调用到达。
        assertTrue(pending.tryBeginAuthentication());
        pending.startAuthenticationTimeout();
        pending.startAuthenticationTimeout();
        assertSame(pending, listener.timedOut.get(2, TimeUnit.SECONDS));
        assertTrue(pending.isClosed());
        assertFalse(pending.tryCompleteAuthentication(binding));
        assertNull(pending.userId());
        assertFalse(pending.markClosed());

        RecordingConnectionListener closedListener = new RecordingConnectionListener();
        WebSocketConnection closed = createConnection(50, closedListener);
        closed.startAuthenticationTimeout();
        assertTrue(closed.markClosed());
        assertThrows(TimeoutException.class, () -> closedListener.timedOut.get(150, TimeUnit.MILLISECONDS));
    }

    @Test
    void expiredDeadlineIsRejectedEvenBeforeTimeoutThreadStarts() throws Exception {
        RecordingConnectionListener listener = new RecordingConnectionListener();
        WebSocketConnection pending = createConnection(10, listener);
        Thread.sleep(30);
        assertFalse(pending.tryBeginAuthentication());
        assertTrue(pending.markClosed());
        pending.startAuthenticationTimeout();
        assertFalse(listener.timedOut.isDone());
    }

    @Test
    void senderReportsFailedConnectionToListener() throws Exception {
        WebSocketSession disconnected = (WebSocketSession) Proxy.newProxyInstance(
                WebSocketSession.class.getClassLoader(), new Class<?>[] { WebSocketSession.class },
                (proxy, method, args) -> {
                    if (method.getName().equals("isOpen")) {
                        return false;
                    }
                    return null;
                });
        RecordingConnectionListener listener = new RecordingConnectionListener();
        WebSocketConnection connection = new WebSocketConnection(
                disconnected, Duration.ofSeconds(5), 3, JsonMapper.builder().build(), 1, Duration.ZERO, listener);
        assertTrue(connection.tryBeginAuthentication());
        assertTrue(connection.tryCompleteAuthentication(binding));
        assertTrue(connection.joinIfAuthenticated(binding.roomId(), () -> {}));
        assertTrue(connection.markReady());
        assertTrue(connection.offerMessage("{}"));
        assertSame(connection, listener.sendFailed.get(2, TimeUnit.SECONDS));
        assertFalse(listener.timedOut.isDone());
        connection.markClosed();
    }

    private WebSocketConnection createConnection(long timeoutMillis, RecordingConnectionListener listener) {
        return new WebSocketConnection(socket, Duration.ofMillis(timeoutMillis), 100,
                JsonMapper.builder().build(), 30, Duration.ofMillis(30), listener);
    }
}
