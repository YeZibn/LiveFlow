package com.liveflow.api.room.websocket;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.springframework.web.socket.WebSocketSession;
import tools.jackson.databind.json.JsonMapper;

/** 验证超时、鉴权完成和客户端关闭之间的状态裁决。 */
class WebSocketConnectionTest {
    private final WebSocketSession socket = (WebSocketSession) Proxy.newProxyInstance(
            WebSocketSession.class.getClassLoader(), new Class<?>[] { WebSocketSession.class },
            (proxy, method, args) -> null);

    @Test
    void acceptsOnlyReadyMessagesAndClosesQueue() {
        WebSocketConnection connection = new WebSocketConnection(socket, Duration.ofSeconds(5), 3, JsonMapper.builder().build(), 30, Duration.ofMillis(30), ignored -> {}, ignored -> {});
        assertFalse(connection.offerMessage("before"));
        assertTrue(connection.tryBeginAuthentication());
        assertTrue(connection.tryCompleteAuthentication());
        assertFalse(connection.offerMessage("authenticated-but-not-ready"));
        assertFalse(connection.markReady());
        assertTrue(connection.joinIfAuthenticated(UUID.randomUUID(), () -> {}));
        assertFalse(connection.offerMessage("joined-but-not-ready"));
        assertTrue(connection.markReady());
        assertTrue(connection.offerMessage("{\"messageId\":1}"));
        assertTrue(connection.markClosed());
        assertTrue(connection.messageSnapshot().isEmpty());
        assertFalse(connection.offerMessage("late"));
        assertFalse(connection.markReady());
    }

    @Test
    void concurrentCloseAndOfferLeaveNoQueuedMessages() throws Exception {
        try (ExecutorService executor = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            for (int i = 0; i < 300; i++) {
                WebSocketConnection connection = new WebSocketConnection(socket, Duration.ofSeconds(5), 3, JsonMapper.builder().build(), 30, Duration.ofMillis(30), ignored -> {}, ignored -> {});
                assertTrue(connection.tryBeginAuthentication());
                assertTrue(connection.tryCompleteAuthentication());
                assertTrue(connection.joinIfAuthenticated(UUID.randomUUID(), () -> {}));
                assertTrue(connection.markReady());
                CountDownLatch start = new CountDownLatch(1);
                Future<Boolean> offer = executor.submit(() -> { start.await(); return connection.offerMessage("message"); });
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
    void successCancelsTimeoutAndDoesNotAffectOtherConnections() throws Exception {
        AtomicInteger expired = new AtomicInteger();
        CountDownLatch timeout = new CountDownLatch(1);
        WebSocketConnection first = new WebSocketConnection(socket, Duration.ofMillis(200), 100, JsonMapper.builder().build(), 30, Duration.ofMillis(30), ignored -> expired.incrementAndGet(), ignored -> {});
        WebSocketConnection second = new WebSocketConnection(socket, Duration.ofMillis(50), 100, JsonMapper.builder().build(), 30, Duration.ofMillis(30), ignored -> timeout.countDown(), ignored -> {});
        first.startTimeout();
        second.startTimeout();
        assertTrue(first.tryBeginAuthentication());
        assertFalse(first.tryBeginAuthentication());
        assertTrue(first.tryCompleteAuthentication());
        assertTrue(timeout.await(2, TimeUnit.SECONDS));
        assertFalse(second.tryBeginAuthentication());
        assertFalse(first.isReady());
        assertEquals(0, expired.get());
        assertTrue(first.markClosed());
        assertFalse(first.markClosed());
    }

    @Test
    void timeoutPreventsLateSuccessAndEarlyCloseSuppressesTimeout() throws Exception {
        CountDownLatch timeout = new CountDownLatch(1);
        WebSocketConnection pending = new WebSocketConnection(socket, Duration.ofMillis(50), 100, JsonMapper.builder().build(), 30, Duration.ofMillis(30), ignored -> timeout.countDown(), ignored -> {});
        pending.startTimeout();
        assertTrue(pending.tryBeginAuthentication());
        assertTrue(timeout.await(2, TimeUnit.SECONDS));
        assertFalse(pending.tryCompleteAuthentication());
        assertFalse(pending.isReady());
        assertFalse(pending.markClosed());

        CountDownLatch unexpected = new CountDownLatch(1);
        WebSocketConnection closed = new WebSocketConnection(socket, Duration.ofMillis(50), 100, JsonMapper.builder().build(), 30, Duration.ofMillis(30), ignored -> unexpected.countDown(), ignored -> {});
        closed.startTimeout();
        assertTrue(closed.markClosed());
        assertFalse(unexpected.await(150, TimeUnit.MILLISECONDS));
    }

    @Test
    void expiredDeadlineIsRejectedEvenBeforeTimeoutThreadStarts() throws Exception {
        WebSocketConnection pending = new WebSocketConnection(socket, Duration.ofMillis(10), 100, JsonMapper.builder().build(), 30, Duration.ofMillis(30), ignored -> fail("not started"), ignored -> {});
        Thread.sleep(30);
        assertFalse(pending.tryBeginAuthentication());
        assertTrue(pending.markClosed());
        pending.startTimeout();
    }
}
