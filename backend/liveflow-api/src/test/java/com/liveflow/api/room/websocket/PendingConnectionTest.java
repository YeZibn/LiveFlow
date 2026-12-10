package com.liveflow.api.room.websocket;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.web.socket.WebSocketSession;

/** 验证超时、鉴权完成和客户端关闭之间的状态裁决。 */
class PendingConnectionTest {
    private final WebSocketSession socket = (WebSocketSession) Proxy.newProxyInstance(
            WebSocketSession.class.getClassLoader(), new Class<?>[] { WebSocketSession.class },
            (proxy, method, args) -> null);

    @Test
    void successCancelsTimeoutAndDoesNotAffectOtherConnections() throws Exception {
        AtomicInteger expired = new AtomicInteger();
        CountDownLatch timeout = new CountDownLatch(1);
        PendingConnection first = new PendingConnection(socket, Duration.ofMillis(200), ignored -> expired.incrementAndGet());
        PendingConnection second = new PendingConnection(socket, Duration.ofMillis(50), ignored -> timeout.countDown());
        first.startTimeout();
        second.startTimeout();
        assertTrue(first.tryBeginAuthentication());
        assertFalse(first.tryBeginAuthentication());
        assertTrue(first.tryCompleteAuthentication());
        assertTrue(timeout.await(2, TimeUnit.SECONDS));
        assertFalse(second.tryBeginAuthentication());
        assertTrue(first.isAuthenticated());
        assertEquals(0, expired.get());
        assertTrue(first.markClosed());
        assertFalse(first.markClosed());
    }

    @Test
    void timeoutPreventsLateSuccessAndEarlyCloseSuppressesTimeout() throws Exception {
        CountDownLatch timeout = new CountDownLatch(1);
        PendingConnection pending = new PendingConnection(socket, Duration.ofMillis(50), ignored -> timeout.countDown());
        pending.startTimeout();
        assertTrue(pending.tryBeginAuthentication());
        assertTrue(timeout.await(2, TimeUnit.SECONDS));
        assertFalse(pending.tryCompleteAuthentication());
        assertFalse(pending.isAuthenticated());
        assertFalse(pending.markClosed());

        CountDownLatch unexpected = new CountDownLatch(1);
        PendingConnection closed = new PendingConnection(socket, Duration.ofMillis(50), ignored -> unexpected.countDown());
        closed.startTimeout();
        assertTrue(closed.markClosed());
        assertFalse(unexpected.await(150, TimeUnit.MILLISECONDS));
    }

    @Test
    void expiredDeadlineIsRejectedEvenBeforeTimeoutThreadStarts() throws Exception {
        PendingConnection pending = new PendingConnection(socket, Duration.ofMillis(10), ignored -> fail("not started"));
        Thread.sleep(30);
        assertFalse(pending.tryBeginAuthentication());
        assertTrue(pending.markClosed());
        pending.startTimeout();
    }
}
