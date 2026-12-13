package com.liveflow.api.room.websocket.connection;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.ticket.model.RoomTicketBinding;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.springframework.web.socket.WebSocketSession;
import java.util.concurrent.TimeoutException;

/** 验证单连接状态流转、队列隔离与虚拟线程退出。 */
class WebSocketConnectionTest {
    private final RoomTicketBinding binding = new RoomTicketBinding(7L, UUID.randomUUID(), UUID.randomUUID());
    private final WebSocketSession openSocket = proxySocket("conn-1", true);

    @Test
    void acceptsOnlyReadyMessages() {
        WebSocketConnection connection = createConnection();
        assertNull(connection.userId());
        assertNull(connection.sessionId());
        assertNull(connection.roomId());
        assertFalse(connection.offerMessage("before"));
        assertFalse(connection.markReady());

        assertTrue(connection.submitFrame("ticket"));
        assertFalse(connection.submitFrame("ticket"));
        assertTrue(connection.tryJoin(binding));
        assertFalse(connection.tryJoin(binding));

        assertEquals(binding.userId(), connection.userId());
        assertEquals(binding.sessionId(), connection.sessionId());
        assertEquals(binding.roomId(), connection.roomId());
        assertFalse(connection.offerMessage("joined-but-not-ready"));

        assertTrue(connection.markReady());
        assertTrue(connection.isReady());
        assertTrue(connection.offerMessage("{\"messageId\":1}"));

        assertTrue(connection.markClosed());
        assertFalse(connection.markClosed());
        assertTrue(connection.isClosed());
        assertTrue(connection.messageSnapshot().isEmpty());
        assertFalse(connection.offerMessage("late"));
        assertFalse(connection.markReady());
    }

    @Test
    void expirationRejectsLateFrameAndLateRedemption() throws Exception {
        WebSocketConnection waiting = new WebSocketConnection(openSocket, 3, Duration.ofMillis(50));
        WebSocketConnection redeeming = new WebSocketConnection(openSocket, 3, Duration.ofMillis(50));
        assertTrue(redeeming.submitFrame("ticket"));
        assertEquals("ticket", redeeming.awaitFrame());
        Thread.sleep(80);
        assertThrows(TimeoutException.class, waiting::awaitFrame);
        assertFalse(waiting.submitFrame("late"));
        assertFalse(redeeming.tryJoin(binding));
    }

    @Test
    void concurrentCloseAndOfferLeaveNoQueuedMessages() throws Exception {
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            for (int i = 0; i < 300; i++) {
                WebSocketConnection connection = createConnection();
                assertTrue(connection.submitFrame("ticket"));
                assertTrue(connection.tryJoin(binding));
                assertTrue(connection.markReady());
                CountDownLatch start = new CountDownLatch(1);
                Future<Boolean> offer = executor.submit(() -> {
                    start.await();
                    return connection.offerMessage("{}");
                });
                Future<Boolean> close = executor.submit(() -> {
                    start.await();
                    return connection.markClosed();
                });
                start.countDown();
                offer.get(2, TimeUnit.SECONDS);
                assertTrue(close.get(2, TimeUnit.SECONDS));
                assertTrue(connection.messageSnapshot().isEmpty());
                assertFalse(connection.offerMessage("late"));
            }
        }
    }

    @Test
    void closingInterruptsWorkerWaitingForFirstFrame() throws Exception {
        WebSocketConnection connection = createConnection();
        CompletableFuture<Boolean> interrupted = new CompletableFuture<>();
        connection.start(() -> {
            try {
                connection.awaitFrame();
            } catch (InterruptedException expected) {
                interrupted.complete(Thread.currentThread().isVirtual());
            } catch (TimeoutException failure) {
                interrupted.completeExceptionally(failure);
            }
        });
        connection.markClosed();
        assertTrue(connection.awaitExit(Duration.ofSeconds(1)));
        assertTrue(interrupted.get(1, TimeUnit.SECONDS));
    }

    private WebSocketConnection createConnection() {
        return new WebSocketConnection(openSocket, 3, Duration.ofSeconds(5));
    }

    private static WebSocketSession proxySocket(String id, boolean open) {
        return (WebSocketSession) Proxy.newProxyInstance(
                WebSocketSession.class.getClassLoader(),
                new Class<?>[] { WebSocketSession.class },
                (proxy, method, args) -> switch (method.getName()) {
                    case "getId" -> id;
                    case "isOpen" -> open;
                    default -> null;
                }
        );
    }
}
