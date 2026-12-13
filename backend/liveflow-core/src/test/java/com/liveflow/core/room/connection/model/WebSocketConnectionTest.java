package com.liveflow.core.room.connection.model;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.connection.service.WebSocketLifecycleService;
import com.liveflow.core.room.connection.transport.WebSocketTransport;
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
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;

/** 验证单连接状态流转、队列隔离与虚拟线程退出。 */
class WebSocketConnectionTest {
    /** 管理连接工作线程及幂等资源释放。 */
    private final WebSocketLifecycleService webSocketLifecycleService = new WebSocketLifecycleService();
    /** 兑换成功后绑定的身份，关闭后保留供离房清理。 */
    private final RoomTicketBinding binding = new RoomTicketBinding(7L, UUID.randomUUID(), UUID.randomUUID());
    /** 模拟处于打开状态的传输通道。 */
    private final WebSocketTransport openWebSocketTransport = proxySocket("conn-1", true);

    /** 校验身份绑定、就绪与关闭各阶段的弹幕接收边界。 */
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

        assertTrue(webSocketLifecycleService.close(connection));
        assertFalse(webSocketLifecycleService.close(connection));
        assertTrue(connection.isClosed());
        assertTrue(connection.messageSnapshot().isEmpty());
        assertFalse(connection.offerMessage("late"));
        assertFalse(connection.markReady());
    }

    /** 首帧提交后立即关闭，未读取的 Ticket 必须清除。 */
    @Test
    void closingBeforeWorkerStartsDiscardsPendingTicket() {
        WebSocketConnection connection = createConnection();
        assertTrue(connection.submitFrame("ticket"));
        assertTrue(webSocketLifecycleService.close(connection));
        assertThrows(InterruptedException.class, () -> webSocketLifecycleService.awaitFrame(connection));
        assertNull(connection.takeFrame());
        assertTrue(connection.webSocketMessageQueue().isClosed());
    }

    /** 验证首帧等待与兑换共用同一截止时间。 */
    @Test
    void expirationRejectsLateFrameAndLateRedemption() throws Exception {
        WebSocketConnection waiting = new WebSocketConnection(openWebSocketTransport, 3, Duration.ofMillis(50));
        WebSocketConnection redeeming = new WebSocketConnection(openWebSocketTransport, 3, Duration.ofMillis(50));
        assertTrue(redeeming.submitFrame("ticket"));
        assertEquals("ticket", webSocketLifecycleService.awaitFrame(redeeming));
        Thread.sleep(80);
        assertThrows(TimeoutException.class, () -> webSocketLifecycleService.awaitFrame(waiting));
        assertFalse(waiting.submitFrame("late"));
        assertFalse(redeeming.tryJoin(binding));
    }

    /** 并发关闭与入队完成后不得残留待发消息。 */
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
                    return webSocketLifecycleService.close(connection);
                });
                start.countDown();
                offer.get(2, TimeUnit.SECONDS);
                assertTrue(close.get(2, TimeUnit.SECONDS));
                assertTrue(connection.messageSnapshot().isEmpty());
                assertFalse(connection.offerMessage("late"));
            }
        }
    }

    /** 关闭连接应唤醒等待首帧的虚拟线程并允许及时退出。 */
    @Test
    void closingInterruptsWorkerWaitingForFirstFrame() throws Exception {
        WebSocketConnection connection = createConnection();
        CompletableFuture<Boolean> interrupted = new CompletableFuture<>();
        webSocketLifecycleService.start(connection, () -> {
            try {
                webSocketLifecycleService.awaitFrame(connection);
            } catch (InterruptedException expected) {
                interrupted.complete(Thread.currentThread().isVirtual());
            } catch (TimeoutException failure) {
                interrupted.completeExceptionally(failure);
            }
        });
        webSocketLifecycleService.close(connection);
        assertTrue(connection.worker().join(Duration.ofSeconds(1)));
        assertTrue(interrupted.get(1, TimeUnit.SECONDS));
    }

    /** 房间回收后迟到的认证成功不能重新开启队列。 */
    @Test
    void retirementDuringAuthenticationPreventsLateReadiness() {
        WebSocketConnection connection = createConnection();
        assertTrue(connection.submitFrame("ticket"));
        assertTrue(connection.tryJoin(binding));
        webSocketLifecycleService.stopSending(connection);
        assertFalse(connection.markReady());
        assertFalse(connection.offerMessage("late"));
        assertTrue(connection.webSocketMessageQueue().isClosed());
    }

    /** 模拟写入不响应中断，要求回收时主动关闭底层通道。 */
    @Test
    void retiringRoomClosesReadyTransportAndStopsWorker() throws Exception {
        CompletableFuture<WebSocketTransport.CloseReason> closed = new CompletableFuture<>();
        WebSocketTransport webSocketTransport = (WebSocketTransport) Proxy.newProxyInstance(
                WebSocketTransport.class.getClassLoader(), new Class<?>[] {WebSocketTransport.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "connectionId" -> "blocked";
                    case "close" -> closed.complete((WebSocketTransport.CloseReason) args[0]);
                    default -> null;
                });
        WebSocketConnection connection = new WebSocketConnection(webSocketTransport, 3, Duration.ofSeconds(5));
        assertTrue(connection.submitFrame("ticket"));
        assertTrue(connection.tryJoin(binding));
        assertTrue(connection.markReady());
        CountDownLatch writing = new CountDownLatch(1);
        webSocketLifecycleService.start(connection, () -> {
            writing.countDown();
            // 模拟已经进入网络写入、仅靠线程中断无法唤醒的连接。
            closed.join();
        });
        assertTrue(writing.await(1, TimeUnit.SECONDS));
        webSocketLifecycleService.stopSending(connection);
        assertEquals(WebSocketTransport.CloseReason.SERVICE_OVERLOAD, closed.get(1, TimeUnit.SECONDS));
        assertTrue(connection.worker().join(Duration.ofSeconds(1)));
        assertTrue(connection.isClosed());
        assertFalse(connection.offerMessage("late"));
    }

    /** 构造小容量连接以观察队列和状态变化。 */
    private WebSocketConnection createConnection() {
        return new WebSocketConnection(openWebSocketTransport, 3, Duration.ofSeconds(5));
    }

    /** 仅模拟连接标识和开关状态，无需真实握手。 */
    private static WebSocketTransport proxySocket(String id, boolean open) {
        return (WebSocketTransport) Proxy.newProxyInstance(
                WebSocketTransport.class.getClassLoader(),
                new Class<?>[] { WebSocketTransport.class },
                (proxy, method, args) -> switch (method.getName()) {
                    case "connectionId" -> id;
                    case "isOpen" -> open;
                    default -> null;
                }
        );
    }
}
