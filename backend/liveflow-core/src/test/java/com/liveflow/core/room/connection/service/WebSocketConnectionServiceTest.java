package com.liveflow.core.room.connection.service;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.connection.model.WebSocketConnection;
import com.liveflow.core.room.connection.queue.WebSocketMessageQueue;
import com.liveflow.core.room.connection.transport.WebSocketTransport;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;

/** 验证同一发送循环中的心跳、慢连接淘汰及异常传播。 */
class WebSocketConnectionServiceTest {
    /** 暂停网络写入，检查积压时淘汰最旧消息及关闭后清空队列。 */
    @Test
    void blockedSendAllowsQueueToDropOldestAndCloseClearsIt() throws Exception {
        CountDownLatch sending = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        WebSocketTransport webSocketTransport = socket(() -> {
            sending.countDown();
            try { release.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
        });
        WebSocketConnection connection = new WebSocketConnection(webSocketTransport, 3, Duration.ofSeconds(5));
        WebSocketMessageQueue webSocketMessageQueue = connection.webSocketMessageQueue();
        FutureTask<Void> sendingTask = send(connection);
        try {
            webSocketMessageQueue.offer("{\"id\":0}");
            assertTrue(sending.await(2, TimeUnit.SECONDS));
            for (int i = 1; i <= 4; i++) webSocketMessageQueue.offer("{\"id\":" + i + "}");
            assertEquals(java.util.List.of("{\"id\":2}", "{\"id\":3}", "{\"id\":4}"), webSocketMessageQueue.snapshot());
            webSocketMessageQueue.close();
            assertTrue(webSocketMessageQueue.snapshot().isEmpty());
            assertFalse(webSocketMessageQueue.offer("late"));
        } finally { release.countDown(); webSocketMessageQueue.close(); }
        sendingTask.get(2, TimeUnit.SECONDS);
    }

    /** 写入异常必须传回连接线程，由统一退出路径清理。 */
    @Test
    void sendFailurePropagatesToConnectionThread() {
        WebSocketTransport webSocketTransport = socket(() -> { throw new IOException("failed"); });
        WebSocketConnection connection = new WebSocketConnection(webSocketTransport, 3, Duration.ofSeconds(5));
        connection.webSocketMessageQueue().offer("{}");
        IOException failure = assertThrows(IOException.class, () -> service.sendMessages(connection));
        assertEquals("failed", failure.getMessage());
    }

    /** 只运行鉴权后的发送阶段，不会访问签票和房间服务。普通测试沿用生产心跳周期。 */
    private final WebSocketConnectionService service =
            new WebSocketConnectionService(null, null, 3, 1, 30, 25000, 60000);

    /** 客户端不回复 Pong 时，空闲队列仍能定期唤醒发送线程并报告超时。 */
    @Test
    void idleConnectionWithoutPongTimesOut() throws Exception {
        AtomicInteger pings = new AtomicInteger();
        WebSocketTransport transport = (WebSocketTransport) Proxy.newProxyInstance(
                WebSocketTransport.class.getClassLoader(), new Class<?>[] {WebSocketTransport.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("isOpen")) return true;
                    if (method.getName().equals("sendPing")) {
                        pings.incrementAndGet();
                        return null;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        WebSocketConnection connection = new WebSocketConnection(transport, 3, Duration.ofSeconds(5));
        WebSocketConnectionService shortHeartbeat =
                new WebSocketConnectionService(null, null, 3, 3, 30, 50, 350);
        FutureTask<Void> loop = new FutureTask<>(() -> {
            shortHeartbeat.sendMessages(connection);
            return null;
        });
        Thread.startVirtualThread(loop);
        try {
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> loop.get(2, TimeUnit.SECONDS));
            assertInstanceOf(IOException.class, failure.getCause());
            assertEquals("WebSocket 心跳超时", failure.getCause().getMessage());
            assertTrue(pings.get() >= 2);
            assertTrue(System.nanoTime() - connection.lastPongNanos() >= Duration.ofMillis(350).toNanos());
        } finally {
            connection.webSocketMessageQueue().close();
        }
    }

    /** 关闭空闲队列后应立即退出，无需等待 25 秒的心跳周期。 */
    @Test
    void closingIdleQueueStopsSender() throws Exception {
        WebSocketTransport transport = socket(() -> fail("空队列不应发送弹幕"));
        WebSocketConnection connection = new WebSocketConnection(transport, 3, Duration.ofSeconds(5));
        FutureTask<Void> task = send(connection);
        connection.webSocketMessageQueue().close();
        task.get(2, TimeUnit.SECONDS);
    }

    /** 在虚拟线程执行发送循环，调用方通过任务结果观察异常或退出。 */
    private FutureTask<Void> send(WebSocketConnection connection) {
        FutureTask<Void> task = new FutureTask<>(() -> {
            service.sendMessages(connection);
            return null;
        });
        Thread.startVirtualThread(task);
        return task;
    }

    /** 用实际发送动作控制取批循环，无需引入 Spring 会话。 */
    private interface SendAction {
        /** 模拟阻塞写入或传输失败。 */
        void send() throws IOException;
    }

    /** 传输替身只提供发送循环使用的两个操作。 */
    private WebSocketTransport socket(SendAction action) {
        return (WebSocketTransport) Proxy.newProxyInstance(WebSocketTransport.class.getClassLoader(),
                new Class<?>[] {WebSocketTransport.class}, (proxy, method, args) -> {
                    if (method.getName().equals("isOpen")) return true;
                    if (method.getName().equals("sendMessages")) {
                        action.send();
                        return null;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }
}
