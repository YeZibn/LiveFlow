package com.liveflow.core.room.connection.service;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.connection.queue.WebSocketMessageQueue;
import com.liveflow.core.room.connection.transport.WebSocketTransport;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** 验证慢连接的队列淘汰与发送异常传播。 */
class WebSocketConnectionServiceTest {
    /** 暂停网络写入，检查积压时淘汰最旧消息及关闭后清空队列。 */
    @Test
    void blockedSendAllowsQueueToDropOldestAndCloseClearsIt() throws Exception {
        WebSocketMessageQueue webSocketMessageQueue = new WebSocketMessageQueue(3);
        CountDownLatch sending = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        WebSocketTransport webSocketTransport = socket(() -> {
            sending.countDown();
            try { release.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
        });
        FutureTask<Void> sendingTask = send(1, webSocketTransport, webSocketMessageQueue);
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
        WebSocketMessageQueue webSocketMessageQueue = new WebSocketMessageQueue(3);
        WebSocketTransport webSocketTransport = socket(() -> { throw new IOException("failed"); });
        webSocketMessageQueue.offer("{}");
        assertThrows(IOException.class, () -> WebSocketConnectionService.sendMessages(webSocketTransport, webSocketMessageQueue, 1, Duration.ZERO));
    }

    /** 在虚拟线程执行发送循环，调用方通过任务结果观察异常或退出。 */
    private FutureTask<Void> send(int batchSize, WebSocketTransport webSocketTransport, WebSocketMessageQueue webSocketMessageQueue) {
        FutureTask<Void> task = new FutureTask<>(() -> {
            WebSocketConnectionService.sendMessages(webSocketTransport, webSocketMessageQueue, batchSize, Duration.ofMillis(30));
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
