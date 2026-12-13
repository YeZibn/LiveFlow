package com.liveflow.core.room.connection.queue;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** 验证单连接队列的淘汰、合批等待和关闭唤醒。 */
class WebSocketMessageQueueTest {
    /** 队满时每次仅淘汰最旧一条，已有积压无需再等合批期限。 */
    @Test
    void evictsOneOldestMessagePerOfferAndDrainsBacklogImmediately() throws Exception {
        WebSocketMessageQueue webSocketMessageQueue = new WebSocketMessageQueue(3);
        for (String value : List.of("1", "2", "3", "4", "5")) assertTrue(webSocketMessageQueue.offer(value));
        assertEquals(List.of("3", "4", "5"), webSocketMessageQueue.snapshot());
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            assertEquals(List.of("3", "4"), executor.submit(() -> webSocketMessageQueue.takeBatch(2, Duration.ofSeconds(5))).get(1, TimeUnit.SECONDS));
            assertEquals(List.of("5"), webSocketMessageQueue.snapshot());
        }
        webSocketMessageQueue.close();
        assertFalse(webSocketMessageQueue.offer("late"));
        assertTrue(webSocketMessageQueue.snapshot().isEmpty());
    }

    /** 首条到达后开始计时，先达到数量或时间限制即返回。 */
    @Test
    void waitsForFirstMessageThenFlushesOnCountOrTimeout() throws Exception {
        WebSocketMessageQueue webSocketMessageQueue = new WebSocketMessageQueue(10);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<List<String>> fullBatch = executor.submit(() -> webSocketMessageQueue.takeBatch(3, Duration.ofSeconds(5)));
            Thread.sleep(40);
            webSocketMessageQueue.offer("1");
            webSocketMessageQueue.offer("2");
            assertFalse(fullBatch.isDone());
            webSocketMessageQueue.offer("3");
            assertEquals(List.of("1", "2", "3"), fullBatch.get(1, TimeUnit.SECONDS));
            Future<List<String>> timeoutBatch = executor.submit(() -> webSocketMessageQueue.takeBatch(3, Duration.ofMillis(80)));
            Thread.sleep(40);
            long start = System.nanoTime();
            webSocketMessageQueue.offer("4");
            assertEquals(List.of("4"), timeoutBatch.get(2, TimeUnit.SECONDS));
            assertTrue(System.nanoTime() - start >= Duration.ofMillis(40).toNanos());
        } finally { webSocketMessageQueue.close(); }
    }

    /** 关闭时唤醒等待取批的线程并清空残留消息。 */
    @Test
    void closeWakesWaitingConsumerAndClearsPendingMessages() throws Exception {
        WebSocketMessageQueue webSocketMessageQueue = new WebSocketMessageQueue(3);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<List<String>> waiting = executor.submit(() -> webSocketMessageQueue.takeBatch(3, Duration.ofSeconds(5)));
            Thread.sleep(40);
            webSocketMessageQueue.offer("pending");
            webSocketMessageQueue.close();
            assertEquals(List.of(), waiting.get(1, TimeUnit.SECONDS));
            assertTrue(webSocketMessageQueue.isClosed());
            assertTrue(webSocketMessageQueue.snapshot().isEmpty());
        }
    }
}
