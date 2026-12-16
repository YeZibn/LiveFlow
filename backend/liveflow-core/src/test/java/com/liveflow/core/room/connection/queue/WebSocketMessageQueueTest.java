package com.liveflow.core.room.connection.queue;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** 验证单连接队列的淘汰、精确合批等待、容量上限触发和关闭唤醒。 */
class WebSocketMessageQueueTest {
    /** 队满时每次仅淘汰最旧一条，已有足够积压（>= maxMessages）无需等待。 */
    @Test
    void evictsOneOldestMessagePerOfferAndDrainsBacklogImmediately() throws Exception {
        WebSocketMessageQueue queue = new WebSocketMessageQueue(3);
        for (String value : List.of("1", "2", "3", "4", "5")) {
            assertTrue(queue.offer(value));
        }
        assertEquals(List.of("3", "4", "5"), queue.snapshot());
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            assertEquals(List.of("3", "4"),
                    executor.submit(() -> queue.takeBatch(2, Duration.ofSeconds(5), Duration.ofSeconds(10))).get(1, TimeUnit.SECONDS));
            assertEquals(List.of("5"), queue.snapshot());
        }
        queue.close();
        assertFalse(queue.offer("late"));
        assertTrue(queue.snapshot().isEmpty());
    }

    /** 空队列等到首条后，先达到数量上限或队头满 maxWait 即返回。 */
    @Test
    void waitsForFirstMessageThenFlushesOnCountOrTimeout() throws Exception {
        WebSocketMessageQueue queue = new WebSocketMessageQueue(10);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<List<String>> fullBatch = executor.submit(() -> queue.takeBatch(3, Duration.ofSeconds(5), Duration.ofSeconds(10)));
            Thread.sleep(40);
            queue.offer("1");
            queue.offer("2");
            assertFalse(fullBatch.isDone());
            queue.offer("3");
            assertEquals(List.of("1", "2", "3"), fullBatch.get(1, TimeUnit.SECONDS));

            Future<List<String>> timeoutBatch = executor.submit(() -> queue.takeBatch(3, Duration.ofMillis(80), Duration.ofSeconds(10)));
            Thread.sleep(40);
            long start = System.nanoTime();
            queue.offer("4");
            assertEquals(List.of("4"), timeoutBatch.get(2, TimeUnit.SECONDS));
            assertTrue(System.nanoTime() - start >= Duration.ofMillis(60).toNanos());
        } finally {
            queue.close();
        }
    }

    /** 非空但未满批次时，按队头入队时间只补足剩余等待，不会跳过合批也不会重新等待完整窗口。 */
    @Test
    void nonEmptyBelowBatchLimitWaitsOnlyRemainingTimeFromHeadEnqueue() throws Exception {
        WebSocketMessageQueue queue = new WebSocketMessageQueue(10);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            long firstEnqueued = System.nanoTime();
            queue.offer("a");
            // 模拟上一轮网络写出耗时 60ms，此时队头已等待 60ms，距离 120ms 窗口还剩约 60ms。
            Thread.sleep(60);

            Future<List<String>> batch = executor.submit(() -> queue.takeBatch(5, Duration.ofMillis(120), Duration.ofSeconds(10)));
            Thread.sleep(20);
            // 在剩余窗口内继续到达的消息应被合并到同一批。
            queue.offer("b");

            List<String> result = batch.get(1, TimeUnit.SECONDS);
            long totalElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - firstEnqueued);
            assertEquals(List.of("a", "b"), result);
            assertTrue(totalElapsedMs >= 100, "不应跳过合批等待，实际耗时：" + totalElapsedMs + "ms");
            assertTrue(totalElapsedMs < 190, "不应重头等待完整窗口，实际耗时：" + totalElapsedMs + "ms");
        } finally {
            queue.close();
        }
    }

    /** 队头消息等待时长已超过 maxWait 时，不再等待立刻返回。 */
    @Test
    void alreadyExpiredHeadFlushesImmediatelyWithoutWaiting() throws Exception {
        WebSocketMessageQueue queue = new WebSocketMessageQueue(10);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            queue.offer("old");
            Thread.sleep(70);
            long start = System.nanoTime();
            List<String> result = executor.submit(() -> queue.takeBatch(5, Duration.ofMillis(40), Duration.ofSeconds(10)))
                    .get(1, TimeUnit.SECONDS);
            long waitedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertEquals(List.of("old"), result);
            assertTrue(waitedMs < 35, "已超时队头应立即返回，实际等待：" + waitedMs + "ms");
        } finally {
            queue.close();
        }
    }

    /** 队列容量小于批次上限时，队满即触发返回，避免干等导致旧消息被淘汰。 */
    @Test
    void flushesImmediatelyWhenQueueCapacityReachedBelowMaxMessages() throws Exception {
        WebSocketMessageQueue queue = new WebSocketMessageQueue(2);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<List<String>> batch = executor.submit(() -> queue.takeBatch(10, Duration.ofSeconds(5), Duration.ofSeconds(10)));
            Thread.sleep(30);
            queue.offer("1");
            assertFalse(batch.isDone());
            queue.offer("2");
            assertEquals(List.of("1", "2"), batch.get(1, TimeUnit.SECONDS));
        } finally {
            queue.close();
        }
    }

    /** 空闲等待到期时返回空列表且不关闭队列，供心跳周期检查使用。 */
    @Test
    void idleWaitReturnsEmptyWithoutClosingQueue() throws Exception {
        WebSocketMessageQueue queue = new WebSocketMessageQueue(3);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            long start = System.nanoTime();
            List<String> batch = executor.submit(
                    () -> queue.takeBatch(3, Duration.ofMillis(30), Duration.ofMillis(50))
            ).get(1, TimeUnit.SECONDS);
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(batch.isEmpty());
            assertFalse(queue.isClosed());
            assertTrue(elapsedMs >= 35, "空闲等待应接近设定时长，实际：" + elapsedMs + "ms");
        } finally {
            queue.close();
        }
    }

    /** 关闭时唤醒等待取批的线程并清空残留消息。 */
    @Test
    void closeWakesWaitingConsumerAndClearsPendingMessages() throws Exception {
        WebSocketMessageQueue queue = new WebSocketMessageQueue(3);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<List<String>> waiting = executor.submit(() -> queue.takeBatch(3, Duration.ofSeconds(5), Duration.ofSeconds(10)));
            Thread.sleep(40);
            queue.offer("pending");
            queue.close();
            assertEquals(List.of(), waiting.get(1, TimeUnit.SECONDS));
            assertTrue(queue.isClosed());
            assertTrue(queue.snapshot().isEmpty());
        }
    }
}
