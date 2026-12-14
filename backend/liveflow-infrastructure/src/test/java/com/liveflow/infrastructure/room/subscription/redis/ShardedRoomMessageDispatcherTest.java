package com.liveflow.infrastructure.room.subscription.redis;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** 验证按房间 ID 分片的弹幕分发器：同房有序、异房并行、过载拒绝与停机清理。 */
class ShardedRoomMessageDispatcherTest {
    @Test
    void sameRoomPreservesStrictOrderOnSingleShardThread() throws Exception {
        ShardedRoomMessageDispatcher dispatcher = new ShardedRoomMessageDispatcher(8, 4096);
        try {
            UUID roomId = UUID.randomUUID();
            int count = 200;
            List<Integer> order = new ArrayList<>(count);
            Set<String> threadNames = ConcurrentHashMap.newKeySet();
            CountDownLatch done = new CountDownLatch(count);

            for (int i = 0; i < count; i++) {
                int seq = i;
                dispatcher.dispatch(roomId, () -> {
                    threadNames.add(Thread.currentThread().getName());
                    order.add(seq);
                    done.countDown();
                });
            }

            assertTrue(done.await(3, TimeUnit.SECONDS));
            assertEquals(1, threadNames.size());
            assertTrue(threadNames.iterator().next().startsWith("room-message-dispatch-"));
            for (int i = 0; i < count; i++) {
                assertEquals(i, order.get(i));
            }
        } finally {
            dispatcher.shutdownNow();
        }
    }

    @Test
    void differentShardsRunConcurrentlyWithoutBlockingEachOther() throws Exception {
        ShardedRoomMessageDispatcher dispatcher = new ShardedRoomMessageDispatcher(8, 16);
        try {
            UUID firstRoom = UUID.randomUUID();
            int firstShard = dispatcher.shardIndex(firstRoom);
            UUID secondRoom = UUID.randomUUID();
            while (dispatcher.shardIndex(secondRoom) == firstShard) {
                secondRoom = UUID.randomUUID();
            }

            CountDownLatch firstStarted = new CountDownLatch(1);
            CountDownLatch releaseFirst = new CountDownLatch(1);
            CountDownLatch secondDone = new CountDownLatch(1);

            dispatcher.dispatch(firstRoom, () -> {
                firstStarted.countDown();
                try {
                    releaseFirst.await(3, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(firstStarted.await(2, TimeUnit.SECONDS));

            // 第一个分片被阻塞时，落在另一分片的房间仍应立刻完成分发。
            dispatcher.dispatch(secondRoom, secondDone::countDown);
            assertTrue(secondDone.await(2, TimeUnit.SECONDS));
            releaseFirst.countDown();
        } finally {
            dispatcher.shutdownNow();
        }
    }

    @Test
    void rejectsWhenShardQueueIsFullAndAfterShutdown() throws Exception {
        ShardedRoomMessageDispatcher dispatcher = new ShardedRoomMessageDispatcher(2, 1);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            UUID roomId = UUID.randomUUID();
            // 1 条正在执行 + 1 条占满队列，第 3 条应被 AbortPolicy 拒绝。
            dispatcher.dispatch(roomId, () -> {
                started.countDown();
                try {
                    release.await(3, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(started.await(2, TimeUnit.SECONDS));
            dispatcher.dispatch(roomId, () -> {});
            assertThrows(RejectedExecutionException.class, () -> dispatcher.dispatch(roomId, () -> {}));
        } finally {
            release.countDown();
            dispatcher.shutdownNow();
        }
        assertThrows(RejectedExecutionException.class, () -> dispatcher.dispatch(UUID.randomUUID(), () -> {}));
    }
}
