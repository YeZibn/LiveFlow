package com.liveflow.infrastructure.room.subscription.redis;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * 按 {@code roomId} 哈希分片的弹幕分发器：每个分片独占一条平台线程和独立有界队列。
 *
 * <p>同一房间始终映射到同一个分片，保证单房间弹幕严格按到达顺序串行入队；
 * 不同房间分散到多个分片并行处理，充分利用多核 CPU 且热房之间互不阻塞。
 * 分片队列满时采用 {@link ThreadPoolExecutor.AbortPolicy} 直接拒绝，避免退回 Lettuce 网络线程造成阻塞或乱序。
 */
public final class ShardedRoomMessageDispatcher implements RoomMessageDispatcher {
    /** 每个分片对应一条单线程执行器（room-message-dispatch-0..N-1）。 */
    private final ThreadPoolExecutor[] shards;

    /**
     * 创建分片分发器。
     *
     * @param shardCount 分片数量，必须大于 0
     * @param capacityPerShard 每个分片的有界队列容量，必须大于 0
     */
    public ShardedRoomMessageDispatcher(int shardCount, int capacityPerShard) {
        if (shardCount <= 0) {
            throw new IllegalArgumentException("弹幕分发分片数量必须大于 0");
        }
        if (capacityPerShard <= 0) {
            throw new IllegalArgumentException("单分片弹幕分发队列容量必须大于 0");
        }
        this.shards = new ThreadPoolExecutor[shardCount];
        for (int index = 0; index < shardCount; index++) {
            this.shards[index] = new ThreadPoolExecutor(
                    1, 1, 0, TimeUnit.MILLISECONDS,
                    new ArrayBlockingQueue<>(capacityPerShard),
                    Thread.ofPlatform().name("room-message-dispatch-" + index).factory(),
                    new ThreadPoolExecutor.AbortPolicy()
            );
        }
    }

    /** 按 roomId 哈希选择固定分片提交任务；分片队列满或已停机时抛出 RejectedExecutionException。 */
    @Override
    public void dispatch(UUID roomId, Runnable task) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        Objects.requireNonNull(task, "弹幕分发任务不能为空");
        shards[shardIndex(roomId)].execute(task);
    }

    /** 返回指定房间对应的分片下标（用于测试与观测）。 */
    int shardIndex(UUID roomId) {
        return Math.floorMod(roomId.hashCode(), shards.length);
    }

    /** 停机时立即关闭全部分片线程并丢弃队列中尚未分发的实时弹幕。 */
    public void shutdownNow() {
        for (ThreadPoolExecutor shard : shards) {
            shard.shutdownNow();
        }
    }
}
