package com.liveflow.core.room.connection.queue;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 单条 WebSocket 连接的有界待发队列。Redis 回调向队尾追加，发送线程从队头取出。
 *
 * <p>每条弹幕独立保存，队满时可以只淘汰最旧的一条。取出的批次交给发送器，
 * 不再占用队列容量。慢连接只会淘汰自己队列中的消息。
 */
public final class WebSocketMessageQueue {
    /** 最多保留的待发条数，不包含发送器已经取出的批次。 */
    private final int capacity;
    /** 按入队顺序保存单条弹幕的原始 JSON。 */
    private final Deque<String> messages = new ArrayDeque<>();
    /** 仅保护本连接的队列和关闭状态，发送器在释放锁后才组帧和写网络。 */
    private final ReentrantLock lock = new ReentrantLock();
    /** 发送线程用同一个条件等待首条消息、后续消息或关闭通知。 */
    private final Condition changed = lock.newCondition();
    /** 关闭后拒绝入队，等待中的取批操作返回空列表。 */
    private boolean closed;

    /** @param capacity 最多保留的待发弹幕条数，必须大于零 */
    public WebSocketMessageQueue(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("WebSocket 弹幕队列容量必须大于 0");
        }
        this.capacity = capacity;
    }

    /**
     * 加入一条弹幕；容量已满时先丢弃最旧的一条。
     *
     * <p>例如容量为三条，队列依次存有 A、B、C。收到 D 时移除 A，队列变为 B、C、D。
     *
     * <p>淘汰与追加在同一把锁下执行，发送线程不会取到操作一半的队列。
     *
     * @param payload 单条弹幕的 JSON 字符串
     * @return 队列未关闭且加入成功时为 true
     */
    public boolean offer(String payload) {
        Objects.requireNonNull(payload, "弹幕消息不能为空");
        lock.lock();
        try {
            if (closed) {
                return false;
            }
            // 先移除队头再追加，队满时无需等待慢客户端发送完成。
            if (messages.size() == capacity) {
                messages.removeFirst();
            }
            messages.addLast(payload);
            // 每条连接只有一个发送线程。唤醒后由它判断是否已经满足取批条件。
            changed.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 取出一批待发弹幕。已有积压时立即取出；空队列先等待第一条，
     * 再等待数量达到上限或等待时间结束。关闭时返回空列表。
     *
     * <p>例如上限为 30 条、等待 30 毫秒。空队列收到第一条后开始计时，第 30 条到达就提前取出。
     *
     * <p>如果上一次写入期间已经积压 8 条，下一次调用会立即取出这 8 条。
     *
     * @param maxMessages 单批最多条数，必须大于零
     * @param maxWait 第一条到达后的最长等待时间，不能为负
     * @return 按入队顺序取出的弹幕；关闭时为空
     * @throws InterruptedException 等待期间线程被中断
     * @throws IllegalArgumentException 单批条数不为正数或等待时间为负数
     */
    public List<String> takeBatch(int maxMessages, Duration maxWait) throws InterruptedException {
        if (maxMessages <= 0) {
            throw new IllegalArgumentException("单批弹幕数量必须大于 0");
        }
        Objects.requireNonNull(maxWait, "微批等待时间不能为空");
        if (maxWait.isNegative()) {
            throw new IllegalArgumentException("微批等待时间不能小于 0");
        }
        lock.lockInterruptibly();
        try {
            // 取批时已有积压就立即发送，即使还没凑满一批也不再额外等待。
            boolean waitedForFirstMessage = messages.isEmpty();
            // await 会释放队列锁，醒来后重新取得锁。循环检查条件以处理虚假唤醒。
            while (!closed && messages.isEmpty()) {
                changed.await();
            }
            if (closed) {
                return List.of();
            }
            if (waitedForFirstMessage) {
                // 等到第一条消息后才开始合批，空闲时间不占用合批时间。
                long remainingNanos = maxWait.toNanos();
                while (!closed && messages.size() < maxMessages && remainingNanos > 0) {
                    // 沿用上次等待剩余的时间，后续每条消息都不会重新开启完整窗口。
                    remainingNanos = changed.awaitNanos(remainingNanos);
                }
            }
            if (closed) {
                return List.of();
            }
            // 合批等待期间可能有多条消息入队，超出单批上限的部分留给下一轮。
            int count = Math.min(maxMessages, messages.size());
            List<String> batch = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                batch.add(messages.removeFirst());
            }
            return batch;
        } finally {
            lock.unlock();
        }
    }

    /** @return 按入队顺序排列的不可修改快照 */
    public List<String> snapshot() {
        lock.lock();
        try {
            return List.copyOf(messages);
        } finally {
            lock.unlock();
        }
    }

    /** @return 队列是否已经关闭 */
    public boolean isClosed() {
        lock.lock();
        try {
            return closed;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 关闭队列、清除待发消息，并唤醒等待中的发送线程；允许重复调用。
     *
     * <p>这里只能清除仍在队列中的消息，发送器已经取出的批次由发送循环自行处理。
     */
    public void close() {
        lock.lock();
        try {
            closed = true;
            messages.clear();
            // 无论发送线程在等首条消息还是等合批，都要让它醒来检查关闭状态。
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }
}
