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
 * 单条 WebSocket 连接的有界待发队列。Redis 回调线程向队尾追加，连接专属虚拟线程从队头按批取出。
 *
 * <p>核心规则：
 * <ul>
 *     <li><b>有界淘汰（Drop-Oldest）</b>：每条弹幕独立保存，队列达到容量上限时丢弃队头最旧的一条，
 *     只影响当前慢连接，不阻塞 Redis 回调线程与其他观众。</li>
 *     <li><b>精确微批（数量 / 队头时间双重触发）</b>：队列消息数达到有效上限
 *     {@code min(maxMessages, capacity)}，或队头（最老）消息距离入队满 {@code maxWait} 时立刻出队。</li>
 *     <li><b>以队头入队时间锚定窗口</b>：与 Kafka {@code linger.ms} 类似，{@code maxWait}
 *     表示合批引入的最大排队延迟，而非“写完后再强制休眠一段时间”。上一轮网络写出期间已入队的消息，
 *     下一轮只需补足剩余等待时间；若已超时则立即发出。</li>
 * </ul>
 */
public final class WebSocketMessageQueue {
    /** 最多保留的待发条数，不包含发送循环已经取出正在写出的批次。 */
    private final int capacity;
    /** 按入队顺序保存单条弹幕的原始 JSON 及入队单调时间戳。 */
    private final Deque<Entry> messages = new ArrayDeque<>();
    /** 仅保护本连接的队列和关闭状态；网络写出在释放锁后执行。 */
    private final ReentrantLock lock = new ReentrantLock();
    /** 发送线程用同一个条件等待首条消息、凑满批次或关闭通知。 */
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
     * 加入一条弹幕；容量已满时先丢弃队头最旧的一条。
     *
     * <p>例如容量为 3、队列依次存有 A、B、C，收到 D 时移除 A，队列变为 B、C、D。
     * 淘汰、记录入队时间与追加在同一把锁下原子完成。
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
            // 队满时直接淘汰队头最旧一条，保证内存有硬上限且不反压 Redis 回调线程。
            if (messages.size() == capacity) {
                messages.removeFirst();
            }
            // 使用单调时钟记录入队时刻，不受系统日历时间回拨或校时影响。
            messages.addLast(new Entry(payload, System.nanoTime()));
            // 每条连接只有一个发送线程，唤醒后由它检查数量或队头时间是否已满足出队条件。
            changed.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 按入队顺序取出一批弹幕。凑满一批或队头等待达到 {@code maxWait} 时返回。
     *
     * @param maxMessages 单批条数上限，实际不超过队列容量
     * @param maxWait 从队头入队开始计算的合批时长，为零时立即取出已有消息
     * @param maxIdleWait 空队列等待首条弹幕的时长，由发送线程按距离下次心跳检查的时间计算
     * @return 本批弹幕。空闲到期仍无消息或队列已关闭时返回空列表
     * @throws InterruptedException 获取锁或等待消息时线程被中断
     * @throws NullPointerException 任一等待时长为空
     * @throws ArithmeticException 等待时长换算为纳秒后超出 {@code long} 范围
     * @throws IllegalArgumentException 单批条数不为正或等待时长为负
     */
    public List<String> takeBatch(int maxMessages, Duration maxWait, Duration maxIdleWait)
            throws InterruptedException {
        if (maxMessages <= 0) {
            throw new IllegalArgumentException("单批弹幕数量必须大于 0");
        }
        Objects.requireNonNull(maxWait, "微批等待时间不能为空");
        if (maxWait.isNegative()) {
            throw new IllegalArgumentException("微批等待时间不能小于 0");
        }
        Objects.requireNonNull(maxIdleWait, "空闲等待时间不能为空");
        if (maxIdleWait.isNegative()) {
            throw new IllegalArgumentException("空闲等待时间不能小于 0");
        }

        int targetCount = Math.min(maxMessages, capacity);
        long maxWaitNanos = maxWait.toNanos();

        lock.lockInterruptibly();
        try {
            // 空队列最多等到下次心跳检查，已有弹幕时直接进入合批阶段。
            long remainingIdleNanos = maxIdleWait.toNanos();
            while (!closed && messages.isEmpty() && remainingIdleNanos > 0) {
                // 沿用剩余时间，避免虚假唤醒推迟心跳检查。
                remainingIdleNanos = changed.awaitNanos(remainingIdleNanos);
            }

            // 发送线程收到空列表后，队列已关闭就退出，否则回到循环顶部检查心跳。
            if (closed || messages.isEmpty()) {
                return List.of();
            }

            // 按队头入队时间固定合批截止时间。即使心跳临近，也会先发完本批再检查。
            long deadlineNanos = messages.peekFirst().enqueuedAtNanos() + maxWaitNanos;

            long remainingNanos;
            while (!closed && messages.size() < targetCount
                    && (remainingNanos = deadlineNanos - System.nanoTime()) > 0) {
                changed.awaitNanos(remainingNanos);
            }

            // 合批等待期间会释放锁，队列可能已被关闭。
            if (closed) {
                return List.of();
            }

            // 只取本批所需的消息，其余留给下一轮。
            int count = Math.min(targetCount, messages.size());
            List<String> batch = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                batch.add(messages.removeFirst().payload());
            }
            return batch;
        } finally {
            lock.unlock();
        }
    }

    /** @return 按入队顺序排列的不可修改快照，用于测试和状态观测 */
    public List<String> snapshot() {
        lock.lock();
        try {
            List<String> copy = new ArrayList<>(messages.size());
            for (Entry entry : messages) {
                copy.add(entry.payload());
            }
            return List.copyOf(copy);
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
     * <p>这里只能清除仍在队列中的消息，发送循环已经取出的批次由发送循环自行处理。
     */
    public void close() {
        lock.lock();
        try {
            closed = true;
            messages.clear();
            // 无论发送线程处于等首条还是等合批，都唤醒使其退出。
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * 队列中的单条待发弹幕。
     *
     * @param payload 单条弹幕的原始 JSON 字符串
     * @param enqueuedAtNanos 入队时的 {@link System#nanoTime()} 单调时钟读数
     */
    private record Entry(String payload, long enqueuedAtNanos) {}
}
