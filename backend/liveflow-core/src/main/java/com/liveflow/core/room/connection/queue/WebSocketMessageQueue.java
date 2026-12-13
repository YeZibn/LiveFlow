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
    /** 仅保护本连接的队列、等待阈值和关闭状态；网络写出在释放锁后执行。 */
    private final ReentrantLock lock = new ReentrantLock();
    /** 发送线程用同一个条件等待首条消息、凑满批次或关闭通知。 */
    private final Condition changed = lock.newCondition();
    /**
     * 发送线程当前等待唤醒的消息数量阈值：
     * <ul>
     *     <li>{@code 0}：当前没有发送线程在条件变量上等待；</li>
     *     <li>{@code 1}：空队列等待首条消息；</li>
     *     <li>{@code targetCount}：合批窗口内等待凑满整批。</li>
     * </ul>
     * 仅在持有 {@link #lock} 时读写。
     */
    private int waitThreshold;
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
     * <p>只有队列长度达到发送线程当前的 {@link #waitThreshold} 时才触发 {@code signal()}：
     * 例如凑满 30 条时，第 1 条唤醒一次启动计时，第 2~29 条零唤醒，第 30 条精准唤醒，
     * 避免凑批期间产生大量无效唤醒与锁争抢。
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
            // 仅在达到发送线程当前期望的数量阈值时唤醒，减少无意义的线程切换。
            if (waitThreshold > 0 && messages.size() >= waitThreshold) {
                changed.signal();
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 取出一批待发弹幕。满足“队列数量达到有效上限”或“队头消息距离入队满 maxWait”任意条件时返回；
     * 队列关闭时返回空列表。
     *
     * <p>典型场景（以 {@code maxMessages = 30, maxWait = 30ms} 为例）：
     * <ul>
     *     <li><b>空队列偶发消息</b>：等到第 1 条后锁定 {@code enqueuedAt + 30ms}，到期或凑满 30 条即返回。</li>
     *     <li><b>写网络期间有少量新消息</b>：如写网络花 3ms、第 1ms 进了 2 条，下轮只补足剩余 28ms，
     *     既不会跳过合批导致帧数暴涨，也不会重头再等 30ms。</li>
     *     <li><b>慢网络已超时</b>：如写网络花 40ms、第 5ms 进了 10 条，下轮队头已等 35ms，0ms 立即发出。</li>
     *     <li><b>高并发积压</b>：队列已有 80 条（≥ 30），0ms 立即取出前 30 条，剩余 50 条下轮继续立即取出。</li>
     * </ul>
     *
     * @param maxMessages 单批最多条数，必须大于零
     * @param maxWait 队头消息允许等待的最长时间，不能为负（为 0 时不等待合批）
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

        // 有效上限不超过队列容量，避免 capacity < maxMessages 时队满仍死等导致新消息淘汰旧消息。
        int targetCount = Math.min(maxMessages, capacity);
        long maxWaitNanos = maxWait.toNanos();

        lock.lockInterruptibly();
        try {
            // 1. 空队列阶段：挂起等待第 1 条消息到达（空闲期间不计入 maxWait）。
            waitThreshold = 1;
            while (!closed && messages.isEmpty()) {
                // await 会释放锁并在醒来后重新持锁；用 while 防止虚假唤醒。
                changed.await();
            }
            if (closed) {
                return List.of();
            }

            // 2. 合批阶段：数量尚未达到有效上限且允许等待时，按队头入队时刻补足剩余窗口。
            // 若队列已有 >= targetCount 条积压，直接跳过等待立刻出队。
            if (messages.size() < targetCount && maxWaitNanos > 0) {
                // 截止时间锚定在队头（最老）消息的入队时刻，只计算一次，避免多次唤醒引起窗口漂移。
                long deadlineNanos = messages.peekFirst().enqueuedAtNanos() + maxWaitNanos;
                waitThreshold = targetCount;
                while (!closed && messages.size() < targetCount) {
                    // 采用差值比较而非直接比较时间戳大小，正确处理 System.nanoTime() 溢出回绕。
                    long remainingNanos = deadlineNanos - System.nanoTime();
                    if (remainingNanos <= 0) {
                        break;
                    }
                    changed.awaitNanos(remainingNanos);
                }
                if (closed) {
                    return List.of();
                }
            }

            // 3. 出队阶段：最多取出 targetCount 条，超出部分留在队列中供下一轮继续发送。
            int count = Math.min(targetCount, messages.size());
            List<String> batch = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                batch.add(messages.removeFirst().payload());
            }
            return batch;
        } finally {
            // 离开取批状态后归零阈值，避免后续 offer() 在没有等待线程时做无效唤醒。
            waitThreshold = 0;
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
            // 无论 waitThreshold 为何值、发送线程处于等首条还是等合批，都无条件唤醒使其退出。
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
