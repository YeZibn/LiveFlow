package com.liveflow.api.room.websocket;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/** 单条 WebSocket 连接的待发弹幕队列；满时每加入一条便丢弃一条最旧弹幕。 */
public final class WebSocketMessageQueue {
    private final int capacity;
    private final Deque<String> messages = new ArrayDeque<>();
    /** 保护队列及关闭状态，并唤醒等待弹幕的发送线程。 */
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private boolean closed;

    /** @param capacity 最多保留的待发弹幕条数，必须大于零 */
    public WebSocketMessageQueue(int capacity) {
        if (capacity <= 0) throw new IllegalArgumentException("WebSocket 弹幕队列容量必须大于 0");
        this.capacity = capacity;
    }

    /**
     * 加入一条弹幕；容量已满时先丢弃最旧的一条。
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
            if (messages.size() == capacity) messages.removeFirst();
            messages.addLast(payload);
            changed.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 取出一批待发弹幕。已有积压时立即取出；空队列先等待第一条，
     * 再等待数量达到上限或等待时间结束。关闭时返回空列表。
     * @param maxMessages 单批最多条数，必须大于零
     * @param maxWait 第一条到达后的最长等待时间，不能为负
     * @return 按入队顺序取出的弹幕；关闭时为空
     * @throws InterruptedException 等待期间线程被中断
     */
    public List<String> takeBatch(int maxMessages, Duration maxWait) throws InterruptedException {
        if (maxMessages <= 0) throw new IllegalArgumentException("单批弹幕数量必须大于 0");
        Objects.requireNonNull(maxWait, "微批等待时间不能为空");
        if (maxWait.isNegative()) throw new IllegalArgumentException("微批等待时间不能小于 0");
        lock.lockInterruptibly();
        try {
            boolean waitedForFirstMessage = messages.isEmpty();
            while (!closed && messages.isEmpty()) changed.await();
            if (closed) {
                return List.of();
            }
            if (waitedForFirstMessage) {
                long remainingNanos = maxWait.toNanos();
                while (!closed && messages.size() < maxMessages && remainingNanos > 0) {
                    remainingNanos = changed.awaitNanos(remainingNanos);
                }
            }
            if (closed) {
                return List.of();
            }
            int count = Math.min(maxMessages, messages.size());
            List<String> batch = new ArrayList<>(count);
            for (int i = 0; i < count; i++) batch.add(messages.removeFirst());
            return batch;
        } finally {
            lock.unlock();
        }
    }

    /** @return 按入队顺序排列的不可修改快照 */
    public List<String> snapshot() {
        lock.lock();
        try { return List.copyOf(messages); } finally { lock.unlock(); }
    }

    /** @return 队列是否已经关闭 */
    public boolean isClosed() {
        lock.lock();
        try { return closed; } finally { lock.unlock(); }
    }

    /** 关闭队列、清除待发消息，并唤醒等待中的发送线程；允许重复调用。 */
    public void close() {
        lock.lock();
        try {
            closed = true;
            messages.clear();
            changed.signalAll();
        } finally { lock.unlock(); }
    }
}
