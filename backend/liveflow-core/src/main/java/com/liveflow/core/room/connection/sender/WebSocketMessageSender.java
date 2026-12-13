package com.liveflow.core.room.connection.sender;

import com.liveflow.core.room.connection.queue.WebSocketMessageQueue;
import com.liveflow.core.room.connection.transport.WebSocketTransport;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * 每条连接由一个虚拟线程串行发送弹幕，保证同一连接不会并发写入两个批次。
 *
 * <p>同步发送期间，Redis 回调仍可以向本连接的队列追加消息。
 * 发送返回后再取下一批。关闭队列能唤醒等待取批的线程，无法中断正在进行的网络写入。
 */
public final class WebSocketMessageSender {
    /** 一条 WebSocket 消息最多包含的弹幕数。 */
    private final int maxBatchMessages;
    /** 从空队列等到首条弹幕后，允许继续合批的最长时间。 */
    private final Duration maxBatchWait;

    /**
     * 只保存批次配置，每次调用使用连接自己的队列。
     *
     * @param maxBatchMessages 单帧最多包含的弹幕条数
     * @param maxBatchWait 空队列收到首条弹幕后允许的合批时间，零表示立即取出
     * @throws IllegalArgumentException 批次条数不为正数或等待时间为负数
     */
    public WebSocketMessageSender(int maxBatchMessages, Duration maxBatchWait) {
        if (maxBatchMessages <= 0) {
            throw new IllegalArgumentException("单批弹幕数量必须大于 0");
        }
        this.maxBatchMessages = maxBatchMessages;
        this.maxBatchWait = Objects.requireNonNull(maxBatchWait, "微批等待时间不能为空");
        if (maxBatchWait.isNegative()) {
            throw new IllegalArgumentException("微批等待时间不能小于 0");
        }
    }

    /**
     * 直接在连接线程中串行发送。队列关闭时返回，网络故障和中断交给调用方统一清理。
     * 队列锁在取批后就释放，慢客户端不会阻塞 Redis 回调入队。
     *
     * <p>调用前应已写出认证响应。上一批写入期间产生的积压会在下一轮直接取出，
     * 无需额外等满一个时间窗口。发送失败时不把旧批次重新塞回队列。
     *
     * @param webSocketTransport 当前连接独占写入的 WebSocket 会话
     * @param webSocketMessageQueue 当前连接独立维护的弹幕队列
     * @throws IOException 会话已关闭或同步写入失败
     * @throws InterruptedException 等待取批时线程被中断
     */
    public void sendLoop(WebSocketTransport webSocketTransport, WebSocketMessageQueue webSocketMessageQueue)
            throws IOException, InterruptedException {
        while (!webSocketMessageQueue.isClosed()) {
            List<String> batch = webSocketMessageQueue.takeBatch(maxBatchMessages, maxBatchWait);
            if (batch.isEmpty()) {
                return;
            }

            if (!webSocketTransport.isOpen()) {
                throw new IOException("WebSocket 已关闭");
            }
            // 取批期间房间可能已经退出。写入前再检查一次，尽量避免发送已作废的批次。
            if (!webSocketMessageQueue.isClosed()) {
                webSocketTransport.sendMessages(batch);
            }
        }
    }
}
