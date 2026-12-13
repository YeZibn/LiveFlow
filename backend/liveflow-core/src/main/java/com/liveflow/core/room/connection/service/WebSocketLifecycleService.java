package com.liveflow.core.room.connection.service;

import com.liveflow.core.room.connection.model.WebSocketConnection;
import com.liveflow.core.room.connection.transport.WebSocketTransport.CloseReason;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.stereotype.Service;

/**
 * 管理单个连接的工作线程和资源释放。房间回收和连接服务共用同一套关闭规则，
 * 无需让订阅服务反向依赖负责进房的连接服务。
 */
@Service
public class WebSocketLifecycleService {
    /** 先登记线程再启动，每个连接独占一个虚拟线程。 */
    public void start(WebSocketConnection connection, Runnable task) {
        synchronized (connection) {
            Thread worker = Thread.ofVirtual().name("room-ws-" + connection.connectionId()).unstarted(task);
            connection.bindWorker(worker);
            worker.start();
        }
    }

    /** 等待首帧或关闭信号，不占用连接锁。已提前到达的首帧可以立即取走。 */
    public String awaitFrame(WebSocketConnection connection) throws InterruptedException, TimeoutException {
        if (!connection.frameReady().await(connection.remainingNanos(), TimeUnit.NANOSECONDS)) {
            throw new TimeoutException("等待认证首帧超时");
        }
        String payload = connection.takeFrame();
        if (payload == null) {
            throw new InterruptedException("连接已关闭");
        }
        return payload;
    }

    /** 房间退出时，等待确认的连接由鉴权流程返回关闭码。已就绪连接主动关闭通道以解除阻塞写入。 */
    public void stopSending(WebSocketConnection connection) {
        synchronized (connection) {
            if (!connection.isReady()) {
                connection.webSocketMessageQueue().close();
                return;
            }
            close(connection);
        }
        connection.webSocketTransport().close(CloseReason.SERVICE_OVERLOAD);
    }

    /** 首次关闭者清空队列、中断等待并负责后续通道关闭。连接线程自己退出时不自我中断。 */
    public boolean close(WebSocketConnection connection) {
        if (!connection.markClosed()) {
            return false;
        }
        connection.webSocketMessageQueue().close();
        Thread worker = connection.worker();
        if (worker != null && worker != Thread.currentThread()) {
            worker.interrupt();
        }
        return true;
    }
}
