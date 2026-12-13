package com.liveflow.core.room.subscription.service;

import com.liveflow.core.room.audience.model.LocalRoom.State;
import com.liveflow.core.room.audience.model.LocalRoom;
import com.liveflow.core.room.connection.model.WebSocketConnection;
import com.liveflow.core.room.connection.service.WebSocketLifecycleService;
import com.liveflow.core.room.subscription.exception.RoomSubscribeException;
import com.liveflow.core.room.subscription.listener.RoomChannelListener;
import com.liveflow.core.room.subscription.persistence.RoomSubscriptionRepository;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

/**
 * 编排单个本地房间从注册频道到移除监听器的完整过程。
 * 每个房间只由自己的虚拟线程执行一次，服务本身不保存各房间的可变状态。
 */
@Service
@Profile("mysql & redis")
public class RoomSubscriptionService {
    /** 每一轮订阅确认单独计时，断线后重新计算。 */
    private static final long CONFIRM_TIMEOUT = Duration.ofSeconds(5).toNanos();
    /** 记录故障和定位信息，避免输出凭证及消息正文。 */
    private static final Logger log = LoggerFactory.getLogger(RoomSubscriptionService.class);
    /** 管理连接工作线程及幂等资源释放。 */
    private final WebSocketLifecycleService webSocketLifecycleService;
    /** 按监听器身份登记和移除频道订阅。 */
    private final RoomSubscriptionRepository roomSubscriptionRepository;

    /** 共享订阅仓储和连接生命周期服务，每个房间的状态单独保存。 */
    public RoomSubscriptionService(RoomSubscriptionRepository roomSubscriptionRepository, WebSocketLifecycleService webSocketLifecycleService) {
        this.webSocketLifecycleService = webSocketLifecycleService;
        this.roomSubscriptionRepository = roomSubscriptionRepository;
    }

    /** 断线时由观众服务遍历当前实例的房间，撤销各房间的就绪状态。 */
    public void setConnectionLostCallback(Runnable callback) {
        roomSubscriptionRepository.setConnectionLostCallback(callback);
    }

    /** 首位观众登记时持有房间锁，只启动线程，网络注册由新线程完成。 */
    public void start(LocalRoom room, Duration emptyDelay, Runnable removeRoom) {
        room.awaitingConfirmation(System.nanoTime() + CONFIRM_TIMEOUT);
        Thread worker = Thread.ofVirtual().name("room-redis-" + room.id())
                .unstarted(() -> runSubscription(room, emptyDelay, removeRoom));
        room.bindWorker(worker);
        worker.start();
    }

    /** 断线时撤销已确认的状态，等待底层客户端重新订阅。 */
    public void onConnectionLost(LocalRoom room) {
        room.lock().lock();
        try {
            if (room.state() == State.ACTIVE) {
                room.awaitingConfirmation(System.nanoTime() + CONFIRM_TIMEOUT);
                room.changed().signalAll();
            }
        } finally {
            room.lock().unlock();
        }
    }

    /** 每代房间独享一个监听器，注册中途失败也要用原对象退订。 */
    private void runSubscription(LocalRoom room, Duration emptyDelay, Runnable removeRoom) {
        RoomChannelListener roomChannelListener = createListener(room);
        try {
            roomSubscriptionRepository.subscribe(room.id(), roomChannelListener);
            awaitRetirement(room, emptyDelay.toNanos());
        } catch (InterruptedException stopped) {
            // 停机中断等待，仍然需要退订。
        } catch (RuntimeException failure) {
            log.warn("房间 {} 订阅失败", room.id(), failure);
        } finally {
            retire(room, roomChannelListener, removeRoom);
        }
    }

    /** 只有本轮确认期限内的回调能激活房间。消息回调只入队，不执行网络写入。 */
    private RoomChannelListener createListener(LocalRoom room) {
        return new RoomChannelListener() {
            /** 只接纳当前订阅期限内的确认，迟到的确认不能重新激活退出中的房间。 */
            @Override
            public void onSubscribed() {
                room.lock().lock();
                try {
                    if (room.state() == State.SUBSCRIBING && System.nanoTime() - room.confirmDeadline() < 0) {
                        room.activate();
                        room.changed().signalAll();
                    }
                } finally {
                    room.lock().unlock();
                }
            }

            /** 收集频道实际收到的内容供测试线程检查。 */
            @Override
            public void onMessage(String payload) {
                if (room.state() == State.ACTIVE) {
                    for (WebSocketConnection connection : room.members()) {
                        connection.offerMessage(payload);
                    }
                }
            }
        };
    }

    /** 每次唤醒后重新检查状态。有人时无限等待，空房时只等待剩余保留时间。 */
    private void awaitRetirement(LocalRoom room, long emptyDelayNanos) throws InterruptedException {
        room.lock().lock();
        try {
            while (room.state() == State.SUBSCRIBING || room.state() == State.ACTIVE) {
                if (room.state() == State.SUBSCRIBING) {
                    long remaining = room.confirmDeadline() - System.nanoTime();
                    if (remaining <= 0) {
                        room.retire();
                        throw new RoomSubscribeException("房间频道确认超时");
                    }
                    room.changed().awaitNanos(remaining);
                } else if (!room.members().isEmpty()) {
                    room.changed().await();
                } else {
                    long remaining = emptyDelayNanos - (System.nanoTime() - room.emptySince());
                    if (remaining <= 0) {
                        room.retire();
                        return;
                    }
                    room.changed().awaitNanos(remaining);
                }
            }
        } finally {
            room.lock().unlock();
        }
    }

    /** 先禁止新成员加入，释放锁后停止发送并退订，最后移除索引并通知等待者。 */
    private void retire(LocalRoom room, RoomChannelListener roomChannelListener, Runnable removeRoom) {
        room.lock().lock();
        try {
            room.retire();
            room.changed().signalAll();
        } finally {
            room.lock().unlock();
        }
        try {
            for (WebSocketConnection connection : room.members()) {
                webSocketLifecycleService.stopSending(connection);
            }
        } finally {
            // 清除停机中断标志，保证客户端仍能执行退订。
            Thread.interrupted();
            try {
                roomSubscriptionRepository.unsubscribe(room.id(), roomChannelListener);
            } catch (RuntimeException failure) {
                log.warn("房间 {} 退订失败", room.id(), failure);
            } finally {
                removeRoom.run();
            }
        }
    }
}
