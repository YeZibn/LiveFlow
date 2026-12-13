package com.liveflow.api.room.websocket.subscription;

import com.liveflow.api.room.websocket.room.RoomMemberRegistry;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.SubscriptionListener;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;

/**
 * 管理本实例的 Redis 房间频道监听器，向成员注册表投递消息。
 *
 * <p>每个房间共享一个已确认的监听器。订阅和取消订阅由 RoomManager
 * 在房间分段锁内调用，监听器回调无需获取该锁。
 */
@Component
@Profile("mysql & redis")
public class RedisRoomSubscriptionManager {

    /**
     * 等待 Redis 订阅注册及订阅确认的最长时间。
     *
     * <p>超时后不会将等待中的连接登记进房间。
     */
    private static final Duration SUBSCRIBE_TIMEOUT = Duration.ofSeconds(3);

    /**
     * 房间 Redis 频道名称前缀。
     *
     * <p>完整频道名称为：前缀 + 房间 UUID。
     */
    private static final String CHANNEL_PREFIX =
            "liveflow:room:messages:";

    /** 本实例共用的 Redis 消息监听容器。 */
    private final RedisMessageListenerContainer listenerContainer;

    /** 本实例的房间 WebSocket 连接集合。 */
    private final RoomMemberRegistry memberRegistry;

    /**
     * 当前实例的房间监听器。
     *
     * <p>Key 是房间 ID；Value 是该房间对应的 Redis 监听器。
     *
     * <p>不同分段中的线程可能同时访问此 Map，
     * 因此使用并发 Map。
     */
    private final Map<UUID, RoomListener> subscriptionsByRoom =
            new ConcurrentHashMap<>();

    /**
     * 创建房间订阅管理器。
     * @param listenerContainer 本实例共用的 Redis 监听容器
     * @param memberRegistry 收到弹幕时查找本地连接的注册表
     */
    public RedisRoomSubscriptionManager(
            @Qualifier("roomRedisListenerContainer") RedisMessageListenerContainer listenerContainer,
            RoomMemberRegistry memberRegistry
    ) {
        this.listenerContainer = Objects.requireNonNull(listenerContainer, "Redis 监听容器不能为空");
        this.memberRegistry = Objects.requireNonNull(memberRegistry, "房间成员注册表不能为空");
    }

    /**
     * 只查询已确认的本地记录，不主动探测 Redis 网络状态。
     * @param roomId 房间 ID
     * @return 已登记该房间的监听器时返回 true
     */
    public boolean isSubscribed(UUID roomId) {
        return subscriptionsByRoom.containsKey(roomId);
    }

    /**
     * 复用已有订阅或创建房间监听器。调用方须持有房间分段锁。
     * 只有注册调用结束且目标频道已确认订阅，才允许后续登记成员。
     *
     * @param roomId 目标房间 ID
     * @throws IllegalStateException 注册失败、等待超时或线程被中断
     */
    public void subscribe(UUID roomId) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        if (isSubscribed(roomId)) {
            return;
        }

        String channelName = CHANNEL_PREFIX + roomId;
        ChannelTopic topic = new ChannelTopic(channelName);
        RoomListener listener = new RoomListener(roomId, channelName, memberRegistry);
        CompletableFuture<Void> registrationFuture = registerListener(listener, topic);

        try {
            waitForSubscription(registrationFuture, listener);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            cleanupAfterRegistration(registrationFuture, listener, topic);
            throw new IllegalStateException("等待 Redis 房间订阅被中断", failure);
        } catch (ExecutionException | TimeoutException | RuntimeException failure) {
            cleanupAfterRegistration(registrationFuture, listener, topic);
            throw new IllegalStateException("Redis 房间订阅失败", failure);
        }

        subscriptionsByRoom.put(roomId, listener);
    }

    /**
     * 移除本实例房间监听器并取消对应订阅。
     *
     * <p>调用方需要先持有该房间对应的分段锁，
     * 并确认房间中没有剩余连接。
     *
     * @param roomId 需要清理的房间 ID
     */
    public void unsubscribe(UUID roomId) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        RoomListener listener = subscriptionsByRoom.remove(roomId);

        if (listener != null) {
            listenerContainer.removeMessageListener(
                    listener,
                    new ChannelTopic(listener.channelName)
            );
        }
    }

    /**
     * 注册调用可能阻塞，使用虚拟线程让加入流程可以限时等待。
     * 注册任务完成只代表容器调用返回，频道确认由监听器单独通知。
     * @param listener 当前房间新建的监听器
     * @param topic 目标频道
     * @return 传递注册结果或异常的任务
     */
    private CompletableFuture<Void> registerListener(RoomListener listener, ChannelTopic topic) {
        CompletableFuture<Void> registrationFuture = new CompletableFuture<>();
        Thread.startVirtualThread(() -> {
            try {
                listenerContainer.addMessageListener(
                        listener,
                        topic
                );

                registrationFuture.complete(null);
            } catch (Throwable failure) {
                registrationFuture.completeExceptionally(failure);
            }
        });

        return registrationFuture;
    }

    /**
     * 注册和订阅确认共享同一个等待期限。确认先到时，计数器会保留通知。
     * @param registrationFuture 监听器注册任务
     * @param listener 等待确认的监听器
     * @throws InterruptedException 等待被中断
     * @throws ExecutionException 注册调用异常
     * @throws TimeoutException 注册或频道确认超时
     */
    private void waitForSubscription(
            CompletableFuture<Void> registrationFuture,
            RoomListener listener
    ) throws InterruptedException, ExecutionException, TimeoutException {
        long deadlineNanos = System.nanoTime() + SUBSCRIBE_TIMEOUT.toNanos();
        registrationFuture.get(SUBSCRIBE_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS);

        // 注册已经用去的时间不能在等待频道确认时重复计算。
        long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0) {
            throw new TimeoutException("Redis 房间订阅确认超时");
        }

        boolean received = listener.subscriptionConfirmed.await(remainingNanos, TimeUnit.NANOSECONDS);
        if (!received) {
            throw new TimeoutException("Redis 房间订阅确认超时");
        }
    }

    /**
     * 在监听器注册结束后执行清理。
     *
     * <p>如果调用方已经超时，但注册操作随后才返回，
     * 仍然需要移除监听器，避免留下没有成员使用的订阅。
     *
     * <p>如果注册操作已经结束，回调会在注册完成后执行。
     *
     * @param registrationFuture 监听器注册结果
     * @param listener 需要清理的监听器
     * @param topic 监听器对应的房间频道
     */
    private void cleanupAfterRegistration(
            CompletableFuture<Void> registrationFuture,
            RoomListener listener,
            ChannelTopic topic
    ) {
        // 即使等待方已经超时，也要等注册调用结束再移除该监听器，避免迟到的注册残留。
        registrationFuture.whenComplete((ignored, failure) -> {
            listenerContainer.removeMessageListener(
                    listener,
                    topic
            );
        });
    }

    /**
     * 单个房间的 Redis 监听器。
     *
     * <p>负责接收该房间频道的订阅确认回调。
     *
     * <p>收到 Redis 消息后投递到本实例房间连接队列，
     * 当前阶段不执行 WebSocket 网络发送。
     */
    private static final class RoomListener
            implements MessageListener, SubscriptionListener {

        /** 当前监听器所属的房间 ID。 */
        private final UUID roomId;
        /** 当前监听器对应的房间频道名称。 */
        private final String channelName;
        /** 本实例的房间连接集合。 */
        private final RoomMemberRegistry memberRegistry;

        /**
         * Redis 订阅确认信号。
         *
         * <p>收到当前频道的订阅确认后计数归零，
         * 唤醒等待订阅确认的加入流程。
         */
        private final CountDownLatch subscriptionConfirmed =
                new CountDownLatch(1);

        /**
         * 创建房间监听器。
         *
         * @param roomId 当前房间 ID
         * @param channelName 当前房间对应的 Redis 频道名称
         * @param memberRegistry 本实例的房间连接集合
         */
        private RoomListener(UUID roomId, String channelName, RoomMemberRegistry memberRegistry) {
            this.roomId = roomId;
            this.channelName = channelName;
            this.memberRegistry = memberRegistry;
        }

        /**
         * 接收 Redis 频道订阅成功的回调。
         *
         * @param channel Redis 确认订阅的频道名称
         * @param count 当前订阅连接的订阅数量
         */
        @Override
        public void onChannelSubscribed(
                byte[] channel,
                long count
        ) {
            String subscribedChannel = new String(
                    channel,
                    StandardCharsets.UTF_8
            );

            if (channelName.equals(subscribedChannel)) {
                // 只放行等待当前频道的加入流程，其他频道的确认不能代替本次确认。
                subscriptionConfirmed.countDown();
            }
        }

        /**
         * 接收房间频道的 Redis 消息。
         *
         * <p>消息以 UTF-8 还原并投递到本机房间连接队列；
         * 未 READY 或已关闭的连接不会入队。
         *
         * @param message Redis 发布的消息
         * @param pattern 匹配的模式；直接频道订阅时通常为空
         */
        @Override
        public void onMessage(
                Message message,
                byte[] pattern
        ) {
            // 每条 Redis 消息只解码一次。各连接共享这份字符串，分别决定是否入队。
            memberRegistry.broadcast(
                    roomId,
                    new String(message.getBody(), StandardCharsets.UTF_8)
            );
        }
    }
}
