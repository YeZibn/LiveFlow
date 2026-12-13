package com.liveflow.api.room.websocket;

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
 * 本实例的房间 Redis 订阅管理组件。
 *
 * <p>同一实例内，同一个房间的多个 WebSocket 连接共享一次 Redis 订阅。
 * 第一个连接加入时创建订阅，最后一个连接离开时取消订阅。
 *
 * <p>加入和离开使用固定数量的分段锁协调：
 * 相同房间始终使用同一把锁，不同房间可能使用不同的锁并行处理。
 * 如果两个房间映射到同一把锁，它们仍然需要互相等待。
 *
 * <p>本类只管理当前应用实例的房间和连接，
 * 不记录其他实例的连接，也不表示全局在线人数。
 *
 * <p>加入时先取房间分段锁，订阅确认后才短暂获取连接锁登记成员。
 * 关闭时先在连接锁内标记关闭，释放连接锁后再调用 leave，避免反向持锁等待。
 * 消息回调直接读取成员快照，无需等待房间分段锁。
 */
@Component
@Profile("mysql & redis")
public class RoomSubscriptions {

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

    /**
     * 固定的分段锁数量。
     *
     * <p>锁在组件创建时一次性初始化，运行期间不删除或替换。
     */
    private static final int ROOM_LOCK_COUNT = 64;

    /** 本实例共用的 Redis 消息监听容器。 */
    private final RedisMessageListenerContainer container;

    /** 本实例的房间 WebSocket 连接集合。 */
    private final RoomConnections connections;

    /**
     * 当前实例的房间监听器。
     *
     * <p>Key 是房间 ID；Value 是该房间对应的 Redis 监听器。
     *
     * <p>不同分段中的线程可能同时访问此 Map，
     * 因此使用并发 Map。
     */
    private final Map<UUID, RoomListener> rooms =
            new ConcurrentHashMap<>();

    /**
     * 固定数量的分段锁。
     *
     * <p>相同 roomId 始终映射到同一把锁。
     * 每把锁可能同时负责多个房间。
     */
    private final Object[] roomLocks = new Object[ROOM_LOCK_COUNT];

    /**
     * 创建房间订阅管理组件。
     *
     * @param container 本实例的 Redis 监听容器
     * @param connections 本实例的房间连接集合
     */
    public RoomSubscriptions(
            @Qualifier("roomRedisListenerContainer") RedisMessageListenerContainer container,
            RoomConnections connections
    ) {
        this.container = Objects.requireNonNull(
                container,
                "Redis 监听容器不能为空"
        );

        this.connections = Objects.requireNonNull(
                connections,
                "房间连接集合不能为空"
        );

        /*
         * 固定创建所有锁对象。
         * 运行期间不删除锁，避免同一房间出现新旧两把锁。
         */
        for (int i = 0; i < roomLocks.length; i++) {
            roomLocks[i] = new Object();
        }
    }

    /**
     * 将已通过 Ticket 身份检查的连接加入本实例房间。
     *
     * <p>如果本实例尚未订阅目标房间，先创建 Redis 订阅，
     * 等待订阅确认后，再将连接登记到本机房间。
     *
     * <p>如果本实例已经有该房间的订阅，
     * 当前连接复用已有监听器。
     *
     * <p>订阅等待期间连接可能已经关闭。
     * {@link WebSocketConnection#joinIfAuthenticated(UUID, Runnable)}
     * 会再次检查连接状态；关闭的连接不会被登记。
     *
     * <p>同一房间的加入和离开使用同一把分段锁协调。
     *
     * @param roomId 服务端 Ticket 绑定的房间 ID
     * @param connection 当前 WebSocket 连接对象
     * @return 连接成功登记到房间时返回 {@code true}；
     *         连接已经结束或已登记时返回 {@code false}
     * @throws IllegalStateException Redis 订阅失败或等待超时
     */
    public boolean join(
            UUID roomId,
            WebSocketConnection connection
    ) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        Objects.requireNonNull(connection, "WebSocket 连接不能为空");

        synchronized (roomLock(roomId)) {
            RoomListener listener = rooms.get(roomId);

            if (listener == null) {
                /*
                 * 本实例第一个连接加入该房间：
                 * 先等待 Redis 确认订阅，再记录监听器。
                 */
                listener = subscribe(roomId);
                rooms.put(roomId, listener);
            }

            /*
             * 登记与连接关闭使用 WebSocketConnection 自己的锁协调。
             * 回调只修改本机内存集合，不执行 Redis 或网络操作。
             */
            boolean joined = connection.joinIfAuthenticated(
                    roomId,
                    () -> connections.join(roomId, connection)
            );

            /*
             * 订阅等待期间连接可能关闭。
             * 如果没有连接成功加入该房间，移除刚才建立的订阅。
             */
            if (!joined && connections.snapshot(roomId).isEmpty()) {
                removeRoom(roomId);
            }

            return joined;
        }
    }

    /**
     * 将连接从本实例房间移除。
     *
     * <p>如果移除后该房间在本实例没有剩余连接，
     * 删除房间监听器并取消 Redis 订阅。
     *
     * <p>该方法允许重复调用。
     * 同一房间的加入和离开使用同一把分段锁协调，
     * 避免最后一个连接离开时误取消新连接需要的订阅。
     *
     * @param roomId 连接所属房间
     * @param connectionId WebSocket 连接 ID
     */
    public void leave(
            UUID roomId,
            String connectionId
    ) {
        Objects.requireNonNull(roomId, "房间 ID 不能为空");
        Objects.requireNonNull(connectionId, "连接 ID 不能为空");

        synchronized (roomLock(roomId)) {
            connections.leave(roomId, connectionId);

            if (connections.snapshot(roomId).isEmpty()) {
                removeRoom(roomId);
            }
        }
    }

    /**
     * 根据房间 ID 选择固定的分段锁。
     *
     * <p>同一 roomId 始终选择同一把锁。
     * 不同 roomId 可能选择同一把锁。
     *
     * @param roomId 房间 ID
     * @return 该房间对应的分段锁
     */
    private Object roomLock(UUID roomId) {
        int index = Math.floorMod(
                roomId.hashCode(),
                roomLocks.length
        );

        return roomLocks[index];
    }

    /**
     * 为房间创建 Redis 订阅并等待订阅确认。
     *
     * <p>该方法由持有对应分段锁的加入流程调用。
     * 如果注册失败、等待被中断或超过等待期限，
     * 会安排移除已经添加或可能迟到的监听器。
     *
     * <p>Redis 注册可能等待网络，因此使用虚拟线程执行；
     * 调用方最多等待 {@link #SUBSCRIBE_TIMEOUT}。
     *
     * @param roomId 需要订阅的房间 ID
     * @return 已收到订阅确认的房间监听器
     * @throws IllegalStateException 订阅失败、等待被中断或订阅确认超时
     */
    private RoomListener subscribe(UUID roomId) {
        ChannelTopic topic = new ChannelTopic(
                CHANNEL_PREFIX + roomId
        );

        RoomListener listener = new RoomListener(
                roomId,
                topic.getTopic(),
                connections
        );

        /*
         * registration 表示监听器注册调用是否结束，
         * listener.confirmed 表示是否收到 Redis 的订阅确认回调。
         * 两者都完成后，才认为本次订阅成功。
         */
        CompletableFuture<Void> registration =
                new CompletableFuture<>();

        Thread.startVirtualThread(() -> {
            try {
                container.addMessageListener(
                        listener,
                        topic
                );

                registration.complete(null);
            } catch (Throwable failure) {
                registration.completeExceptionally(failure);
            }
        });

        long deadline =
                System.nanoTime() + SUBSCRIBE_TIMEOUT.toNanos();

        try {
            // 先等待监听器注册调用完成。
            registration.get(
                    SUBSCRIBE_TIMEOUT.toMillis(),
                    TimeUnit.MILLISECONDS
            );

            /*
             * 再使用剩余时间等待 Redis 的订阅确认。
             * 不重新等待完整的 3 秒。
             */
            long remaining = deadline - System.nanoTime();

            if (remaining <= 0
                    || !listener.confirmed.await(
                            remaining,
                            TimeUnit.NANOSECONDS
                    )) {

                throw new TimeoutException(
                        "Redis 房间订阅确认超时"
                );
            }

            return listener;

        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();

            cleanupAfterRegistration(
                    registration,
                    listener,
                    topic
            );

            throw new IllegalStateException(
                    "等待 Redis 房间订阅被中断",
                    failure
            );

        } catch (
                ExecutionException
                | TimeoutException
                | RuntimeException failure
        ) {
            cleanupAfterRegistration(
                    registration,
                    listener,
                    topic
            );

            throw new IllegalStateException(
                    "Redis 房间订阅失败",
                    failure
            );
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
     * @param registration 监听器注册结果
     * @param listener 需要清理的监听器
     * @param topic 监听器对应的房间频道
     */
    private void cleanupAfterRegistration(
            CompletableFuture<Void> registration,
            RoomListener listener,
            ChannelTopic topic
    ) {
        // 即使等待方已经超时，也要等注册调用结束再移除该监听器，避免迟到的注册残留。
        registration.whenComplete((ignored, failure) -> {
            container.removeMessageListener(
                    listener,
                    topic
            );
        });
    }

    /**
     * 移除本实例房间监听器并取消对应订阅。
     *
     * <p>调用方需要先持有该房间对应的分段锁，
     * 并确认房间中没有剩余连接。
     *
     * @param roomId 需要清理的房间 ID
     */
    private void removeRoom(UUID roomId) {
        RoomListener listener = rooms.remove(roomId);

        if (listener != null) {
            container.removeMessageListener(
                    listener,
                    new ChannelTopic(listener.channel)
            );
        }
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
        private final String channel;
        /** 本实例的房间连接集合。 */
        private final RoomConnections connections;

        /**
         * Redis 订阅确认信号。
         *
         * <p>收到当前频道的订阅确认后计数归零，
         * 唤醒等待订阅确认的加入流程。
         */
        private final CountDownLatch confirmed =
                new CountDownLatch(1);

        /**
         * 创建房间监听器。
         *
         * @param roomId 当前房间 ID
         * @param channel 当前房间对应的 Redis 频道名称
         * @param connections 本实例的房间连接集合
         */
        private RoomListener(UUID roomId, String channel, RoomConnections connections) {
            this.roomId = roomId;
            this.channel = channel;
            this.connections = connections;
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

            if (this.channel.equals(subscribedChannel)) {
                // 只放行等待当前频道的加入流程，其他频道的确认不能代替本次确认。
                confirmed.countDown();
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
            connections.offerToRoom(
                    roomId,
                    new String(message.getBody(), StandardCharsets.UTF_8)
            );
        }
    }
}
