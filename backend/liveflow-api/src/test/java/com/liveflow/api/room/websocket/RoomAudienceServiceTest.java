package com.liveflow.api.room.websocket;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.audience.service.RoomAudienceService;
import com.liveflow.core.room.connection.model.WebSocketConnection;
import com.liveflow.core.room.connection.service.WebSocketLifecycleService;
import com.liveflow.core.room.connection.transport.WebSocketTransport;
import com.liveflow.core.room.subscription.exception.RoomSubscribeException;
import com.liveflow.core.room.subscription.service.RoomSubscriptionService;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.infrastructure.room.broadcast.redis.channel.RoomMessageChannel;
import com.liveflow.infrastructure.room.subscription.dao.RoomSubscriptionRedis;
import com.liveflow.infrastructure.room.subscription.repository.RoomSubscriptionRepositoryImpl;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.data.redis.connection.DefaultMessage;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.SubscriptionListener;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.data.redis.listener.Topic;

/** 用受控回调复现房间并发时序，并通过真实 Redis 验证共享订阅。 */
class RoomAudienceServiceTest {
    /** 测试等待进房或确认的最长时间。 */
    private static final Duration TIMEOUT = Duration.ofSeconds(3);

    /** 两个并发观众只产生一个实际订阅，最后一人离开后验证频道无人接收。 */
    @Test
    @EnabledIfEnvironmentVariable(named = "LIVEFLOW_SUBSCRIPTION_REDIS_TEST", matches = "true")
    void realRedisConfirmsSharedSubscriptionAndDelayedUnsubscribe() throws Exception {
        LettuceConnectionFactory factory = new LettuceConnectionFactory(
                System.getenv().getOrDefault("LIVEFLOW_REDIS_HOST", "127.0.0.1"),
                Integer.parseInt(System.getenv().getOrDefault("LIVEFLOW_REDIS_PORT", "6379"))
        );
        factory.afterPropertiesSet();
        factory.start();
        RedisMessageListenerContainer redis = new RedisMessageListenerContainer();
        redis.setConnectionFactory(factory);
        redis.afterPropertiesSet();
        redis.start();
        RoomSubscriptionRedis subscriber = new RoomSubscriptionRedis(redis);
        RoomAudienceService registry = new RoomAudienceService(subscriptionService(subscriber), Duration.ofMillis(100));
        try {
            UUID room = UUID.randomUUID();
            byte[] channel = (RoomMessageChannel.of(room)).getBytes(StandardCharsets.UTF_8);
            try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
                CountDownLatch start = new CountDownLatch(1);
                Future<Boolean> first = executor.submit(() -> {
                    start.await();
                    return registry.join(binding(room), authenticating("a"), TIMEOUT);
                });
                Future<Boolean> second = executor.submit(() -> {
                    start.await();
                    return registry.join(binding(room), authenticating("b"), TIMEOUT);
                });
                start.countDown();
                assertTrue(first.get(6, TimeUnit.SECONDS));
                assertTrue(second.get(6, TimeUnit.SECONDS));
            }
            assertEquals(2, registry.getConnectionCount(room));
            try (RedisConnection connection = factory.getConnection()) {
                assertEquals(1L, connection.publish(channel, new byte[0]));
                registry.leave(room, "a");
                assertEquals(1, registry.getConnectionCount(room));
                assertEquals(1L, connection.publish(channel, new byte[0]));
                registry.leave(room, "b");
                assertTrue(registry.isEmpty(room));
                awaitUntil(() -> connection.publish(channel, new byte[0]) == 0L, Duration.ofSeconds(3));
            }
        } finally {
            registry.shutdown();
            subscriber.shutdown();
            redis.destroy();
            factory.destroy();
        }
    }

    /** 并发进房共享确认，只有认证响应已写出的成员接收广播。 */
    @Test
    void concurrentJoinsToSameRoomShareOneSubscriptionAndBroadcastOnlyReady() throws Exception {
        FakeContainer redis = new FakeContainer();
        redis.holdSubscribe = new CountDownLatch(1);
        RoomAudienceService registry = createRegistry(redis, Duration.ZERO);
        try {
            UUID room = UUID.randomUUID();
            WebSocketConnection first = authenticating("first");
            WebSocketConnection second = authenticating("second");
            try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
                Future<Boolean> f1 = executor.submit(() -> registry.join(binding(room), first, TIMEOUT));
                assertTrue(redis.subscribeStarted.await(2, TimeUnit.SECONDS));
                Future<Boolean> f2 = executor.submit(() -> registry.join(binding(room), second, TIMEOUT));
                awaitUntil(() -> registry.getConnectionCount(room) == 2, Duration.ofSeconds(2));

                redis.holdSubscribe.countDown();
                assertTrue(f1.get(2, TimeUnit.SECONDS));
                assertTrue(f2.get(2, TimeUnit.SECONDS));
            }
            assertEquals(1, redis.adds.get());

            // 只有 READY 的连接能收到消息，JOINED 连接丢弃弹幕。
            assertTrue(first.markReady());
            redis.publish(room, "{\"id\":1}");
            assertEquals(1, first.messageSnapshot().size());
            assertTrue(second.messageSnapshot().isEmpty());
            first.markClosed();
            second.markClosed();
            registry.leave(room, "first");
            registry.leave(room, "second");
            awaitUntil(() -> redis.removes.get() == 1, Duration.ofSeconds(2));
        } finally {
            registry.shutdown();
        }
    }

    /** 阻塞一个频道的注册，验证另一房间可以独立完成进房。 */
    @Test
    void differentRoomsNeverBlockEachOther() throws Exception {
        FakeContainer redis = new FakeContainer();
        UUID slowRoom = new UUID(0, 1);
        UUID fastRoom = new UUID(0, 2);
        redis.blockedChannel = RoomMessageChannel.of(slowRoom);
        redis.holdSubscribe = new CountDownLatch(1);
        RoomAudienceService registry = createRegistry(redis, Duration.ZERO);
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<Boolean> slowJoin = executor.submit(() -> registry.join(binding(slowRoom), authenticating("slow"), TIMEOUT));
            assertTrue(redis.subscribeStarted.await(2, TimeUnit.SECONDS));
            Future<Boolean> fastJoin = executor.submit(() -> registry.join(binding(fastRoom), authenticating("fast"), TIMEOUT));
            assertTrue(fastJoin.get(1, TimeUnit.SECONDS));
            assertFalse(slowJoin.isDone());
            redis.holdSubscribe.countDown();
            assertTrue(slowJoin.get(2, TimeUnit.SECONDS));
        } finally {
            redis.holdSubscribe.countDown();
            registry.shutdown();
        }
    }

    /** 注册异常应唤醒等待者并允许清除成员。 */
    @Test
    void failedSubscriptionFailsFastAndCleansUpOnLeave() throws Exception {
        FakeContainer redis = new FakeContainer();
        redis.failSubscribe = true;
        RoomAudienceService registry = createRegistry(redis, Duration.ZERO);
        try {
            UUID room = UUID.randomUUID();
            WebSocketConnection conn = authenticating("a");
            assertThrows(RoomSubscribeException.class, () -> registry.join(binding(room), conn, TIMEOUT));
            conn.markClosed();
            registry.leave(room, "a");
            assertTrue(registry.isEmpty(room));
            assertFalse(registry.hasActiveSubscription(room));
        } finally {
            registry.shutdown();
        }
    }

    /** 不发送频道确认，验证等待超时后可以离房退订。 */
    @Test
    void subscriptionTimeoutThrowsAndAllowsCleanup() {
        FakeContainer redis = new FakeContainer();
        redis.autoConfirm = false;
        RoomAudienceService registry = createRegistry(redis, Duration.ZERO);
        try {
            UUID room = UUID.randomUUID();
            WebSocketConnection conn = authenticating("a");
            assertThrows(RoomSubscribeException.class, () -> registry.join(binding(room), conn, Duration.ofMillis(100)));
            conn.markClosed();
            registry.leave(room, "a");
            awaitUntil(() -> redis.removes.get() == 1, Duration.ofSeconds(2));
        } finally {
            registry.shutdown();
        }
    }

    /** 未确认的空房应立即退出，新成员需要新订阅。 */
    @Test
    void unconfirmedEmptyRoomIsNotReusedDuringRetention() {
        FakeContainer redis = new FakeContainer();
        redis.autoConfirm = false;
        RoomAudienceService registry = createRegistry(redis, Duration.ofSeconds(30));
        UUID room = UUID.randomUUID();
        try {
            WebSocketConnection first = authenticating("a");
            assertThrows(RoomSubscribeException.class, () -> registry.join(binding(room), first, Duration.ofMillis(80)));
            first.markClosed();
            registry.leave(room, "a");
            redis.autoConfirm = true;
            assertTrue(registry.join(binding(room), authenticating("b"), TIMEOUT));
            assertEquals(2, redis.adds.get());
            assertEquals(1, redis.removes.get());
        } finally {
            registry.shutdown();
        }
    }

    /** 在注册调用返回前关闭连接，验证等待先结束且注册返回后仍执行清理。 */
    @Test
    void closingWhileWaitingWakesImmediatelyAndSchedulesRetireAfterSubscribeReturns() throws Exception {
        FakeContainer redis = new FakeContainer();
        redis.holdSubscribe = new CountDownLatch(1);
        RoomAudienceService registry = createRegistry(redis, Duration.ZERO);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            UUID room = UUID.randomUUID();
            WebSocketConnection conn = authenticating("a");
            Future<Boolean> join = executor.submit(() -> registry.join(binding(room), conn, Duration.ofSeconds(5)));
            assertTrue(redis.subscribeStarted.await(2, TimeUnit.SECONDS));

            // 订阅尚未返回时连接断开，等待线程应立即唤醒返回 false，而不是等 5 秒。
            conn.markClosed();
            registry.leave(room, "a");
            assertFalse(join.get(1, TimeUnit.SECONDS));
            assertEquals(0, redis.removes.get());

            // 订阅返回后发现房间已空，才安排退订，不留孤儿订阅。
            redis.holdSubscribe.countDown();
            awaitUntil(() -> redis.removes.get() == 1, Duration.ofSeconds(2));
        } finally {
            redis.holdSubscribe.countDown();
            registry.shutdown();
        }
    }

    /** 已确认的空房在保留期内接收新成员时复用原订阅。 */
    @Test
    void rejoinWithinEmptyRetireDelayReusesSubscription() throws Exception {
        FakeContainer redis = new FakeContainer();
        RoomAudienceService registry = createRegistry(redis, Duration.ofMillis(150));
        try {
            UUID room = UUID.randomUUID();
            assertTrue(registry.join(binding(room), authenticating("a"), TIMEOUT));
            registry.leave(room, "a");
            Thread.sleep(40);

            // 在 150ms 保留期内新人加入，应复用已有订阅，且旧定时任务失效。
            assertTrue(registry.join(binding(room), authenticating("b"), TIMEOUT));
            Thread.sleep(220);
            assertEquals(1, redis.adds.get());
            assertEquals(0, redis.removes.get());
            assertEquals(1, registry.getConnectionCount(room));

            registry.leave(room, "b");
            awaitUntil(() -> redis.removes.get() == 1, Duration.ofSeconds(2));
        } finally {
            registry.shutdown();
        }
    }

    /** 退订期间加入的观众等待旧房移除后再建立新订阅。 */
    @Test
    void joinDuringRetiringAutomaticallyResubscribesAfterUnsubscribeFinishes() throws Exception {
        FakeContainer redis = new FakeContainer();
        redis.holdUnsubscribe = new CountDownLatch(1);
        RoomAudienceService registry = createRegistry(redis, Duration.ZERO);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            UUID room = UUID.randomUUID();
            assertTrue(registry.join(binding(room), authenticating("a"), TIMEOUT));
            registry.leave(room, "a");
            assertTrue(redis.unsubscribeStarted.await(2, TimeUnit.SECONDS));

            // 退订正在执行期间，新人加入并等待。
            Future<Boolean> secondJoin = executor.submit(() -> registry.join(binding(room), authenticating("b"), TIMEOUT));
            // 退订中的旧房间不再接受登记，等待它退出后再创建新房间。
            assertFalse(secondJoin.isDone());
            assertTrue(registry.isEmpty(room));

            // 放行退订后，房间应自动重新发起新订阅并唤醒新人。
            redis.holdUnsubscribe.countDown();
            assertTrue(secondJoin.get(2, TimeUnit.SECONDS));
            assertEquals(2, redis.adds.get());
            assertEquals(1, redis.removes.get());
        } finally {
            redis.holdUnsubscribe.countDown();
            registry.shutdown();
        }
    }

    /** 退订失败残留的旧回调不能确认新一代房间。 */
    @Test
    void staleConfirmationFromOldSubscriptionIsIgnoredAfterUnsubscribeFailure() throws Exception {
        FakeContainer redis = new FakeContainer();
        redis.failUnsubscribe = true;
        RoomAudienceService registry = createRegistry(redis, Duration.ZERO);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            UUID room = UUID.randomUUID();
            assertTrue(registry.join(binding(room), authenticating("a"), TIMEOUT));
            MessageListener oldListener = redis.lastAddedListener;
            registry.leave(room, "a");
            awaitUntil(() -> redis.removes.get() == 2, Duration.ofSeconds(2));

            // 退订虽然抛异常，但房间仍能继续新订阅；新订阅暂不自动确认。
            redis.autoConfirm = false;
            WebSocketConnection second = authenticating("b");
            Future<Boolean> secondJoin = executor.submit(() -> registry.join(binding(room), second, TIMEOUT));
            awaitUntil(() -> redis.adds.get() == 2, Duration.ofSeconds(2));

            // 旧监听器发来迟到确认，不能把新订阅误标为就绪。
            String channel = RoomMessageChannel.of(room);
            ((SubscriptionListener) oldListener).onChannelSubscribed(channel.getBytes(StandardCharsets.UTF_8), 1);
            Thread.sleep(60);
            assertFalse(secondJoin.isDone());

            // 只有新监听器确认才放行。
            ((SubscriptionListener) redis.lastAddedListener)
                    .onChannelSubscribed(channel.getBytes(StandardCharsets.UTF_8), 1);
            assertTrue(secondJoin.get(2, TimeUnit.SECONDS));
            // 旧监听器仍留在容器里，广播一次也只能收到一条弹幕。
            assertTrue(second.markReady());
            redis.publish(room, "{\"id\":1}");
            assertEquals(1, second.messageSnapshot().size());
        } finally {
            registry.shutdown();
        }
    }

    /** 停机跳过空房保留期并验证首次移除失败后再次尝试。 */
    @Test
    void shutdownStopsRoomThreadAndRetriesFailedRemoval() throws Exception {
        FakeContainer redis = new FakeContainer();
        redis.failFirstRemoval = true;
        RoomAudienceService registry = createRegistry(redis, Duration.ofSeconds(30));
        UUID room = UUID.randomUUID();
        assertTrue(registry.join(binding(room), authenticating("a"), TIMEOUT));
        registry.leave(room, "a");
        registry.shutdown();
        assertTrue(redis.roomThread.isVirtual());
        assertFalse(redis.roomThread.isAlive());
        assertEquals(2, redis.removes.get());
        assertTrue(redis.listenersByChannel.get(RoomMessageChannel.of(room)).isEmpty());
    }

    /** 模拟订阅断线，重新确认前不得放行新观众。 */
    @Test
    void connectionLostRevokesReadinessUntilResubscribeConfirms() throws Exception {
        FakeContainer redis = new FakeContainer();
        RoomSubscriptionRedis subscriber = new RoomSubscriptionRedis(redis);
        RoomAudienceService registry = new RoomAudienceService(subscriptionService(subscriber), Duration.ZERO);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            UUID room = UUID.randomUUID();
            assertTrue(registry.join(binding(room), authenticating("a"), TIMEOUT));
            MessageListener listener = redis.lastAddedListener;

            // 模拟 Pub/Sub 连接断开：撤销就绪状态。
            subscriber.notifyConnectionLost();

            // 断线期间新人加入，必须等待重新订阅确认。
            Future<Boolean> secondJoin = executor.submit(() -> registry.join(binding(room), authenticating("b"), TIMEOUT));
            Thread.sleep(60);
            assertFalse(secondJoin.isDone());

            // 模拟重连后容器重新确认该频道。
            String channel = RoomMessageChannel.of(room);
            ((SubscriptionListener) listener).onChannelSubscribed(channel.getBytes(StandardCharsets.UTF_8), 1);
            assertTrue(secondJoin.get(2, TimeUnit.SECONDS));
            assertEquals(1, redis.adds.get());
        } finally {
            registry.shutdown();
            subscriber.shutdown();
        }
    }

    /** 让最后一人离开与新成员登记竞争，验证新成员仍有有效订阅。 */
    @Test
    void lastLeaveRacingWithJoinKeepsNewConnectionSubscribed() throws Exception {
        FakeContainer redis = new FakeContainer();
        RoomAudienceService registry = createRegistry(redis, Duration.ZERO);
        UUID room = UUID.randomUUID();
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            for (int i = 0; i < 100; i++) {
                assertTrue(registry.join(binding(room), authenticating("old"), TIMEOUT));
                CountDownLatch start = new CountDownLatch(1);
                Future<?> leave = executor.submit(() -> {
                    start.await();
                    registry.leave(room, "old");
                    return null;
                });
                Future<Boolean> join = executor.submit(() -> {
                    start.await();
                    return registry.join(binding(room), authenticating("new"), TIMEOUT);
                });
                start.countDown();
                leave.get(2, TimeUnit.SECONDS);
                assertTrue(join.get(2, TimeUnit.SECONDS));
                assertEquals(1, registry.getConnectionCount(room));
                assertEquals("new", registry.snapshot(room).getFirst().connectionId());
                assertTrue(registry.hasActiveSubscription(room));

                registry.leave(room, "new");
                awaitUntil(() -> !registry.hasActiveSubscription(room), Duration.ofSeconds(2));
            }
        } finally {
            registry.shutdown();
        }
    }

    /** 使用可控监听容器和指定空房保留期构建观众服务。 */
    private static RoomAudienceService createRegistry(FakeContainer redis, Duration retireDelay) {
        return new RoomAudienceService(subscriptionService(new RoomSubscriptionRedis(redis)), retireDelay);
    }

    /** 构造指向指定房间的已兑换身份。 */
    private static RoomTicketBinding binding(UUID room) {
        return new RoomTicketBinding(1L, UUID.randomUUID(), room);
    }

    /** 组装真实仓储适配链，保留监听器的注册与移除语义。 */
    private static RoomSubscriptionService subscriptionService(RoomSubscriptionRedis redis) {
        return new RoomSubscriptionService(new RoomSubscriptionRepositoryImpl(redis), new WebSocketLifecycleService());
    }

    /** 构造已交首帧但尚未绑定房间的连接。 */
    private static WebSocketConnection authenticating(String id) {
        WebSocketTransport socket = (WebSocketTransport) Proxy.newProxyInstance(
                WebSocketTransport.class.getClassLoader(),
                new Class<?>[] { WebSocketTransport.class },
                (proxy, method, args) -> switch (method.getName()) {
                    case "connectionId" -> id;
                    case "isOpen" -> true;
                    default -> null;
                }
        );
        WebSocketConnection connection = new WebSocketConnection(
                socket, 100, Duration.ofSeconds(5)
        );
        assertTrue(connection.submitFrame("auth"));
        return connection;
    }

    /** 在有限时间内轮询异步结果，超时则让断言失败。 */
    private static void awaitUntil(java.util.function.BooleanSupplier condition, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) {
                fail("等待条件超时");
            }
            try {
                Thread.sleep(5);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                fail("等待被中断");
            }
        }
    }

    /** 手动控制注册返回、频道确认和退订时机，复现特定线程交错。 */
    private static final class FakeContainer extends RedisMessageListenerContainer {
        /** 记录监听器操作次数，用于检查是否重复执行。 */
        final AtomicInteger adds = new AtomicInteger();
        /** 记录监听器操作次数，用于检查是否重复执行。 */
        final AtomicInteger removes = new AtomicInteger();
        /** 标记容器进入指定操作，便于控制并发测试时序。 */
        final CountDownLatch subscribeStarted = new CountDownLatch(1);
        /** 标记容器进入指定操作，便于控制并发测试时序。 */
        final CountDownLatch unsubscribeStarted = new CountDownLatch(1);
        /** 按频道保存已登记的回调，用于模拟 Redis 分发。 */
        final Map<String, List<MessageListener>> listenersByChannel = new ConcurrentHashMap<>();
        /** 最近注册的回调，用于模拟旧确认迟到。 */
        volatile MessageListener lastAddedListener;
        /** 暂停对应容器操作，直到测试线程允许继续。 */
        volatile CountDownLatch holdSubscribe;
        /** 暂停对应容器操作，直到测试线程允许继续。 */
        volatile CountDownLatch holdUnsubscribe;
        /** 仅阻塞指定频道以验证房间隔离。 */
        volatile String blockedChannel;
        /** 控制是否在注册时立即模拟频道确认。 */
        volatile boolean autoConfirm = true;
        /** 记录执行订阅的线程以验证退出行为。 */
        volatile Thread roomThread;
        /** 只让首次移除失败，检查有限重试。 */
        volatile boolean failFirstRemoval;
        /** 注入指定订阅操作的异常。 */
        volatile boolean failSubscribe;
        /** 注入指定订阅操作的异常。 */
        volatile boolean failUnsubscribe;

        /** 按测试开关控制注册阻塞、失败和确认顺序。 */
        @Override
        public void addMessageListener(MessageListener listener, Topic topic) {
            roomThread = Thread.currentThread();
            adds.incrementAndGet();
            lastAddedListener = listener;
            String channel = topic.getTopic();
            if (blockedChannel == null || blockedChannel.equals(channel)) {
                subscribeStarted.countDown();
            }
            if (failSubscribe) {
                throw new IllegalStateException("Redis unavailable");
            }
            if (holdSubscribe != null && (blockedChannel == null || blockedChannel.equals(channel))) {
                try {
                    holdSubscribe.await(3, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            listenersByChannel.computeIfAbsent(channel, k -> new CopyOnWriteArrayList<>()).add(listener);
            if (autoConfirm && listener instanceof SubscriptionListener sub) {
                sub.onChannelSubscribed(channel.getBytes(StandardCharsets.UTF_8), 1);
            }
        }

        /** 模拟退订时的阻塞和异常，并记录移除次数。 */
        @Override
        public void removeMessageListener(MessageListener listener, Topic topic) {
            int attempt = removes.incrementAndGet();
            if (failFirstRemoval && attempt == 1) {
                throw new IllegalStateException("首次退订未执行");
            }
            if (failUnsubscribe) {
                throw new IllegalStateException("unsubscribe failed");
            }
            unsubscribeStarted.countDown();
            if (holdUnsubscribe != null) {
                try {
                    holdUnsubscribe.await(3, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            List<MessageListener> list = listenersByChannel.get(topic.getTopic());
            if (list != null) {
                list.remove(listener);
            }
        }

        /** 向指定频道的监听器投递模拟消息。 */
        void publish(UUID roomId, String payload) {
            String channel = RoomMessageChannel.of(roomId);
            List<MessageListener> list = listenersByChannel.getOrDefault(channel, List.of());
            byte[] channelBytes = channel.getBytes(StandardCharsets.UTF_8);
            byte[] bodyBytes = payload.getBytes(StandardCharsets.UTF_8);
            for (MessageListener listener : list) {
                listener.onMessage(new DefaultMessage(channelBytes, bodyBytes), null);
            }
        }
    }
}
