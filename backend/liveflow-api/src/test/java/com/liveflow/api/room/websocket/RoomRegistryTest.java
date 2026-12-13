package com.liveflow.api.room.websocket;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.api.room.websocket.connection.WebSocketConnection;
import com.liveflow.core.room.audience.RoomRegistry;
import com.liveflow.core.room.audience.RoomSubscribeException;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.infrastructure.room.broadcast.RedisRoomSubscriptionManager;
import com.liveflow.infrastructure.room.broadcast.RoomMessageChannel;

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
import org.springframework.web.socket.WebSocketSession;

class RoomRegistryTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(3);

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
        RedisRoomSubscriptionManager subscriber = new RedisRoomSubscriptionManager(redis);
        RoomRegistry registry = new RoomRegistry(subscriber, Duration.ofMillis(100));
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

    @Test
    void concurrentJoinsToSameRoomShareOneSubscriptionAndBroadcastOnlyReady() throws Exception {
        FakeContainer redis = new FakeContainer();
        redis.holdSubscribe = new CountDownLatch(1);
        RoomRegistry registry = createRegistry(redis, Duration.ZERO);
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

    @Test
    void differentRoomsNeverBlockEachOther() throws Exception {
        FakeContainer redis = new FakeContainer();
        UUID slowRoom = new UUID(0, 1);
        UUID fastRoom = new UUID(0, 2);
        redis.blockedChannel = RoomMessageChannel.of(slowRoom);
        redis.holdSubscribe = new CountDownLatch(1);
        RoomRegistry registry = createRegistry(redis, Duration.ZERO);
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

    @Test
    void failedSubscriptionFailsFastAndCleansUpOnLeave() throws Exception {
        FakeContainer redis = new FakeContainer();
        redis.failSubscribe = true;
        RoomRegistry registry = createRegistry(redis, Duration.ZERO);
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

    @Test
    void subscriptionTimeoutThrowsAndAllowsCleanup() {
        FakeContainer redis = new FakeContainer();
        redis.autoConfirm = false;
        RoomRegistry registry = createRegistry(redis, Duration.ZERO);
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

    @Test
    void unconfirmedEmptyRoomIsNotReusedDuringRetention() {
        FakeContainer redis = new FakeContainer();
        redis.autoConfirm = false;
        RoomRegistry registry = createRegistry(redis, Duration.ofSeconds(30));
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

    @Test
    void closingWhileWaitingWakesImmediatelyAndSchedulesRetireAfterSubscribeReturns() throws Exception {
        FakeContainer redis = new FakeContainer();
        redis.holdSubscribe = new CountDownLatch(1);
        RoomRegistry registry = createRegistry(redis, Duration.ZERO);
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

    @Test
    void rejoinWithinEmptyRetireDelayReusesSubscription() throws Exception {
        FakeContainer redis = new FakeContainer();
        RoomRegistry registry = createRegistry(redis, Duration.ofMillis(150));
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

    @Test
    void joinDuringRetiringAutomaticallyResubscribesAfterUnsubscribeFinishes() throws Exception {
        FakeContainer redis = new FakeContainer();
        redis.holdUnsubscribe = new CountDownLatch(1);
        RoomRegistry registry = createRegistry(redis, Duration.ZERO);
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

    @Test
    void staleConfirmationFromOldSubscriptionIsIgnoredAfterUnsubscribeFailure() throws Exception {
        FakeContainer redis = new FakeContainer();
        redis.failUnsubscribe = true;
        RoomRegistry registry = createRegistry(redis, Duration.ZERO);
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

    @Test
    void shutdownStopsRoomThreadAndRetriesFailedRemoval() throws Exception {
        FakeContainer redis = new FakeContainer();
        redis.failFirstRemoval = true;
        RoomRegistry registry = createRegistry(redis, Duration.ofSeconds(30));
        UUID room = UUID.randomUUID();
        assertTrue(registry.join(binding(room), authenticating("a"), TIMEOUT));
        registry.leave(room, "a");
        registry.shutdown();
        assertTrue(redis.roomThread.isVirtual());
        assertFalse(redis.roomThread.isAlive());
        assertEquals(2, redis.removes.get());
        assertTrue(redis.listenersByChannel.get(RoomMessageChannel.of(room)).isEmpty());
    }

    @Test
    void connectionLostRevokesReadinessUntilResubscribeConfirms() throws Exception {
        FakeContainer redis = new FakeContainer();
        RedisRoomSubscriptionManager subscriber = new RedisRoomSubscriptionManager(redis);
        RoomRegistry registry = new RoomRegistry(subscriber, Duration.ZERO);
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

    @Test
    void lastLeaveRacingWithJoinKeepsNewConnectionSubscribed() throws Exception {
        FakeContainer redis = new FakeContainer();
        RoomRegistry registry = createRegistry(redis, Duration.ZERO);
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

    private static RoomRegistry createRegistry(FakeContainer redis, Duration retireDelay) {
        return new RoomRegistry(new RedisRoomSubscriptionManager(redis), retireDelay);
    }

    private static RoomTicketBinding binding(UUID room) {
        return new RoomTicketBinding(1L, UUID.randomUUID(), room);
    }

    private static WebSocketConnection authenticating(String id) {
        WebSocketSession socket = (WebSocketSession) Proxy.newProxyInstance(
                WebSocketSession.class.getClassLoader(),
                new Class<?>[] { WebSocketSession.class },
                (proxy, method, args) -> switch (method.getName()) {
                    case "getId" -> id;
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

    private static final class FakeContainer extends RedisMessageListenerContainer {
        final AtomicInteger adds = new AtomicInteger();
        final AtomicInteger removes = new AtomicInteger();
        final CountDownLatch subscribeStarted = new CountDownLatch(1);
        final CountDownLatch unsubscribeStarted = new CountDownLatch(1);
        final Map<String, List<MessageListener>> listenersByChannel = new ConcurrentHashMap<>();
        volatile MessageListener lastAddedListener;
        volatile CountDownLatch holdSubscribe;
        volatile CountDownLatch holdUnsubscribe;
        volatile String blockedChannel;
        volatile boolean autoConfirm = true;
        volatile Thread roomThread;
        volatile boolean failFirstRemoval;
        volatile boolean failSubscribe;
        volatile boolean failUnsubscribe;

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
