package com.liveflow.api.room.websocket;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.audience.service.RoomAudienceService;
import com.liveflow.core.room.connection.model.WebSocketConnection;
import com.liveflow.core.room.connection.transport.WebSocketTransport;
import com.liveflow.core.room.audience.exception.RoomSubscribeException;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
import com.liveflow.infrastructure.room.broadcast.redis.channel.RoomMessageChannel;
import com.liveflow.infrastructure.room.subscription.redis.RedisRoomSubscriber;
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
import tools.jackson.databind.json.JsonMapper;

/** 用受控回调复现房间并发时序，并通过真实 Redis 验证共享订阅。 */
class RoomAudienceServiceTest {
    /** 测试等待进房或确认的最长时间。 */
    private static final Duration TIMEOUT = Duration.ofSeconds(3);

    /** 两个并发观众只产生一个实际订阅，最后一人离开后验证频道无人接收。 */
    @Test
    @EnabledIfEnvironmentVariable(named = "LIVEFLOW_SUBSCRIPTION_REDIS_TEST", matches = "true")
    void realRedisConfirmsSharedSubscriptionAndImmediateUnsubscribe() throws Exception {
        LettuceConnectionFactory lettuceConnectionFactory = new LettuceConnectionFactory(
                System.getenv().getOrDefault("LIVEFLOW_REDIS_HOST", "127.0.0.1"),
                Integer.parseInt(System.getenv().getOrDefault("LIVEFLOW_REDIS_PORT", "6379"))
        );
        lettuceConnectionFactory.afterPropertiesSet();
        lettuceConnectionFactory.start();
        RedisMessageListenerContainer redisMessageListenerContainer = new RedisMessageListenerContainer();
        redisMessageListenerContainer.setConnectionFactory(lettuceConnectionFactory);
        redisMessageListenerContainer.setTaskExecutor(Runnable::run);
        redisMessageListenerContainer.setSubscriptionExecutor(Thread::startVirtualThread);
        redisMessageListenerContainer.afterPropertiesSet();
        redisMessageListenerContainer.start();
        RedisRoomSubscriber redisRoomSubscriber = new RedisRoomSubscriber(
                redisMessageListenerContainer, (roomId, task) -> task.run(), JsonMapper.builder().build());
        RoomAudienceService roomAudienceService = new RoomAudienceService(redisRoomSubscriber);
        try {
            UUID room = UUID.randomUUID();
            byte[] channel = (RoomMessageChannel.of(room)).getBytes(StandardCharsets.UTF_8);
            try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
                CountDownLatch start = new CountDownLatch(1);
                Future<Boolean> first = executor.submit(() -> {
                    start.await();
                    return roomAudienceService.join(binding(room), authenticating("a"), TIMEOUT);
                });
                Future<Boolean> second = executor.submit(() -> {
                    start.await();
                    return roomAudienceService.join(binding(room), authenticating("b"), TIMEOUT);
                });
                start.countDown();
                assertTrue(first.get(6, TimeUnit.SECONDS));
                assertTrue(second.get(6, TimeUnit.SECONDS));
            }
            assertEquals(2, roomAudienceService.getConnectionCount(room));
            try (RedisConnection connection = lettuceConnectionFactory.getConnection()) {
                assertEquals(1L, connection.publish(channel, new byte[0]));
                roomAudienceService.leave(room, "a");
                assertEquals(1, roomAudienceService.getConnectionCount(room));
                assertEquals(1L, connection.publish(channel, new byte[0]));
                roomAudienceService.leave(room, "b");
                assertTrue(roomAudienceService.isEmpty(room));
                awaitUntil(() -> connection.publish(channel, new byte[0]) == 0L, Duration.ofSeconds(3));
            }
        } finally {
            roomAudienceService.shutdown();
            redisRoomSubscriber.shutdown();
            redisMessageListenerContainer.destroy();
            lettuceConnectionFactory.destroy();
        }
    }

    /** 并发进房共享确认，只有认证响应已写出的成员接收广播。 */
    @Test
    void concurrentJoinsToSameRoomShareOneSubscriptionAndBroadcastOnlyReady() throws Exception {
        FakeContainer fakeContainer = new FakeContainer();
        fakeContainer.holdSubscribe = new CountDownLatch(1);
        RoomAudienceService roomAudienceService = createService(fakeContainer);
        try {
            UUID room = UUID.randomUUID();
            WebSocketConnection first = authenticating("first");
            WebSocketConnection second = authenticating("second");
            try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
                Future<Boolean> f1 = executor.submit(() -> roomAudienceService.join(binding(room), first, TIMEOUT));
                assertTrue(fakeContainer.subscribeStarted.await(2, TimeUnit.SECONDS));
                Future<Boolean> f2 = executor.submit(() -> roomAudienceService.join(binding(room), second, TIMEOUT));
                awaitUntil(() -> roomAudienceService.getConnectionCount(room) == 2, Duration.ofSeconds(2));

                fakeContainer.holdSubscribe.countDown();
                assertTrue(f1.get(2, TimeUnit.SECONDS));
                assertTrue(f2.get(2, TimeUnit.SECONDS));
            }
            assertEquals(1, fakeContainer.adds.get());

            // 只有 READY 的连接能收到消息，JOINED 连接丢弃弹幕。
            assertTrue(first.markReady());
            fakeContainer.publish(room, "{\"id\":1}");
            assertEquals(1, first.messageSnapshot().size());
            assertTrue(second.messageSnapshot().isEmpty());
            first.markClosed();
            second.markClosed();
            roomAudienceService.leave(room, "first");
            roomAudienceService.leave(room, "second");
            awaitUntil(() -> fakeContainer.removes.get() == 1, Duration.ofSeconds(2));
        } finally {
            roomAudienceService.shutdown();
        }
    }

    /** 阻塞一个频道的注册，验证另一房间可以独立完成进房。 */
    @Test
    void differentRoomsNeverBlockEachOther() throws Exception {
        FakeContainer fakeContainer = new FakeContainer();
        UUID slowRoom = new UUID(0, 1);
        UUID fastRoom = new UUID(0, 2);
        fakeContainer.blockedChannel = RoomMessageChannel.of(slowRoom);
        fakeContainer.holdSubscribe = new CountDownLatch(1);
        RoomAudienceService roomAudienceService = createService(fakeContainer);
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<Boolean> slowJoin = executor.submit(() -> roomAudienceService.join(binding(slowRoom), authenticating("slow"), TIMEOUT));
            assertTrue(fakeContainer.subscribeStarted.await(2, TimeUnit.SECONDS));
            Future<Boolean> fastJoin = executor.submit(() -> roomAudienceService.join(binding(fastRoom), authenticating("fast"), TIMEOUT));
            assertTrue(fastJoin.get(1, TimeUnit.SECONDS));
            assertFalse(slowJoin.isDone());
            fakeContainer.holdSubscribe.countDown();
            assertTrue(slowJoin.get(2, TimeUnit.SECONDS));
        } finally {
            fakeContainer.holdSubscribe.countDown();
            roomAudienceService.shutdown();
        }
    }

    /** 注册异常应唤醒等待者并允许清除成员。 */
    @Test
    void failedSubscriptionFailsFastAndCleansUpOnLeave() throws Exception {
        FakeContainer fakeContainer = new FakeContainer();
        fakeContainer.failSubscribe = true;
        RoomAudienceService roomAudienceService = createService(fakeContainer);
        try {
            UUID room = UUID.randomUUID();
            WebSocketConnection conn = authenticating("a");
            assertThrows(RoomSubscribeException.class, () -> roomAudienceService.join(binding(room), conn, TIMEOUT));
            conn.markClosed();
            roomAudienceService.leave(room, "a");
            assertTrue(roomAudienceService.isEmpty(room));
            assertFalse(roomAudienceService.hasActiveSubscription(room));
        } finally {
            roomAudienceService.shutdown();
        }
    }

    /** 不发送频道确认，验证等待超时后可以离房退订。 */
    @Test
    void subscriptionTimeoutThrowsAndAllowsCleanup() {
        FakeContainer fakeContainer = new FakeContainer();
        fakeContainer.autoConfirm = false;
        RoomAudienceService roomAudienceService = createService(fakeContainer);
        try {
            UUID room = UUID.randomUUID();
            WebSocketConnection conn = authenticating("a");
            assertThrows(RoomSubscribeException.class, () -> roomAudienceService.join(binding(room), conn, Duration.ofMillis(100)));
            conn.markClosed();
            roomAudienceService.leave(room, "a");
            awaitUntil(() -> fakeContainer.removes.get() == 1, Duration.ofSeconds(2));
        } finally {
            roomAudienceService.shutdown();
        }
    }

    /** 未确认的空房应立即退出，新成员需要新订阅。 */
    @Test
    void unconfirmedEmptyRoomIsNotReused() {
        FakeContainer fakeContainer = new FakeContainer();
        fakeContainer.autoConfirm = false;
        RoomAudienceService roomAudienceService = createService(fakeContainer);
        UUID room = UUID.randomUUID();
        try {
            WebSocketConnection first = authenticating("a");
            assertThrows(RoomSubscribeException.class, () -> roomAudienceService.join(binding(room), first, Duration.ofMillis(80)));
            first.markClosed();
            roomAudienceService.leave(room, "a");
            fakeContainer.autoConfirm = true;
            assertTrue(roomAudienceService.join(binding(room), authenticating("b"), TIMEOUT));
            assertEquals(2, fakeContainer.adds.get());
            assertEquals(1, fakeContainer.removes.get());
        } finally {
            roomAudienceService.shutdown();
        }
    }

    /** 首位观众在注册中断开，同房间等待者也必须明确失败，不能永久挂起。 */
    @Test
    void interruptedRegistrationFailsFollowersAndAllowsRejoin() throws Exception {
        FakeContainer fakeContainer = new FakeContainer();
        fakeContainer.holdSubscribe = new CountDownLatch(1);
        RoomAudienceService roomAudienceService = createService(fakeContainer);
        UUID room = UUID.randomUUID();
        WebSocketConnection first = authenticating("first");
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            first.start(() -> {
                try {
                    roomAudienceService.join(binding(room), first, TIMEOUT);
                } catch (RoomSubscribeException expected) {
                    // 注册被关闭事件打断。
                } finally {
                    roomAudienceService.leave(room, "first");
                }
            });
            assertTrue(fakeContainer.subscribeStarted.await(2, TimeUnit.SECONDS));
            assertSame(first.worker(), fakeContainer.registrationThread);
            Future<Boolean> follower = executor.submit(() ->
                    roomAudienceService.join(binding(room), authenticating("second"), TIMEOUT));
            awaitUntil(() -> roomAudienceService.getConnectionCount(room) == 2, Duration.ofSeconds(2));
            first.close();
            assertTrue(first.worker().join(Duration.ofSeconds(2)));
            var failure = assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> follower.get(1, TimeUnit.SECONDS));
            assertInstanceOf(RoomSubscribeException.class, failure.getCause());
            roomAudienceService.leave(room, "second");
            fakeContainer.holdSubscribe.countDown();
            assertTrue(roomAudienceService.join(binding(room), authenticating("third"), TIMEOUT));
            assertEquals(2, fakeContainer.adds.get());
        } finally {
            fakeContainer.holdSubscribe.countDown();
            roomAudienceService.shutdown();
        }
    }

    /** 最后一人离开立即退订，再次进入应取得新的频道监听器。 */
    @Test
    void rejoinAfterLastLeaveCreatesFreshSubscription() {
        FakeContainer fakeContainer = new FakeContainer();
        RoomAudienceService roomAudienceService = createService(fakeContainer);
        UUID room = UUID.randomUUID();
        try {
            assertTrue(roomAudienceService.join(binding(room), authenticating("a"), TIMEOUT));
            MessageListener previous = fakeContainer.lastAddedListener;
            roomAudienceService.leave(room, "a");
            assertEquals(1, fakeContainer.removes.get());
            assertTrue(roomAudienceService.join(binding(room), authenticating("b"), TIMEOUT));
            assertNotSame(previous, fakeContainer.lastAddedListener);
            assertEquals(2, fakeContainer.adds.get());
        } finally {
            roomAudienceService.shutdown();
        }
    }

    /** 退订期间加入的观众等待旧房移除后再建立新订阅。 */
    @Test
    void joinDuringRetiringAutomaticallyResubscribesAfterUnsubscribeFinishes() throws Exception {
        FakeContainer fakeContainer = new FakeContainer();
        fakeContainer.holdUnsubscribe = new CountDownLatch(1);
        RoomAudienceService roomAudienceService = createService(fakeContainer);
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            UUID room = UUID.randomUUID();
            assertTrue(roomAudienceService.join(binding(room), authenticating("a"), TIMEOUT));
            Future<?> leaving = executor.submit(() -> roomAudienceService.leave(room, "a"));
            assertTrue(fakeContainer.unsubscribeStarted.await(2, TimeUnit.SECONDS));

            // 退订正在执行期间，新人加入并等待。
            Future<Boolean> secondJoin = executor.submit(() -> roomAudienceService.join(binding(room), authenticating("b"), TIMEOUT));
            // 退订中的旧房间不再接受登记，等待它退出后再创建新房间。
            assertFalse(secondJoin.isDone());
            assertTrue(roomAudienceService.isEmpty(room));

            // 放行退订后，房间应自动重新发起新订阅并唤醒新人。
            fakeContainer.holdUnsubscribe.countDown();
            leaving.get(2, TimeUnit.SECONDS);
            assertTrue(secondJoin.get(2, TimeUnit.SECONDS));
            assertEquals(2, fakeContainer.adds.get());
            assertEquals(1, fakeContainer.removes.get());
        } finally {
            fakeContainer.holdUnsubscribe.countDown();
            roomAudienceService.shutdown();
        }
    }

    /** 退订失败残留的旧回调不能确认新一代房间。 */
    @Test
    void staleConfirmationFromOldSubscriptionIsIgnoredAfterUnsubscribeFailure() throws Exception {
        FakeContainer fakeContainer = new FakeContainer();
        fakeContainer.failUnsubscribe = true;
        RoomAudienceService roomAudienceService = createService(fakeContainer);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            UUID room = UUID.randomUUID();
            assertTrue(roomAudienceService.join(binding(room), authenticating("a"), TIMEOUT));
            MessageListener oldListener = fakeContainer.lastAddedListener;
            roomAudienceService.leave(room, "a");
            awaitUntil(() -> fakeContainer.removes.get() == 2, Duration.ofSeconds(2));

            // 退订虽然抛异常，但房间仍能继续新订阅；新订阅暂不自动确认。
            fakeContainer.autoConfirm = false;
            WebSocketConnection second = authenticating("b");
            Future<Boolean> secondJoin = executor.submit(() -> roomAudienceService.join(binding(room), second, TIMEOUT));
            awaitUntil(() -> fakeContainer.adds.get() == 2, Duration.ofSeconds(2));

            // 旧监听器发来迟到确认，不能把新订阅误标为就绪。
            String channel = RoomMessageChannel.of(room);
            ((SubscriptionListener) oldListener).onChannelSubscribed(channel.getBytes(StandardCharsets.UTF_8), 1);
            Thread.sleep(60);
            assertFalse(secondJoin.isDone());

            // 只有新监听器确认才放行。
            ((SubscriptionListener) fakeContainer.lastAddedListener)
                    .onChannelSubscribed(channel.getBytes(StandardCharsets.UTF_8), 1);
            assertTrue(secondJoin.get(2, TimeUnit.SECONDS));
            // 旧监听器仍留在容器里，广播一次也只能收到一条弹幕。
            assertTrue(second.markReady());
            fakeContainer.publish(room, "{\"id\":1}");
            assertEquals(1, second.messageSnapshot().size());
        } finally {
            roomAudienceService.shutdown();
        }
    }

    /** 停机时释放仍有观众的房间，验证首次移除失败后再次尝试。 */
    @Test
    void shutdownRetriesFailedRemoval() throws Exception {
        FakeContainer fakeContainer = new FakeContainer();
        fakeContainer.failFirstRemoval = true;
        RoomAudienceService roomAudienceService = createService(fakeContainer);
        UUID room = UUID.randomUUID();
        assertTrue(roomAudienceService.join(binding(room), authenticating("a"), TIMEOUT));
        assertSame(Thread.currentThread(), fakeContainer.registrationThread);
        roomAudienceService.shutdown();
        assertEquals(2, fakeContainer.removes.get());
        assertTrue(fakeContainer.listenersByChannel.get(RoomMessageChannel.of(room)).isEmpty());
    }

    /** 模拟订阅断线，重新确认前不得放行新观众。 */
    @Test
    void connectionLostRevokesReadinessUntilResubscribeConfirms() throws Exception {
        FakeContainer fakeContainer = new FakeContainer();
        RedisRoomSubscriber redisRoomSubscriber = new RedisRoomSubscriber(
                fakeContainer, (roomId, task) -> task.run(), JsonMapper.builder().build());
        RoomAudienceService roomAudienceService = new RoomAudienceService(redisRoomSubscriber);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            UUID room = UUID.randomUUID();
            assertTrue(roomAudienceService.join(binding(room), authenticating("a"), TIMEOUT));
            MessageListener messageListener = fakeContainer.lastAddedListener;

            // 模拟 Pub/Sub 连接断开：撤销就绪状态。
            redisRoomSubscriber.notifyConnectionLost();
            assertFalse(roomAudienceService.hasActiveSubscription(room));

            // 断线期间新人加入，必须等待重新订阅确认。
            Future<Boolean> secondJoin = executor.submit(() -> roomAudienceService.join(binding(room), authenticating("b"), TIMEOUT));
            Thread.sleep(60);
            assertFalse(secondJoin.isDone());

            // 模拟重连后容器重新确认该频道。
            String channel = RoomMessageChannel.of(room);
            ((SubscriptionListener) messageListener).onChannelSubscribed(channel.getBytes(StandardCharsets.UTF_8), 1);
            assertTrue(secondJoin.get(2, TimeUnit.SECONDS));
            assertEquals(1, fakeContainer.adds.get());
        } finally {
            roomAudienceService.shutdown();
            redisRoomSubscriber.shutdown();
        }
    }

    /** 暂停弹幕分发，断线前排队的消息不能在重连后被当作新消息交付。 */
    @Test
    void reconnectDropsMessagesQueuedByPreviousConnection() {
        FakeContainer fakeContainer = new FakeContainer();
        var pending = new java.util.ArrayDeque<Runnable>();
        RedisRoomSubscriber redisRoomSubscriber = new RedisRoomSubscriber(
                fakeContainer, (roomId, task) -> pending.add(task), JsonMapper.builder().build());
        RoomAudienceService roomAudienceService = new RoomAudienceService(redisRoomSubscriber);
        UUID room = UUID.randomUUID();
        WebSocketConnection connection = authenticating("a");
        try {
            assertTrue(roomAudienceService.join(binding(room), connection, TIMEOUT));
            assertTrue(connection.markReady());
            fakeContainer.publish(room, "{\"tag\":\"old\"}");
            redisRoomSubscriber.notifyConnectionLost();
            assertFalse(roomAudienceService.hasActiveSubscription(room));
            SubscriptionListener listener = (SubscriptionListener) fakeContainer.lastAddedListener;
            listener.onChannelSubscribed(RoomMessageChannel.of(room).getBytes(StandardCharsets.UTF_8), 1);
            assertTrue(roomAudienceService.hasActiveSubscription(room));
            fakeContainer.publish(room, "{\"tag\":\"new\"}");
            pending.forEach(Runnable::run);
            assertEquals(List.of("{\"tag\":\"new\"}"), connection.messageSnapshot());
        } finally {
            roomAudienceService.shutdown();
            redisRoomSubscriber.shutdown();
        }
    }

    /** 断线后即使没有新观众进房，超过确认期限也必须关闭现有连接并注销频道。 */
    @Test
    void lostSubscriptionExpiresWithoutNewJoins() {
        FakeContainer fakeContainer = new FakeContainer();
        RedisRoomSubscriber redisRoomSubscriber = new RedisRoomSubscriber(
                fakeContainer, (roomId, task) -> task.run(), JsonMapper.builder().build());
        RoomAudienceService roomAudienceService = new RoomAudienceService(redisRoomSubscriber);
        UUID room = UUID.randomUUID();
        WebSocketConnection connection = authenticating("a");
        try {
            assertTrue(roomAudienceService.join(binding(room), connection, TIMEOUT));
            assertTrue(connection.markReady());
            redisRoomSubscriber.notifyConnectionLost();
            fakeContainer.publish(room, "{\"tag\":\"offline\"}");
            assertTrue(connection.messageSnapshot().isEmpty());
            awaitUntil(() -> roomAudienceService.isEmpty(room), Duration.ofSeconds(8));
            assertTrue(connection.isClosed());
            assertEquals(1, fakeContainer.removes.get());
        } finally {
            roomAudienceService.shutdown();
            redisRoomSubscriber.shutdown();
        }
    }

    /** 让最后一人离开与新成员登记竞争，验证新成员仍有有效订阅。 */
    @Test
    void lastLeaveRacingWithJoinKeepsNewConnectionSubscribed() throws Exception {
        FakeContainer fakeContainer = new FakeContainer();
        RoomAudienceService roomAudienceService = createService(fakeContainer);
        UUID room = UUID.randomUUID();
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            for (int i = 0; i < 100; i++) {
                assertTrue(roomAudienceService.join(binding(room), authenticating("old"), TIMEOUT));
                CountDownLatch start = new CountDownLatch(1);
                Future<?> leave = executor.submit(() -> {
                    start.await();
                    roomAudienceService.leave(room, "old");
                    return null;
                });
                Future<Boolean> join = executor.submit(() -> {
                    start.await();
                    return roomAudienceService.join(binding(room), authenticating("new"), TIMEOUT);
                });
                start.countDown();
                leave.get(2, TimeUnit.SECONDS);
                assertTrue(join.get(2, TimeUnit.SECONDS));
                assertEquals(1, roomAudienceService.getConnectionCount(room));
                assertEquals("new", roomAudienceService.snapshot(room).getFirst().connectionId());
                assertTrue(roomAudienceService.hasActiveSubscription(room));

                roomAudienceService.leave(room, "new");
                awaitUntil(() -> !roomAudienceService.hasActiveSubscription(room), Duration.ofSeconds(2));
            }
        } finally {
            roomAudienceService.shutdown();
        }
    }

    /** 保留真实 Redis 监听适配，替换底层容器以控制事件时序。 */
    private static RoomAudienceService createService(FakeContainer fakeContainer) {
        return new RoomAudienceService(new RedisRoomSubscriber(
                fakeContainer, (roomId, task) -> task.run(), JsonMapper.builder().build()));
    }

    /** 构造指向指定房间的已兑换身份。 */
    private static RoomTicketBinding binding(UUID room) {
        return new RoomTicketBinding(1L, UUID.randomUUID(), room);
    }

    /** 构造已交首帧但尚未绑定房间的连接。 */
    private static WebSocketConnection authenticating(String id) {
        WebSocketTransport webSocketTransport = (WebSocketTransport) Proxy.newProxyInstance(
                WebSocketTransport.class.getClassLoader(),
                new Class<?>[] { WebSocketTransport.class },
                (proxy, method, args) -> switch (method.getName()) {
                    case "connectionId" -> id;
                    case "isOpen" -> true;
                    default -> null;
                }
        );
        WebSocketConnection connection = new WebSocketConnection(
                webSocketTransport, 100, Duration.ofSeconds(5)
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
        volatile Thread registrationThread;
        /** 只让首次移除失败，检查有限重试。 */
        volatile boolean failFirstRemoval;
        /** 注入指定订阅操作的异常。 */
        volatile boolean failSubscribe;
        /** 注入指定订阅操作的异常。 */
        volatile boolean failUnsubscribe;

        /** 按测试开关控制注册阻塞、失败和确认顺序。 */
        @Override
        public void addMessageListener(MessageListener messageListener, Topic topic) {
            registrationThread = Thread.currentThread();
            adds.incrementAndGet();
            lastAddedListener = messageListener;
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
            listenersByChannel.computeIfAbsent(channel, k -> new CopyOnWriteArrayList<>()).add(messageListener);
            if (autoConfirm && messageListener instanceof SubscriptionListener subscriptionListener) {
                subscriptionListener.onChannelSubscribed(channel.getBytes(StandardCharsets.UTF_8), 1);
            }
        }

        /** 模拟退订时的阻塞和异常，并记录移除次数。 */
        @Override
        public void removeMessageListener(MessageListener messageListener, Topic topic) {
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
                list.remove(messageListener);
            }
        }

        /** 向指定频道的监听器投递模拟消息。 */
        void publish(UUID roomId, String payload) {
            String channel = RoomMessageChannel.of(roomId);
            List<MessageListener> list = listenersByChannel.getOrDefault(channel, List.of());
            byte[] channelBytes = channel.getBytes(StandardCharsets.UTF_8);
            byte[] bodyBytes = payload.getBytes(StandardCharsets.UTF_8);
            for (MessageListener messageListener : list) {
                messageListener.onMessage(new DefaultMessage(channelBytes, bodyBytes), null);
            }
        }
    }
}
