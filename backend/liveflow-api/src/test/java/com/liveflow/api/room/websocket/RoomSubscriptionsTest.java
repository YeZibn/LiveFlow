package com.liveflow.api.room.websocket;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.SubscriptionListener;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.data.redis.listener.Topic;
import org.springframework.web.socket.WebSocketSession;
import tools.jackson.databind.json.JsonMapper;

class RoomSubscriptionsTest {
    @Test
    @EnabledIfEnvironmentVariable(named = "LIVEFLOW_SUBSCRIPTION_REDIS_TEST", matches = "true")
    void realRedisConfirmsSharedSubscriptionAndUnsubscribe() throws Exception {
        LettuceConnectionFactory factory = new LettuceConnectionFactory("127.0.0.1", 6379);
        factory.afterPropertiesSet();
        factory.start();
        RedisMessageListenerContainer redis = new RedisMessageListenerContainer();
        redis.setConnectionFactory(factory);
        redis.afterPropertiesSet();
        redis.start();
        try {
            RoomSubscriptions subscriptions = new RoomSubscriptions(redis, new RoomConnections());
            UUID room = UUID.randomUUID();
            byte[] channel = ("liveflow:room:messages:" + room).getBytes(StandardCharsets.UTF_8);
            WebSocketSession a = socket("a"), b = socket("b");
            assertTrue(subscriptions.join(room, authenticated(a)));
            assertTrue(subscriptions.join(room, authenticated(b)));
            try (RedisConnection connection = factory.getConnection()) {
                assertEquals(1L, connection.publish(channel, new byte[0]));
                subscriptions.leave(room, "a");
                assertEquals(1L, connection.publish(channel, new byte[0]));
                subscriptions.leave(room, "b");
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                long receivers;
                do {
                    receivers = connection.publish(channel, new byte[0]);
                    if (receivers != 0) Thread.sleep(10);
                } while (receivers != 0 && System.nanoTime() < deadline);
                assertEquals(0L, receivers);
            }
        } finally {
            redis.destroy();
            factory.destroy();
        }
    }

    @Test
    void sharesSubscriptionUntilLastConnectionLeaves() {
        FakeContainer redis = new FakeContainer();
        RoomConnections connections = new RoomConnections();
        RoomSubscriptions subscriptions = new RoomSubscriptions(redis, connections);
        UUID room = UUID.randomUUID();
        WebSocketSession a = socket("a"), b = socket("b");
        assertTrue(subscriptions.join(room, authenticated(a)));
        assertTrue(subscriptions.join(room, authenticated(b)));
        assertEquals(1, redis.adds.get());
        subscriptions.leave(room, "a");
        assertEquals(0, redis.removes.get());
        subscriptions.leave(room, "b");
        subscriptions.leave(room, "b");
        assertEquals(1, redis.removes.get());
        assertTrue(connections.snapshot(room).isEmpty());
    }

    @Test
    void failedSubscriptionDoesNotRegisterConnection() {
        FakeContainer redis = new FakeContainer();
        redis.fail = true;
        RoomConnections connections = new RoomConnections();
        RoomSubscriptions subscriptions = new RoomSubscriptions(redis, connections);
        WebSocketSession socket = socket("a");
        UUID room = UUID.randomUUID();
        assertThrows(IllegalStateException.class, () -> subscriptions.join(room, authenticated(socket)));
        assertTrue(connections.snapshot(room).isEmpty());
        assertEquals(1, redis.removes.get());
    }

    @Test
    void closedDuringSubscriptionIsNotRegisteredAndSubscriptionIsRemoved() throws Exception {
        FakeContainer redis = new FakeContainer();
        redis.proceed = new CountDownLatch(1);
        RoomConnections connections = new RoomConnections();
        RoomSubscriptions subscriptions = new RoomSubscriptions(redis, connections);
        WebSocketSession socket = socket("a");
        WebSocketConnection pending = authenticated(socket);
        UUID room = UUID.randomUUID();
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<Boolean> result = executor.submit(() -> subscriptions.join(room, pending));
            assertTrue(redis.started.await(1, TimeUnit.SECONDS));
            pending.markClosed();
            redis.proceed.countDown();
            assertFalse(result.get(2, TimeUnit.SECONDS));
        }
        assertTrue(connections.snapshot(room).isEmpty());
        assertEquals(1, redis.removes.get());
    }

    @Test
    void differentStripesCanJoinWhileAnotherRoomIsSubscribing() throws Exception {
        BlockingContainer redis = new BlockingContainer();
        RoomConnections connections = new RoomConnections();
        RoomSubscriptions subscriptions = new RoomSubscriptions(redis, connections);
        UUID slowRoom = new UUID(0, 1);
        UUID otherRoom = new UUID(0, 2);
        redis.blockedChannel = "liveflow:room:messages:" + slowRoom;
        WebSocketSession slow = socket("slow"), other = socket("other");
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<Boolean> slowJoin = executor.submit(() -> subscriptions.join(slowRoom, authenticated(slow)));
            try {
                assertTrue(redis.started.await(1, TimeUnit.SECONDS));
                Future<Boolean> otherJoin = executor.submit(() -> subscriptions.join(otherRoom, authenticated(other)));
                assertTrue(otherJoin.get(1, TimeUnit.SECONDS));
                assertFalse(slowJoin.isDone());
            } finally {
                redis.proceed.countDown();
            }
            assertTrue(slowJoin.get(2, TimeUnit.SECONDS));
        }
        assertEquals(1, connections.snapshot(slowRoom).size());
        assertEquals(1, connections.snapshot(otherRoom).size());
    }

    @Test
    void concurrentJoinsToSameRoomShareOneSubscription() throws Exception {
        BlockingContainer redis = new BlockingContainer();
        RoomConnections connections = new RoomConnections();
        RoomSubscriptions subscriptions = new RoomSubscriptions(redis, connections);
        UUID room = new UUID(0, 1);
        redis.blockedChannel = "liveflow:room:messages:" + room;
        WebSocketSession first = socket("first"), second = socket("second");
        CountDownLatch secondStarted = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<Boolean> firstJoin = executor.submit(() -> subscriptions.join(room, authenticated(first)));
            try {
                assertTrue(redis.started.await(1, TimeUnit.SECONDS));
                Future<Boolean> secondJoin = executor.submit(() -> {
                    secondStarted.countDown();
                    return subscriptions.join(room, authenticated(second));
                });
                assertTrue(secondStarted.await(1, TimeUnit.SECONDS));
                redis.proceed.countDown();
                assertTrue(firstJoin.get(2, TimeUnit.SECONDS));
                assertTrue(secondJoin.get(2, TimeUnit.SECONDS));
            } finally {
                redis.proceed.countDown();
            }
        }
        assertEquals(1, redis.adds.get());
        assertEquals(2, connections.snapshot(room).size());
    }

    @Test
    void lastLeaveRacingWithJoinKeepsNewConnectionSubscribed() throws Exception {
        FakeContainer redis = new FakeContainer();
        RoomConnections connections = new RoomConnections();
        RoomSubscriptions subscriptions = new RoomSubscriptions(redis, connections);
        UUID room = UUID.randomUUID();
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            for (int i = 0; i < 200; i++) {
                WebSocketSession oldSocket = socket("old"), newSocket = socket("new");
                assertTrue(subscriptions.join(room, authenticated(oldSocket)));
                CountDownLatch start = new CountDownLatch(1);
                Future<Object> leave = executor.submit(() -> { start.await(); subscriptions.leave(room, "old"); return null; });
                Future<Boolean> join = executor.submit(() -> { start.await(); return subscriptions.join(room, authenticated(newSocket)); });
                start.countDown();
                leave.get(2, TimeUnit.SECONDS);
                assertTrue(join.get(2, TimeUnit.SECONDS));
                assertEquals(1, connections.snapshot(room).size());
                assertEquals("new", connections.snapshot(room).getFirst().connectionId());
                assertEquals(1, redis.adds.get() - redis.removes.get());
                subscriptions.leave(room, "new");
                assertEquals(redis.adds.get(), redis.removes.get());
            }
        }
    }

    private static WebSocketConnection authenticated(WebSocketSession socket) {
        WebSocketConnection pending = new WebSocketConnection(socket, Duration.ofSeconds(5), 100, JsonMapper.builder().build(), 30, Duration.ofMillis(30), ignored -> {}, ignored -> {});
        assertTrue(pending.tryBeginAuthentication());
        assertTrue(pending.tryCompleteAuthentication());
        return pending;
    }

    private static WebSocketSession socket(String id) {
        return (WebSocketSession) Proxy.newProxyInstance(WebSocketSession.class.getClassLoader(),
                new Class<?>[] {WebSocketSession.class}, (proxy, method, args) ->
                        method.getName().equals("getId") ? id : null);
    }

    private static class FakeContainer extends RedisMessageListenerContainer {
        final AtomicInteger adds = new AtomicInteger();
        final AtomicInteger removes = new AtomicInteger();
        final CountDownLatch started = new CountDownLatch(1);
        volatile CountDownLatch proceed;
        volatile boolean fail;

        @Override public void addMessageListener(MessageListener listener, Topic topic) {
            adds.incrementAndGet();
            started.countDown();
            if (fail) throw new IllegalStateException("Redis unavailable");
            try {
                if (proceed != null) proceed.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            ((SubscriptionListener) listener).onChannelSubscribed(topic.getTopic().getBytes(StandardCharsets.UTF_8), 1);
        }

        @Override public void removeMessageListener(MessageListener listener, Topic topic) {
            removes.incrementAndGet();
        }
    }

    private static final class BlockingContainer extends RedisMessageListenerContainer {
        final AtomicInteger adds = new AtomicInteger();
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch proceed = new CountDownLatch(1);
        String blockedChannel;

        @Override public void addMessageListener(MessageListener listener, Topic topic) {
            adds.incrementAndGet();
            if (topic.getTopic().equals(blockedChannel)) {
                started.countDown();
                try {
                    if (!proceed.await(2, TimeUnit.SECONDS)) throw new IllegalStateException("test timeout");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            ((SubscriptionListener) listener).onChannelSubscribed(topic.getTopic().getBytes(StandardCharsets.UTF_8), 1);
        }
    }
}
