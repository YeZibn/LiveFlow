package com.liveflow.api.room.websocket.room;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.api.room.websocket.connection.RecordingConnectionListener;
import com.liveflow.api.room.websocket.connection.WebSocketConnection;
import com.liveflow.api.room.websocket.subscription.RedisRoomSubscriptionManager;
import com.liveflow.core.room.ticket.model.RoomTicketBinding;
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

class RoomManagerTest {
    @Test
    @EnabledIfEnvironmentVariable(named = "LIVEFLOW_SUBSCRIPTION_REDIS_TEST", matches = "true")
    void realRedisConfirmsSharedSubscriptionAndUnsubscribe() throws Exception {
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
        try {
            RoomMemberRegistry members = new RoomMemberRegistry();
            RoomManager roomManager = createManager(redis, members);
            UUID room = UUID.randomUUID();
            byte[] channel = ("liveflow:room:messages:" + room).getBytes(StandardCharsets.UTF_8);
            WebSocketSession a = socket("a"), b = socket("b");
            // 真实 Redis 下并发加入同一房间，两条连接应共享一份订阅。
            try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
                CountDownLatch start = new CountDownLatch(1);
                Future<Boolean> first = executor.submit(() -> {
                    start.await();
                    return roomManager.join(room, authenticated(a, room));
                });
                Future<Boolean> second = executor.submit(() -> {
                    start.await();
                    return roomManager.join(room, authenticated(b, room));
                });
                start.countDown();
                assertTrue(first.get(6, TimeUnit.SECONDS));
                assertTrue(second.get(6, TimeUnit.SECONDS));
            }
            assertEquals(2, members.getConnectionCount(room));
            try (RedisConnection connection = factory.getConnection()) {
                assertEquals(1L, connection.publish(channel, new byte[0]));
                roomManager.leave(room, "a");
                assertEquals(1, members.getConnectionCount(room));
                assertEquals(1L, connection.publish(channel, new byte[0]));
                roomManager.leave(room, "b");
                assertTrue(members.isEmpty(room));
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
        RoomMemberRegistry connections = new RoomMemberRegistry();
        RoomManager roomManager = createManager(redis, connections);
        UUID room = UUID.randomUUID();
        WebSocketSession a = socket("a"), b = socket("b");
        assertTrue(roomManager.join(room, authenticated(a, room)));
        assertTrue(roomManager.join(room, authenticated(b, room)));
        assertEquals(1, redis.adds.get());
        roomManager.leave(room, "a");
        assertEquals(0, redis.removes.get());
        roomManager.leave(room, "b");
        roomManager.leave(room, "b");
        assertEquals(1, redis.removes.get());
        assertTrue(connections.snapshot(room).isEmpty());
    }

    @Test
    void failedSubscriptionDoesNotRegisterConnection() {
        FakeContainer redis = new FakeContainer();
        redis.fail = true;
        RoomMemberRegistry connections = new RoomMemberRegistry();
        RoomManager roomManager = createManager(redis, connections);
        WebSocketSession socket = socket("a");
        UUID room = UUID.randomUUID();
        assertThrows(IllegalStateException.class, () -> roomManager.join(room, authenticated(socket, room)));
        assertTrue(connections.snapshot(room).isEmpty());
        assertEquals(1, redis.removes.get());
    }

    @Test
    void closedDuringSubscriptionIsNotRegisteredAndSubscriptionIsRemoved() throws Exception {
        FakeContainer redis = new FakeContainer();
        redis.proceed = new CountDownLatch(1);
        RoomMemberRegistry connections = new RoomMemberRegistry();
        RoomManager roomManager = createManager(redis, connections);
        WebSocketSession socket = socket("a");
        UUID room = UUID.randomUUID();
        WebSocketConnection pending = authenticated(socket, room);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<Boolean> result = executor.submit(() -> roomManager.join(room, pending));
            assertTrue(redis.started.await(1, TimeUnit.SECONDS));
            pending.markClosed();
            redis.proceed.countDown();
            assertFalse(result.get(2, TimeUnit.SECONDS));
            assertEquals(room, pending.roomId());
            assertNull(pending.joinedRoomId());
        }
        assertTrue(connections.snapshot(room).isEmpty());
        assertEquals(1, redis.removes.get());
    }

    @Test
    void differentStripesCanJoinWhileAnotherRoomIsSubscribing() throws Exception {
        BlockingContainer redis = new BlockingContainer();
        RoomMemberRegistry connections = new RoomMemberRegistry();
        RoomManager roomManager = createManager(redis, connections);
        UUID slowRoom = new UUID(0, 1);
        UUID otherRoom = new UUID(0, 2);
        redis.blockedChannel = "liveflow:room:messages:" + slowRoom;
        WebSocketSession slow = socket("slow"), other = socket("other");
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<Boolean> slowJoin = executor.submit(() -> roomManager.join(slowRoom, authenticated(slow, slowRoom)));
            try {
                assertTrue(redis.started.await(1, TimeUnit.SECONDS));
                Future<Boolean> otherJoin = executor.submit(() -> roomManager.join(otherRoom, authenticated(other, otherRoom)));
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
        RoomMemberRegistry connections = new RoomMemberRegistry();
        RoomManager roomManager = createManager(redis, connections);
        UUID room = new UUID(0, 1);
        redis.blockedChannel = "liveflow:room:messages:" + room;
        WebSocketSession first = socket("first"), second = socket("second");
        CountDownLatch secondStarted = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<Boolean> firstJoin = executor.submit(() -> roomManager.join(room, authenticated(first, room)));
            try {
                assertTrue(redis.started.await(1, TimeUnit.SECONDS));
                Future<Boolean> secondJoin = executor.submit(() -> {
                    secondStarted.countDown();
                    return roomManager.join(room, authenticated(second, room));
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
        RoomMemberRegistry connections = new RoomMemberRegistry();
        RoomManager roomManager = createManager(redis, connections);
        UUID room = UUID.randomUUID();
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            for (int i = 0; i < 200; i++) {
                WebSocketSession oldSocket = socket("old"), newSocket = socket("new");
                assertTrue(roomManager.join(room, authenticated(oldSocket, room)));
                CountDownLatch start = new CountDownLatch(1);
                Future<Object> leave = executor.submit(() -> { start.await(); roomManager.leave(room, "old"); return null; });
                Future<Boolean> join = executor.submit(() -> { start.await(); return roomManager.join(room, authenticated(newSocket, room)); });
                start.countDown();
                leave.get(2, TimeUnit.SECONDS);
                assertTrue(join.get(2, TimeUnit.SECONDS));
                assertEquals(1, connections.snapshot(room).size());
                assertEquals("new", connections.snapshot(room).getFirst().connectionId());
                assertEquals(1, redis.adds.get() - redis.removes.get());
                roomManager.leave(room, "new");
                assertEquals(redis.adds.get(), redis.removes.get());
            }
        }
    }

    /** 两个管理器共享同一份本地成员注册表，与实际 Spring 装配一致。 */
    private static RoomManager createManager(
            RedisMessageListenerContainer redis,
            RoomMemberRegistry members
    ) {
        RedisRoomSubscriptionManager subscriptions = new RedisRoomSubscriptionManager(redis, members);
        return new RoomManager(members, subscriptions);
    }

    private static WebSocketConnection authenticated(WebSocketSession socket, UUID room) {
        WebSocketConnection pending = new WebSocketConnection(socket, Duration.ofSeconds(5), 100, JsonMapper.builder().build(), 30, Duration.ofMillis(30), new RecordingConnectionListener());
        assertTrue(pending.tryBeginAuthentication());
        RoomTicketBinding binding = new RoomTicketBinding(1L, UUID.randomUUID(), room);
        assertTrue(pending.tryCompleteAuthentication(binding));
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
