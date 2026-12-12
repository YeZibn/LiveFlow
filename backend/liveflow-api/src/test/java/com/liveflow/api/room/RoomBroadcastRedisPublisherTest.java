package com.liveflow.api.room;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.infrastructure.room.broadcast.RoomBroadcastMessage;
import com.liveflow.infrastructure.room.broadcast.RoomBroadcastRedisPublisher;

import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.SubscriptionListener;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

/** 验证 Pipeline 的频道路由、消息顺序和失败行为。 */
class RoomBroadcastRedisPublisherTest {
    @Test
    void emptyBatchDoesNotRequireRedisConnection() {
        RoomBroadcastRedisPublisher publisher = new RoomBroadcastRedisPublisher(new StringRedisTemplate());
        assertDoesNotThrow(() -> publisher.publishBatch(List.of()));
    }

    @Test
    void unavailableRedisFailsTheBatch() throws Exception {
        int unusedPort;
        try (ServerSocket socket = new ServerSocket(0)) { unusedPort = socket.getLocalPort(); }
        LettuceConnectionFactory factory = new LettuceConnectionFactory(
                new RedisStandaloneConfiguration("127.0.0.1", unusedPort),
                LettuceClientConfiguration.builder().commandTimeout(Duration.ofSeconds(1)).build());
        factory.afterPropertiesSet();
        factory.start();
        try {
            RoomBroadcastRedisPublisher publisher = new RoomBroadcastRedisPublisher(new StringRedisTemplate(factory));
            assertThrows(DataAccessException.class, () -> publisher.publishBatch(
                    List.of(new RoomBroadcastMessage(UUID.randomUUID(), "{}"))));
        } finally {
            factory.destroy();
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "LIVEFLOW_BROADCAST_REDIS_TEST", matches = "true")
    void pipelinePublishesToCorrectChannelsInCommandOrder() throws Exception {
        int port = Integer.parseInt(System.getenv().getOrDefault("LIVEFLOW_REDIS_PORT", "16379"));
        LettuceConnectionFactory factory = new LettuceConnectionFactory("127.0.0.1", port);
        factory.afterPropertiesSet();
        factory.start();
        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        container.setConnectionFactory(factory);
        container.setTaskExecutor(executor);
        container.afterPropertiesSet();
        container.start();
        UUID roomA = UUID.randomUUID(), roomB = UUID.randomUUID(), noListener = UUID.randomUUID();
        Receiver a = new Receiver(2), b = new Receiver(1);
        try {
            container.addMessageListener(a, new ChannelTopic("liveflow:room:messages:" + roomA));
            container.addMessageListener(b, new ChannelTopic("liveflow:room:messages:" + roomB));
            assertTrue(a.subscribed.await(3, TimeUnit.SECONDS));
            assertTrue(b.subscribed.await(3, TimeUnit.SECONDS));
            RoomBroadcastRedisPublisher publisher = new RoomBroadcastRedisPublisher(new StringRedisTemplate(factory));
            publisher.publishBatch(List.of(
                    new RoomBroadcastMessage(roomA, "第一条"),
                    new RoomBroadcastMessage(roomB, "房间B"),
                    new RoomBroadcastMessage(roomA, "第二条"),
                    new RoomBroadcastMessage(noListener, "无订阅者")));
            assertTrue(a.received.await(3, TimeUnit.SECONDS));
            assertTrue(b.received.await(3, TimeUnit.SECONDS));
            assertEquals(List.of("第一条", "第二条"), a.messages);
            assertEquals(List.of("房间B"), b.messages);
        } finally {
            container.destroy();
            executor.shutdownNow();
            factory.destroy();
        }
    }

    private static final class Receiver implements MessageListener, SubscriptionListener {
        private final CountDownLatch subscribed = new CountDownLatch(1);
        private final CountDownLatch received;
        private final List<String> messages = new CopyOnWriteArrayList<>();
        private Receiver(int count) { received = new CountDownLatch(count); }
        @Override public void onChannelSubscribed(byte[] channel, long count) { subscribed.countDown(); }
        @Override public void onMessage(Message message, byte[] pattern) {
            messages.add(new String(message.getBody(), StandardCharsets.UTF_8));
            received.countDown();
        }
    }
}
