package com.liveflow.infrastructure.room.broadcast.redis.publisher;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.broadcast.exception.RoomBroadcastException;
import com.liveflow.core.room.broadcast.model.RoomBroadcastMessage;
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
class RedisRoomBroadcastPublisherTest {
    /** 空批次无需取得 Redis 连接。 */
    @Test
    void emptyBatchDoesNotRequireRedisConnection() {
        RedisRoomBroadcastPublisher redisRoomBroadcastPublisher = new RedisRoomBroadcastPublisher(new StringRedisTemplate());
        assertDoesNotThrow(() -> redisRoomBroadcastPublisher.publishBatch(List.of()));
    }

    /** Redis 不可用时整批发布应报告失败。 */
    @Test
    void unavailableRedisFailsTheBatch() throws Exception {
        int unusedPort;
        try (ServerSocket socket = new ServerSocket(0)) { unusedPort = socket.getLocalPort(); }
        LettuceConnectionFactory lettuceConnectionFactory = new LettuceConnectionFactory(
                new RedisStandaloneConfiguration("127.0.0.1", unusedPort),
                LettuceClientConfiguration.builder().commandTimeout(Duration.ofSeconds(1)).build());
        lettuceConnectionFactory.afterPropertiesSet();
        lettuceConnectionFactory.start();
        try {
            RedisRoomBroadcastPublisher redisRoomBroadcastPublisher = new RedisRoomBroadcastPublisher(new StringRedisTemplate(lettuceConnectionFactory));
            assertThrows(RoomBroadcastException.class, () -> redisRoomBroadcastPublisher.publishBatch(
                    List.of(new RoomBroadcastMessage(UUID.randomUUID(), "{}"))));
        } finally {
            lettuceConnectionFactory.destroy();
        }
    }

    /** 核对流水线发布的目标频道及各频道接收顺序。 */
    @Test
    @EnabledIfEnvironmentVariable(named = "LIVEFLOW_BROADCAST_REDIS_TEST", matches = "true")
    void pipelinePublishesToCorrectChannelsInCommandOrder() throws Exception {
        int port = Integer.parseInt(System.getenv().getOrDefault("LIVEFLOW_REDIS_PORT", "16379"));
        LettuceConnectionFactory lettuceConnectionFactory = new LettuceConnectionFactory("127.0.0.1", port);
        lettuceConnectionFactory.afterPropertiesSet();
        lettuceConnectionFactory.start();
        RedisMessageListenerContainer redisMessageListenerContainer = new RedisMessageListenerContainer();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        redisMessageListenerContainer.setConnectionFactory(lettuceConnectionFactory);
        redisMessageListenerContainer.setTaskExecutor(executor);
        redisMessageListenerContainer.afterPropertiesSet();
        redisMessageListenerContainer.start();
        UUID roomA = UUID.randomUUID(), roomB = UUID.randomUUID(), noListener = UUID.randomUUID();
        Receiver a = new Receiver(2), b = new Receiver(1);
        try {
            redisMessageListenerContainer.addMessageListener(a, new ChannelTopic("liveflow:room:messages:" + roomA));
            redisMessageListenerContainer.addMessageListener(b, new ChannelTopic("liveflow:room:messages:" + roomB));
            assertTrue(a.subscribed.await(3, TimeUnit.SECONDS));
            assertTrue(b.subscribed.await(3, TimeUnit.SECONDS));
            RedisRoomBroadcastPublisher redisRoomBroadcastPublisher = new RedisRoomBroadcastPublisher(new StringRedisTemplate(lettuceConnectionFactory));
            redisRoomBroadcastPublisher.publishBatch(List.of(
                    new RoomBroadcastMessage(roomA, "第一条"),
                    new RoomBroadcastMessage(roomB, "房间B"),
                    new RoomBroadcastMessage(roomA, "第二条"),
                    new RoomBroadcastMessage(noListener, "无订阅者")));
            assertTrue(a.received.await(3, TimeUnit.SECONDS));
            assertTrue(b.received.await(3, TimeUnit.SECONDS));
            assertEquals(List.of("第一条", "第二条"), a.messages);
            assertEquals(List.of("房间B"), b.messages);
        } finally {
            redisMessageListenerContainer.destroy();
            executor.shutdownNow();
            lettuceConnectionFactory.destroy();
        }
    }

    /** 在订阅确认之后收集频道消息，供测试线程断言。 */
    private static final class Receiver implements MessageListener, SubscriptionListener {
        /** 频道确认后允许测试线程发送消息。 */
        private final CountDownLatch subscribed = new CountDownLatch(1);
        /** 等待预期频道消息全部到达。 */
        private final CountDownLatch received;
        /** 用于核对消息处理结果的测试对象。 */
        private final List<String> messages = new CopyOnWriteArrayList<>();
        /** 按预期接收条数初始化倒计时，避免测试依赖固定睡眠。 */
        private Receiver(int count) { received = new CountDownLatch(count); }
        /** 释放订阅确认信号，避免在监听器就绪前发布测试消息。 */
        @Override public void onChannelSubscribed(byte[] channel, long count) { subscribed.countDown(); }
        /** 收集频道实际收到的内容供测试线程检查。 */
        @Override public void onMessage(Message message, byte[] pattern) {
            messages.add(new String(message.getBody(), StandardCharsets.UTF_8));
            received.countDown();
        }
    }
}
