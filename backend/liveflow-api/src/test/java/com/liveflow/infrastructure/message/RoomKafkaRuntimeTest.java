package com.liveflow.infrastructure.message;

import com.liveflow.core.room.message.RoomEvents;
import com.liveflow.core.room.message.RoomHistoryService;
import com.liveflow.core.room.message.RoomMessageFailure;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.BooleanSupplier;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaAdmin;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class RoomKafkaRuntimeTest {
    private final RoomKafkaSettings settings = new RoomKafkaSettings(mock(KafkaAdmin.class), (short) 1, 1,
            true, true, 10_000, 2_000, 1024);
    private final RoomMessageTopology topology = new RoomMessageTopology("test", 6);
    private final RoomKafkaProducer producer = mock(RoomKafkaProducer.class);
    private final RoomKafkaConsumerGroupRuntime consumers = mock(RoomKafkaConsumerGroupRuntime.class);
    private final RoomKafkaMaintenanceScheduler maintenance = mock(RoomKafkaMaintenanceScheduler.class);

    @Test
    void rollsBackPartialStartupAndKeepsTheOriginalFailure() throws Exception {
        var runtime = runtime();
        var startFailure = new IllegalStateException("Consumers start failed");
        var closeFailure = new IllegalStateException("Producer close failed");
        doThrow(startFailure).when(consumers).start();
        doThrow(closeFailure).when(producer).stop();

        var reported = assertThrows(IllegalStateException.class, runtime::start);
        assertThat(reported.getCause()).isSameAs(startFailure);
        assertThat(startFailure.getSuppressed()).containsExactly(closeFailure);
        assertThat(runtime.isRunning()).isFalse();
        var order = inOrder(runtime, producer, consumers, maintenance);
        order.verify(runtime).configureTopics();
        order.verify(producer).prepare();
        order.verify(consumers).start();
        order.verify(producer).closeAdmission();
        order.verify(maintenance).stop();
        order.verify(producer).stop();
        order.verify(consumers).stop();
        verify(producer, never()).openAdmission();
    }

    @Test
    void stopsOtherComponentsWhenOneCloseFailsAndIgnoresRepeatedStop() throws Exception {
        var runtime = runtime();
        runtime.start();
        assertThat(runtime.isRunning()).isTrue();
        doThrow(new IllegalStateException("Producer close failed")).when(producer).stop();

        runtime.stop();
        runtime.stop();

        assertThat(runtime.isRunning()).isFalse();
        var order = inOrder(producer, consumers, maintenance);
        order.verify(consumers).start();
        order.verify(maintenance).start();
        order.verify(producer).openAdmission();
        order.verify(producer).closeAdmission();
        order.verify(maintenance).stop();
        order.verify(producer).stop();
        order.verify(consumers).stop();
        verify(consumers, times(1)).stop();
    }

    @Test
    @SuppressWarnings("unchecked")
    void holdsProducerPermitUntilActualConfirmationAndReleasesItOnSyncFailure() throws Exception {
        var sender = new RoomKafkaProducer(settings, topology, JsonMapper.builder().build(), new SimpleMeterRegistry());
        var callbacks = new ArrayList<Callback>();
        try (var construction = mockConstruction(KafkaProducer.class, (client, context) ->
                when(client.send(any(ProducerRecord.class), any(Callback.class)))
                        .thenThrow(new KafkaException("同步失败"))
                        .thenAnswer(call -> {
                            callbacks.add(call.getArgument(1));
                            return null;
                        }))) {
            sender.prepare();
            sender.openAdmission();
            var event = new RoomEvents.Accepted(1, UUID.randomUUID().toString(), "1", UUID.randomUUID(),
                    "1", "观众", "测试", RoomEvents.UTC_MILLIS.format(Instant.now()));
            assertThrows(RoomMessageFailure.class, () -> sender.publish(event, sender.acquireSlot()));

            var actual = sender.publish(event, sender.acquireSlot());
            var httpWait = actual.copy().orTimeout(Duration.ofMillis(1).toMillis(), TimeUnit.MILLISECONDS);
            assertThatThrownBy(httpWait::join).isInstanceOf(CompletionException.class);
            assertThat(actual).isNotDone();
            for (int i = 1; i < 1024; i++) sender.publish(event, sender.acquireSlot());
            assertThat(callbacks).hasSize(1024);
            assertThrows(RoomMessageFailure.class, sender::acquireSlot);

            callbacks.getFirst().onCompletion(null, null);
            actual.get(2, TimeUnit.SECONDS);
            sender.publish(event, sender.acquireSlot());
            assertThat(callbacks).hasSize(1025);
            sender.stop();
            verify(construction.constructed().getFirst()).close(Duration.ofSeconds(3));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void enforcesConfiguredMaxInFlightLimit() {
        var customSettings = new RoomKafkaSettings(mock(KafkaAdmin.class), (short) 1, 1,
                true, true, 10_000, 2_000, 3);
        var sender = new RoomKafkaProducer(customSettings, topology, JsonMapper.builder().build(), new SimpleMeterRegistry());
        try (var ignored = mockConstruction(KafkaProducer.class)) {
            sender.prepare();
            sender.openAdmission();
            var first = sender.acquireSlot();
            var second = sender.acquireSlot();
            var third = sender.acquireSlot();
            assertThrows(RoomMessageFailure.class, sender::acquireSlot);

            first.release();
            var fourth = sender.acquireSlot();
            assertThrows(RoomMessageFailure.class, sender::acquireSlot);
            second.release();
            third.release();
            fourth.release();
            sender.stop();
        }
    }

    @Test
    void rejectsNonPositiveMaxInFlightSetting() {
        var kafka = mock(KafkaAdmin.class);
        assertThrows(IllegalArgumentException.class,
                () -> new RoomKafkaSettings(kafka, (short) 1, 1, true, true, 10_000, 2_000, 0));
        assertThrows(IllegalArgumentException.class,
                () -> new RoomKafkaSettings(kafka, (short) 1, 1, true, true, 10_000, 2_000, -1));
    }

    @Test
    @SuppressWarnings("unchecked")
    void broadcastPublishesDelayedValidEventOlderThanTenSeconds() {
        var json = JsonMapper.builder().build();
        var state = mock(RedisMessageState.class);
        var redis = mock(StringRedisTemplate.class);
        var connection = mock(RedisConnection.class);
        String roomId = UUID.randomUUID().toString();
        String channel = "test:liveflow:rooms:" + roomId + ":messages:v1";
        when(state.channel(roomId)).thenReturn(channel);
        when(redis.executePipelined(any(RedisCallback.class))).thenAnswer(inv -> {
            RedisCallback<Object> cb = inv.getArgument(0);
            cb.doInRedis(connection);
            return List.of(1L);
        });

        var groupRuntime = new RoomKafkaConsumerGroupRuntime(
                settings, topology, mock(RoomProcessingBlocks.class), mock(RoomHistoryService.class),
                state, redis, json, new SimpleMeterRegistry());
        var oldEvent = new RoomEvents.Accepted(1, roomId, "1", UUID.randomUUID(),
                "1", "观众", "延迟15秒的唯一弹幕",
                RoomEvents.UTC_MILLIS.format(Instant.now().minusSeconds(15)));
        String raw = json.writeValueAsString(oldEvent);

        groupRuntime.broadcast(List.of(new ConsumerRecord<>(topology.topic("accepted"), 0, 0L, roomId, raw)));

        verify(connection, times(1)).publish(
                eq(channel.getBytes(StandardCharsets.UTF_8)),
                any(byte[].class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void shutdownCancelsRestartAndAuthorizationFailureStaysStopped() throws Exception {
        var metrics = new SimpleMeterRegistry();
        var probe = mock(Admin.class);
        var result = mock(DescribeClusterResult.class);
        when(probe.describeCluster(any())).thenReturn(result);
        when(result.nodes()).thenReturn(KafkaFuture.completedFuture(List.of()));
        var released = new CountDownLatch(1);
        var enteringClose = new CountDownLatch(1);
        Consumer<String, String> broadcastClient = mock(Consumer.class);
        Consumer<String, String> historyClient = mock(Consumer.class);
        var topic = new TopicPartition(topology.topic("accepted"), 0);
        doAnswer(call -> {
            var listener = call.<ConsumerRebalanceListener>getArgument(1);
            listener.onPartitionsAssigned(List.of(topic));
            return null;
        }).when(broadcastClient).subscribe(anyList(), any(ConsumerRebalanceListener.class));
        when(broadcastClient.committed(eq(Set.of(topic)), any(Duration.class)))
                .thenThrow(new TimeoutException("模拟查询分区位点超时"));
        doAnswer(call -> {
            enteringClose.countDown();
            assertThat(released.await(5, TimeUnit.SECONDS)).isTrue();
            return null;
        }).when(broadcastClient).close(any(Duration.class));
        when(historyClient.poll(any(Duration.class))).thenThrow(new GroupAuthorizationException(topology.group("history")));
        var broadcastAttempts = new AtomicInteger();
        var historyAttempts = new AtomicInteger();
        var runtime = groupRuntime(settings, topology, mock(RoomHistoryService.class), metrics, config -> {
            if (topology.group("broadcast").equals(config.get(ConsumerConfig.GROUP_ID_CONFIG))) {
                broadcastAttempts.incrementAndGet();
                return broadcastClient;
            }
            historyAttempts.incrementAndGet();
            return historyClient;
        });
        try (var admins = mockStatic(Admin.class)) {
            admins.when(() -> Admin.create(settings.base)).thenReturn(probe);
            runtime.start();
        }
        try {
            assertThat(enteringClose.await(3, TimeUnit.SECONDS)).isTrue();
            runtime.supervise();
            assertThat(workerActive(metrics, "broadcast")).isZero();
            assertThat(broadcastAttempts).hasValue(1);
            released.countDown();
            await(() -> workerActive(metrics, "history") == 0);
            for (int round = 0; round < 5; round++) {
                runtime.supervise();
                Thread.sleep(40);
            }
            runtime.stopSupervision();
            Thread.sleep(1100);
            runtime.supervise();
            assertThat(broadcastAttempts).hasValue(1);
            assertThat(historyAttempts).hasValue(1);
        } finally {
            released.countDown();
            runtime.stop();
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "LIVEFLOW_AUTH_INTEGRATION", matches = "true")
    void consumerRebuildsAfterRealGroupRebalanceAndKeepsCommittedOffsets() throws Exception {
        String port = System.getenv().getOrDefault("LIVEFLOW_KAFKA_PORT", "19092");
        String broker = System.getenv().getOrDefault("LIVEFLOW_KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:" + port);
        var kafka = new KafkaAdmin(Map.of("bootstrap.servers", broker));
        var integrationSettings = new RoomKafkaSettings(kafka, (short) 1, 1, true, true, 10000, 2000, 1024);
        var integrationTopology = new RoomMessageTopology("rebuild-it-" + UUID.randomUUID().toString().substring(0, 8), 2);
        var topic = integrationTopology.topic("accepted");
        var historyGroup = integrationTopology.group("history");
        var metrics = new SimpleMeterRegistry();
        var history = mock(RoomHistoryService.class);
        var processed = new java.util.concurrent.CopyOnWriteArrayList<String>();
        when(history.append(anyList())).thenAnswer(call -> {
            List<RoomHistoryService.HistoryRecord> records = call.getArgument(0);
            processed.addAll(records.stream().map(record -> record.event().content()).toList());
            return new RoomHistoryService.AppendResult(records.stream().map(RoomHistoryService.HistoryRecord::event).toList(),
                    List.of());
        });
        var original = groupRuntime(integrationSettings, integrationTopology, history, new SimpleMeterRegistry(),
                RoomKafkaRuntimeTest::newConsumer);
        var inject = new AtomicBoolean(true);
        var failed = new CountDownLatch(1);
        var recovering = groupRuntime(integrationSettings, integrationTopology, history, metrics, config -> {
            var delegate = newConsumer(config);
            if (!historyGroup.equals(config.get(ConsumerConfig.GROUP_ID_CONFIG))) return delegate;
            // 故障注入只替换一次位点查询，分区分配、提交、读取都由真实 Kafka 完成。
            var client = spy(delegate);
            doAnswer(offsetCall -> {
                if (inject.compareAndSet(true, false)) {
                    failed.countDown();
                    throw new TimeoutException("注入再均衡期间的位点查询超时");
                }
                return offsetCall.callRealMethod();
            }).when(client).committed(org.mockito.ArgumentMatchers.<Set<TopicPartition>>any(), any(Duration.class));
            return client;
        });

        var initializer = new RoomKafkaRuntime(integrationSettings, integrationTopology, producer, original, maintenance);
        initializer.configureTopics();
        try (var sender = new KafkaProducer<>(kafka.getConfigurationProperties(), new StringSerializer(), new StringSerializer());
             var admin = Admin.create(kafka.getConfigurationProperties())) {
            original.start();
            await(original::consumersReady);
            for (int partition = 0; partition < 2; partition++) send(sender, topic, partition, "first-" + partition);
            await(() -> offsetsAtLeast(admin, historyGroup, topic, 1));
            recovering.start();
            await(() -> {
                recovering.supervise();
                return failed.getCount() == 0 && workerActive(metrics, "history") == 0;
            });
            assertThat(metrics.get("liveflow.room.messages.kafka.broker.reachable").gauge().value()).isEqualTo(1);
            await(() -> {
                recovering.supervise();
                return recovering.consumersReady()
                        && metrics.get("liveflow.room.messages.kafka.worker.restarts").tag("group", "history").counter().count() == 1;
            });
            for (int partition = 0; partition < 2; partition++) send(sender, topic, partition, "next-" + partition);
            await(() -> offsetsAtLeast(admin, historyGroup, topic, 2));
            assertThat(processed).containsExactlyInAnyOrder("first-0", "first-1", "next-0", "next-1");

            // 三个 worker 共享两个分区，某个成员可能为空但仍处于活动状态。
            var thirdMetrics = new SimpleMeterRegistry();
            var third = groupRuntime(integrationSettings, integrationTopology, history, thirdMetrics,
                    RoomKafkaRuntimeTest::newConsumer);
            try {
                third.start();
                await(() -> kafkaMembers(admin, historyGroup) == 3);
                assertThat(workerActive(metrics, "history")).isEqualTo(1);
                assertThat(workerActive(thirdMetrics, "history")).isEqualTo(1);
            } finally {
                third.stop();
            }
            recovering.stop();
            original.stop();
            await(() -> kafkaMembers(admin, historyGroup) == 0);

            var broken = new TopicPartition(topic, 0);
            var healthy = new TopicPartition(topic, 1);
            admin.alterConsumerGroupOffsets(historyGroup, Map.of(broken, new OffsetAndMetadata(99))).all()
                    .get(5, TimeUnit.SECONDS);
            var blocked = java.util.concurrent.ConcurrentHashMap.<Integer>newKeySet();
            var blocks = mock(RoomProcessingBlocks.class);
            when(blocks.partitions(historyGroup, topic)).thenAnswer(call -> Set.copyOf(blocked));
            doAnswer(call -> { blocked.add(0); return null; }).when(blocks)
                    .record(historyGroup, topic, 0, "", "OFFSET_OUT_OF_RANGE", 99L);
            var fenced = groupRuntime(integrationSettings, integrationTopology, blocks, history,
                    new SimpleMeterRegistry(), RoomKafkaRuntimeTest::newConsumer);
            try {
                fenced.start();
                await(() -> blocked.contains(0));
                send(sender, topic, 1, "healthy");
                await(() -> groupOffsets(admin, historyGroup).get(healthy).offset() >= 3);
                assertThat(groupOffsets(admin, historyGroup).get(broken).offset()).isEqualTo(99);
                assertThat(processed).containsExactlyInAnyOrder("first-0", "first-1", "next-0", "next-1", "healthy");
            } finally {
                fenced.stop();
            }
        } finally {
            recovering.stop();
            original.stop();
        }
    }

    private static RoomKafkaConsumerGroupRuntime groupRuntime(RoomKafkaSettings settings, RoomMessageTopology topology,
            RoomHistoryService history, SimpleMeterRegistry metrics,
            Function<Map<String, Object>, Consumer<String, String>> factory) {
        return groupRuntime(settings, topology, mock(RoomProcessingBlocks.class), history, metrics, factory);
    }

    private static RoomKafkaConsumerGroupRuntime groupRuntime(RoomKafkaSettings settings, RoomMessageTopology topology,
            RoomProcessingBlocks blocks, RoomHistoryService history, SimpleMeterRegistry metrics,
            Function<Map<String, Object>, Consumer<String, String>> factory) {
        var redis = mock(StringRedisTemplate.class);
        when(redis.executePipelined(any(RedisCallback.class))).thenReturn(List.of(1L));
        var state = mock(RedisMessageState.class);
        when(state.channel(anyString())).thenReturn("test-channel");
        return new RoomKafkaConsumerGroupRuntime(settings, topology, blocks,
                history, state, redis, JsonMapper.builder().build(), metrics, factory);
    }

    private static Consumer<String, String> newConsumer(Map<String, Object> config) {
        return new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer());
    }

    private static void send(KafkaProducer<String, String> sender, String topic, int partition, String content)
            throws Exception {
        String room = UUID.randomUUID().toString();
        var event = new RoomEvents.Accepted(1, room, "1", UUID.randomUUID(), "1", "观众", content,
                RoomEvents.UTC_MILLIS.format(Instant.now()));
        sender.send(new ProducerRecord<>(topic, partition, room, JsonMapper.builder().build().writeValueAsString(event)))
                .get(5, TimeUnit.SECONDS);
    }

    private static boolean offsetsAtLeast(Admin admin, String group, String topic, long minimum) {
        var offsets = groupOffsets(admin, group);
        return java.util.stream.IntStream.range(0, 2).allMatch(partition -> {
            var offset = offsets.get(new TopicPartition(topic, partition));
            return offset != null && offset.offset() >= minimum;
        });
    }

    private static Map<TopicPartition, OffsetAndMetadata> groupOffsets(Admin admin, String group) {
        try {
            return admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
        } catch (Exception failure) {
            throw new AssertionError(failure);
        }
    }

    private static int kafkaMembers(Admin admin, String group) {
        try {
            return admin.describeConsumerGroups(List.of(group)).describedGroups().get(group)
                    .get(5, TimeUnit.SECONDS).members().size();
        } catch (Exception failure) {
            throw new AssertionError(failure);
        }
    }

    private static double workerActive(SimpleMeterRegistry metrics, String role) {
        return metrics.get("liveflow.room.messages.kafka.worker.active").tag("group", role).gauge().value();
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("等待 Kafka 状态推进").isLessThan(deadline);
            Thread.sleep(30);
        }
    }

    private RoomKafkaRuntime runtime() throws Exception {
        var runtime = spy(new RoomKafkaRuntime(settings, topology, producer, consumers, maintenance));
        doNothing().when(runtime).configureTopics();
        return runtime;
    }
}
