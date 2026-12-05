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
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.Test;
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
            true, true, 10_000, 2_000);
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
            for (int i = 1; i < 256; i++) sender.publish(event, sender.acquireSlot());
            assertThat(callbacks).hasSize(256);
            assertThrows(RoomMessageFailure.class, sender::acquireSlot);

            callbacks.getFirst().onCompletion(null, null);
            actual.get(2, TimeUnit.SECONDS);
            sender.publish(event, sender.acquireSlot());
            assertThat(callbacks).hasSize(257);
            sender.stop();
            verify(construction.constructed().getFirst()).close(Duration.ofSeconds(3));
        }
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

    private RoomKafkaRuntime runtime() throws Exception {
        var runtime = spy(new RoomKafkaRuntime(settings, topology, producer, consumers, maintenance));
        doNothing().when(runtime).configureTopics();
        return runtime;
    }
}
