package com.liveflow.infrastructure.room.kafka.consumer;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.infrastructure.room.kafka.codec.RoomMessageCodec;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** 用可控制提交结果的 Kafka 客户端检查多分区位点和失败边界。 */
class RoomMessageBroadcastConsumerTest {
    private final RoomMessageCodec codec = new RoomMessageCodec(JsonMapper.builder().build());
    private final TopicPartition first = new TopicPartition("messages", 0);
    private final TopicPartition second = new TopicPartition("messages", 1);
    private final Map<TopicPartition, OffsetAndMetadata> offsets = Map.of(
            first, new OffsetAndMetadata(5), second, new OffsetAndMetadata(10));

    /** 同一次拉取中包含一个坏消息和一个有效消息，两个分区都应推进。 */
    private ConsumerRecords<String, String> batch() {
        RoomMessage message = new RoomMessage(UUID.randomUUID(), UUID.randomUUID(), 1, 42, "测试", Instant.now());
        ConsumerRecord<String, String> invalid = new ConsumerRecord<>("messages", 0, 4, "bad", "{broken");
        ConsumerRecord<String, String> valid = new ConsumerRecord<>(
                "messages", 1, 9, message.roomId().toString(), codec.encode(message));
        return new ConsumerRecords<>(Map.of(first, List.of(invalid), second, List.of(valid)), offsets);
    }

    @Test
    void commitFailurePreventsRedisPublish() {
        try (var consumer = new MockConsumer<String, String>("latest") {
            @Override
            public void commitSync(Map<TopicPartition, OffsetAndMetadata> positions) {
                throw new CommitFailedException();
            }
        }) {
            var listener = new RoomMessageBroadcastConsumer(codec, messages -> fail("提交失败后不能广播"));
            assertThrows(CommitFailedException.class, () -> listener.consume(batch(), consumer));
        }
    }

    @Test
    void commitsBothPartitionsBeforePublishingOnlyValidMessages() {
        try (var consumer = new MockConsumer<String, String>("latest")) {
            consumer.assign(List.of(first, second));
            AtomicInteger calls = new AtomicInteger();
            var listener = new RoomMessageBroadcastConsumer(codec, messages -> {
                assertEquals(offsets, consumer.committed(offsets.keySet()));
                assertEquals(1, messages.size());
                calls.incrementAndGet();
            });
            listener.consume(batch(), consumer);
            assertEquals(1, calls.get());
        }
    }
}
