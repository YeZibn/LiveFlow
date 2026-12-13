package com.liveflow.api.room.kafka.consumer;

import static org.junit.jupiter.api.Assertions.*;

import com.liveflow.api.room.kafka.decoder.RoomMessageBatchDecoder;
import com.liveflow.core.room.broadcast.service.RoomBroadcastService;
import com.liveflow.core.room.message.model.RoomMessage;
import com.liveflow.infrastructure.room.message.codec.JacksonRoomMessageCodec;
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
    /** 负责业务消息和传输载荷之间的转换。 */
    private final JacksonRoomMessageCodec jacksonRoomMessageCodec = new JacksonRoomMessageCodec(JsonMapper.builder().build());
    /** 参与跨分区位点断言的测试分区。 */
    private final TopicPartition first = new TopicPartition("messages", 0);
    /** 参与跨分区位点断言的测试分区。 */
    private final TopicPartition second = new TopicPartition("messages", 1);
    /** 捕获提交的分区进度。 */
    private final Map<TopicPartition, OffsetAndMetadata> offsets = Map.of(
            first, new OffsetAndMetadata(5), second, new OffsetAndMetadata(10));

    /** 同一次拉取中包含一个坏消息和一个有效消息，两个分区都应推进。 */
    private ConsumerRecords<String, String> batch() {
        RoomMessage message = new RoomMessage(UUID.randomUUID(), UUID.randomUUID(), 1, 42, "测试", Instant.now());
        ConsumerRecord<String, String> invalid = new ConsumerRecord<>("messages", 0, 4, "bad", "{broken");
        ConsumerRecord<String, String> valid = new ConsumerRecord<>(
                "messages", 1, 9, message.roomId().toString(), jacksonRoomMessageCodec.encode(message));
        return new ConsumerRecords<>(Map.of(first, List.of(invalid), second, List.of(valid)), offsets);
    }

    /** 同步提交失败时不得继续执行即时广播。 */
    @Test
    void commitFailurePreventsRedisPublish() {
        try (var consumer = new MockConsumer<String, String>("latest") {
            /** 捕获或模拟同步提交结果以检查发布顺序。 */
            @Override
            public void commitSync(Map<TopicPartition, OffsetAndMetadata> positions) {
                throw new CommitFailedException();
            }
        }) {
            var listener = new RoomMessageBroadcastConsumer(new RoomMessageBatchDecoder(jacksonRoomMessageCodec),
                    new RoomBroadcastService(messages -> fail("提交失败后不能广播")));
            assertThrows(CommitFailedException.class, () -> listener.consume(batch(), consumer));
        }
    }

    /** 跨分区提交整批进度，只将解码成功的消息交给广播。 */
    @Test
    void commitsBothPartitionsBeforePublishingOnlyValidMessages() {
        try (var consumer = new MockConsumer<String, String>("latest")) {
            consumer.assign(List.of(first, second));
            AtomicInteger calls = new AtomicInteger();
            var listener = new RoomMessageBroadcastConsumer(new RoomMessageBatchDecoder(jacksonRoomMessageCodec),
                    new RoomBroadcastService(messages -> {
                        assertEquals(offsets, consumer.committed(offsets.keySet()));
                        assertEquals(1, messages.size());
                        calls.incrementAndGet();
                    }));
            listener.consume(batch(), consumer);
            assertEquals(1, calls.get());
        }
    }
}
