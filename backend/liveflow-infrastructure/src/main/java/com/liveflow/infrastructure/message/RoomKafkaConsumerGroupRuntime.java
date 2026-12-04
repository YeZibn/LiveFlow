package com.liveflow.infrastructure.message;

import com.liveflow.core.room.message.RoomEvents.Accepted;
import com.liveflow.core.room.message.RoomHistoryService;
import com.liveflow.core.room.message.RoomHistoryService.HistoryRecord;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** 管理广播与历史两个独立确认的正式消费组。 */
@Component
public final class RoomKafkaConsumerGroupRuntime {
    private static final Logger LOG = LoggerFactory.getLogger(RoomKafkaConsumerGroupRuntime.class);
    private final RoomKafkaSettings settings;
    private final RoomMessageTopology topology;
    private final RoomProcessingBlocks blocks;
    private final RoomHistoryService history;
    private final RedisMessageState state;
    private final StringRedisTemplate redis;
    private final RoomEventCodec codec;
    private final MeterRegistry metrics;
    private final Timer broadcast;
    private final Timer storage;
    private final Counter broadcastPoison;
    private final Counter historyPoison;
    private final List<RoomKafkaConsumer> consumers = new ArrayList<>();

    RoomKafkaConsumerGroupRuntime(RoomKafkaSettings settings, RoomMessageTopology topology,
            RoomProcessingBlocks blocks, RoomHistoryService history, RedisMessageState state,
            StringRedisTemplate redis, JsonMapper json, MeterRegistry metrics) {
        this.settings = settings;
        this.topology = topology;
        this.blocks = blocks;
        this.history = history;
        this.state = state;
        this.redis = redis;
        this.metrics = metrics;
        codec = new RoomEventCodec(json);
        broadcast = RoomKafkaMetrics.stage(metrics, "broadcast");
        storage = RoomKafkaMetrics.stage(metrics, "persisted");
        broadcastPoison = metrics.counter("liveflow.room.messages.poison", "group", "broadcast");
        historyPoison = metrics.counter("liveflow.room.messages.poison", "group", "history");
    }

    void start() {
        startConsumer("broadcast", "accepted", this::broadcast);
        startConsumer("history", "accepted", this::persistHistory);
    }

    private RoomKafkaConsumer startConsumer(String role, String sourceTopic, RoomKafkaConsumer.BatchHandler handler) {
        var worker = new RoomKafkaConsumer(settings.consumerBase, topology.group(role), role,
                topology.topic(sourceTopic), topology.partitions(), metrics, blocks, handler);
        consumers.add(worker);
        return worker;
    }

    /** @return 广播与历史消费组是否均已加入组并开始运行 */
    public boolean consumersReady() {
        return !consumers.isEmpty() && consumers.stream().allMatch(RoomKafkaConsumer::ready);
    }

    void stop() {
        RuntimeException failure = null;
        for (var consumer : consumers) {
            try {
                consumer.close();
            } catch (RuntimeException closeFailure) {
                if (failure == null) failure = closeFailure;
                else if (closeFailure != failure) failure.addSuppressed(closeFailure);
            }
        }
        consumers.clear();
        if (failure != null) throw failure;
    }

    /**
     * 广播消费组批处理逻辑：
     * 1. 单条解码失败的毒丸消息直接记录日志与指标后跳过，不阻断同分区其他房间。
     * 2. 跳过超过 10 秒实时新鲜窗口的积压旧消息（由前端增量历史补拉兜底，避免断网恢复后突发刷屏）。
     * 3. 通过 Redis Pipeline 一次网络往返批量 PUBLISH，避免单消费线程逐条同步等待 RTT。
     */
    private void broadcast(List<ConsumerRecord<String, String>> records) {
        record PendingPublish(byte[] channel, byte[] payload, Instant sent) {}
        List<PendingPublish> batch = new ArrayList<>(records.size());
        Instant now = Instant.now();
        for (var record : records) {
            Accepted event = decodeOrSkip(record, "broadcast", broadcastPoison);
            if (event == null) continue;
            Instant sent = Instant.parse(event.sentAt());
            if (sent.plusSeconds(10).isBefore(now)) continue;
            batch.add(new PendingPublish(
                    state.channel(event.roomId()).getBytes(StandardCharsets.UTF_8),
                    codec.encodeLive(event).getBytes(StandardCharsets.UTF_8),
                    sent));
        }
        if (batch.isEmpty()) return;
        // 使用 Redis Pipeline 批量 PUBLISH，避免单消费线程逐条等待网络 RTT。
        List<Object> results = redis.executePipelined((RedisCallback<Object>) connection -> {
            for (var item : batch) {
                connection.publish(item.channel(), item.payload());
            }
            return null;
        });
        if (results.size() != batch.size()) {
            throw new IllegalStateException("Redis 管道发布结果不完整");
        }
        Instant finished = Instant.now();
        for (var item : batch) {
            broadcast.record(Duration.between(item.sent(), finished).abs());
        }
    }

    /**
     * 历史消费组批处理逻辑：
     * 1. 先过滤掉单条无法解码的毒丸消息（仅记日志与指标，不触发整分区阻断）。
     * 2. 有效批次交给 RoomHistoryService.append 在单个 MySQL 事务内完成双键幂等插入与水位推进，
     *    事务提交成功后外层消费循环才会提交 Kafka offset。
     */
    private void persistHistory(List<ConsumerRecord<String, String>> records) {
        List<HistoryRecord> events = new ArrayList<>(records.size());
        for (var record : records) {
            Accepted event = decodeOrSkip(record, "history", historyPoison);
            if (event != null) {
                events.add(new HistoryRecord(event, record.offset()));
            }
        }
        if (events.isEmpty()) return;
        var result = history.append(events);
        var first = records.getFirst();
        for (var conflict : result.conflicts()) {
            String kind = conflict.sequenceMatch() == null ? "message_id"
                    : conflict.messageIdMatch() == null ? "room_sequence" : "both";
            var event = conflict.record().event();
            metrics.counter("liveflow.room.messages.history.conflicts", "kind", kind).increment();
            LOG.warn("跳过弹幕历史冲突 group={} topic={} partition={} offset={} room={} sequence={} "
                            + "incomingMessageId={} sequenceMatch={} messageIdMatch={}",
                    topology.group("history"), first.topic(), first.partition(), conflict.record().offset(), event.roomId(),
                    event.roomSeq(), event.messageId(), conflict.sequenceMatch(), conflict.messageIdMatch());
        }
        Instant now = Instant.now();
        result.inserted().forEach(event -> storage.record(Duration.between(Instant.parse(event.sentAt()), now).abs()));
    }

    /**
     * 解码单条 accepted 事件；遇到损坏 JSON、版本不符或字段非法时记录定位信息并递增毒丸计数，
     * 返回 null 由调用方单条跳过，避免坏消息连坐同分区内的其他房间。
     */
    private Accepted decodeOrSkip(ConsumerRecord<String, String> record, String group, Counter poisonCounter) {
        try {
            return codec.accepted(record.key(), record.value());
        } catch (RuntimeException failure) {
            poisonCounter.increment();
            LOG.error("跳过无法解码的弹幕毒丸消息 group={} topic={} partition={} offset={} error={}",
                    topology.group(group), record.topic(), record.partition(), record.offset(),
                    failure.getClass().getSimpleName());
            return null;
        }
    }
}
