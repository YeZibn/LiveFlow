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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** 管理广播与历史两个独立确认的正式消费组。 */
@Component
public final class RoomKafkaConsumerGroupRuntime {
    private static final Logger LOG = LoggerFactory.getLogger(RoomKafkaConsumerGroupRuntime.class);
    private static final int MAX_BACKOFF_SECONDS = 8;
    private static final long HEALTHY_PERIOD = Duration.ofSeconds(30).toNanos();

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
    private final Function<Map<String, Object>, Consumer<String, String>> consumerFactory;
    private final List<Role> roles;
    private final AtomicInteger brokerReachable = new AtomicInteger(-1);
    private Admin brokerProbe;
    private boolean supervising;

    @Autowired
    RoomKafkaConsumerGroupRuntime(RoomKafkaSettings settings, RoomMessageTopology topology,
            RoomProcessingBlocks blocks, RoomHistoryService history, RedisMessageState state,
            StringRedisTemplate redis, JsonMapper json, MeterRegistry metrics) {
        this(settings, topology, blocks, history, state, redis, json, metrics,
                config -> new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer()));
    }

    RoomKafkaConsumerGroupRuntime(RoomKafkaSettings settings, RoomMessageTopology topology,
            RoomProcessingBlocks blocks, RoomHistoryService history, RedisMessageState state,
            StringRedisTemplate redis, JsonMapper json, MeterRegistry metrics,
            Function<Map<String, Object>, Consumer<String, String>> consumerFactory) {
        this.settings = settings;
        this.topology = topology;
        this.blocks = blocks;
        this.history = history;
        this.state = state;
        this.redis = redis;
        this.metrics = metrics;
        this.consumerFactory = consumerFactory;
        codec = new RoomEventCodec(json);
        broadcast = RoomKafkaMetrics.stage(metrics, "broadcast");
        storage = RoomKafkaMetrics.stage(metrics, "persisted");
        broadcastPoison = metrics.counter("liveflow.room.messages.poison", "group", "broadcast");
        historyPoison = metrics.counter("liveflow.room.messages.poison", "group", "history");
        metrics.gauge("liveflow.room.messages.kafka.broker.reachable", brokerReachable);
        roles = List.of(new Role("broadcast", this::broadcast), new Role("history", this::persistHistory));
    }

    synchronized void start() {
        brokerProbe = Admin.create(settings.base);
        roles.forEach(Role::start);
        supervising = true;
        checkBroker();
    }

    @Scheduled(fixedDelay = 250)
    synchronized void supervise() {
        if (!supervising) return;
        long now = System.nanoTime();
        roles.forEach(role -> role.supervise(now));
    }

    @Scheduled(fixedDelay = 5000)
    synchronized void checkBroker() {
        if (brokerProbe == null) return;
        Admin probe = brokerProbe;
        probe.describeCluster(new DescribeClusterOptions().timeoutMs(2000)).nodes().whenComplete((nodes, failure) -> {
            synchronized (this) {
                if (brokerProbe == probe) brokerReachable.set(failure == null && !nodes.isEmpty() ? 1 : 0);
            }
        });
    }

    /** @return 两个职责已加入消费组；本实例可没有分区。 */
    public boolean consumersReady() {
        return roles.stream().allMatch(Role::ready);
    }

    @EventListener(ContextClosedEvent.class)
    synchronized void stopSupervision() {
        supervising = false;
    }

    void stop() {
        Admin probe;
        synchronized (this) {
            supervising = false;
            probe = brokerProbe;
            brokerProbe = null;
            brokerReachable.set(-1);
        }
        RuntimeException failure = null;
        for (var role : roles) {
            try {
                role.stop();
            } catch (RuntimeException closeFailure) {
                if (failure == null) failure = closeFailure;
                else if (closeFailure != failure) failure.addSuppressed(closeFailure);
            }
        }
        if (probe != null) probe.close(Duration.ofSeconds(1));
        if (failure != null) throw failure;
    }

    private final class Role {
        private final String group;
        private final RoomKafkaConsumer.BatchHandler handler;
        private final RoomKafkaConsumerMetrics progress;
        private final Counter restarts;
        private final Map<TopicPartition, RoomKafkaConsumer.Fault> unsaved = new HashMap<>();
        private volatile RoomKafkaConsumer worker;
        private long startedAt;
        private long retryAt;
        private int backoffSeconds;
        private boolean halted;

        private Role(String name, RoomKafkaConsumer.BatchHandler handler) {
            this.group = topology.group(name);
            this.handler = handler;
            this.progress = new RoomKafkaConsumerMetrics(metrics, name, topology.partitions());
            this.restarts = metrics.counter("liveflow.room.messages.kafka.worker.restarts", "group", name);
            metrics.gauge("liveflow.room.messages.kafka.worker.active",
                    io.micrometer.core.instrument.Tags.of("group", name), this, role -> role.active() ? 1 : 0);
        }

        private boolean active() {
            var current = worker;
            return current != null && current.active();
        }

        private boolean ready() {
            var current = worker;
            return current != null && current.ready();
        }

        private void start() {
            backoffSeconds = 0;
            halted = false;
            if (worker != null && !worker.terminated()) {
                throw new IllegalStateException("旧弹幕消费者尚未退出 " + group);
            }
            try {
                createWorker();
            } catch (RuntimeException failure) {
                worker = null;
                handleExit(failure, System.nanoTime());
            }
        }

        private void createWorker() {
            var client = consumerFactory.apply(RoomKafkaConsumer.config(settings.consumerBase, group));
            worker = new RoomKafkaConsumer(client, group, topology.topic("accepted"),
                    blocks, handler, progress, unsaved);
            startedAt = System.nanoTime();
        }

        private void supervise(long now) {
            if (halted) return;
            if (worker != null) {
                if (!worker.terminated()) {
                    if (worker.ready() && now - startedAt >= HEALTHY_PERIOD) backoffSeconds = 0;
                    return;
                }
                RuntimeException failure = worker.exitFailure();
                worker = null;
                handleExit(failure, now);
                return;
            }
            if (now - retryAt < 0) return;
            try {
                createWorker();
                restarts.increment();
            } catch (RuntimeException failure) {
                handleExit(failure, now);
            }
        }

        private void handleExit(RuntimeException failure, long now) {
            if (failure != null && RoomKafkaConsumer.isTransient(failure)) {
                backoffSeconds = backoffSeconds == 0 ? 1 : Math.min(backoffSeconds * 2, MAX_BACKOFF_SECONDS);
                retryAt = now + Duration.ofSeconds(backoffSeconds).toNanos();
                LOG.warn("弹幕消费者将重建 group={} delaySeconds={}", group, backoffSeconds, failure);
            } else {
                halted = true;
                LOG.error("弹幕消费者退出，需人工处置 group={}", group, failure);
            }
        }

        private void stop() {
            var current = worker;
            if (current != null) {
                current.close();
                worker = null;
            }
        }
    }

    /**
     * 广播消费组批处理逻辑：
     * 1. 单条解码失败的毒丸消息直接记录日志与指标后跳过，不阻断同分区其他房间。
     * 2. 不按跨机墙钟跳过延迟消息（由下游 WebSocket 连接层基于本机单调时钟与双水位队列统一承担丢旧保新）。
     * 3. 通过 Redis Pipeline 一次网络往返批量 PUBLISH，避免单消费线程逐条同步等待 RTT。
     */
    void broadcast(List<ConsumerRecord<String, String>> records) {
        record PendingPublish(byte[] channel, byte[] payload, Instant sent) {}
        List<PendingPublish> batch = new ArrayList<>(records.size());
        for (var record : records) {
            Accepted event = decodeOrSkip(record, "broadcast", broadcastPoison);
            if (event == null) continue;
            Instant sent = Instant.parse(event.sentAt());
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
