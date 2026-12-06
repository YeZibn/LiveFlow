package com.liveflow.infrastructure.message;

import com.liveflow.core.room.message.RoomEvents.Accepted;
import com.liveflow.core.room.message.RoomMessageFailure;
import com.liveflow.core.room.message.RoomMessagePorts.Producer;
import com.liveflow.core.room.message.RoomMessagePorts.PublishSlot;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import static com.liveflow.core.resilience.RoomMessageCircuitBreaker.Dependency.KAFKA;
import static com.liveflow.core.room.message.RoomMessageFailure.Code.*;

/** 持有幂等生产者，前置预占并发名额并直写 accepted 主题。 */
@Component
public final class RoomKafkaProducer implements Producer {
    private final RoomKafkaSettings settings;
    private final RoomMessageTopology topology;
    private final String topic;
    private final JsonMapper json;
    private final Timer enqueue;
    private final Semaphore available;
    private volatile KafkaProducer<String, String> producer;
    private volatile boolean running;

    RoomKafkaProducer(RoomKafkaSettings settings, RoomMessageTopology topology,
            JsonMapper json, MeterRegistry metrics) {
        this.settings = settings;
        this.topology = topology;
        this.topic = topology.topic("accepted");
        this.json = json;
        this.available = new Semaphore(settings.maxInFlight);
        enqueue = RoomKafkaMetrics.stage(metrics, "enqueue");
    }

    /** 准备客户端，全部组件启动后才开放发送。 */
    void prepare() {
        Map<String, Object> producerConfig = new HashMap<>(settings.base);
        producerConfig.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        producerConfig.put(ProducerConfig.ACKS_CONFIG, "all");
        producerConfig.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 500);
        producerConfig.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 1500);
        producerConfig.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 2500);
        producer = new KafkaProducer<>(producerConfig, new StringSerializer(), new StringSerializer());
    }

    void openAdmission() {
        running = true;
    }

    void closeAdmission() {
        running = false;
    }

    void stop() {
        closeAdmission();
        var client = producer;
        producer = null;
        if (client != null) client.close(Duration.ofSeconds(3));
    }

    /**
     * 前置检查停写标志与本机在途并发上限（默认 1024，可通过 liveflow.room-messages.v2.max-in-flight 配置）。
     * 在进入 Redis 预约前预占名额，避免本机过载时误扣用户的 10 秒冷却。
     * 返回的 PublishSlot 内部使用 AtomicBoolean 保证无论经由同步失败、回滚还是异步回调都只释放一次。
     */
    @Override
    public PublishSlot acquireSlot() {
        if (!settings.enabled || !settings.accepting) {
            throw new RoomMessageFailure(ROOM_MESSAGES_UNAVAILABLE);
        }
        if (!running || producer == null) {
            throw RoomMessageFailure.dependency(ROOM_MESSAGES_UNAVAILABLE, KAFKA, null);
        }
        if (!available.tryAcquire()) {
            throw new RoomMessageFailure(ROOM_MESSAGES_UNAVAILABLE);
        }
        var released = new AtomicBoolean(false);
        return () -> {
            if (released.compareAndSet(false, true)) {
                available.release();
            }
        };
    }

    /**
     * 将已定序的正式事件直写 accepted 主题（按 roomId 路由至固定分区），并接管 slot 的释放生命周期：
     * - 进入 KafkaProducer.send 之前的同步异常：立即释放 slot 并抛出 ROOM_MESSAGES_UNAVAILABLE（上游可安全回滚冷却与预约）。
     * - KafkaProducer.send 同步抛出 KafkaException：可能已部分入队，抛出 MESSAGE_SUBMISSION_UNKNOWN（不回滚）。
     * - 异步 Broker 回调：切换到虚拟线程再释放 slot 与完成 Future，避免熔断器锁竞争阻塞单一 Kafka Sender I/O 线程。
     */
    @Override
    public CompletableFuture<Void> publish(Accepted event, PublishSlot slot) {
        KafkaProducer<String, String> current = producer;
        if (!settings.enabled || !settings.accepting) {
            slot.release();
            throw new RoomMessageFailure(ROOM_MESSAGES_UNAVAILABLE);
        }
        if (!running || current == null) {
            slot.release();
            throw RoomMessageFailure.dependency(ROOM_MESSAGES_UNAVAILABLE, KAFKA, null);
        }
        String payload;
        try {
            payload = json.writeValueAsString(event);
        } catch (RuntimeException failure) {
            slot.release();
            throw new RoomMessageFailure(ROOM_MESSAGES_UNAVAILABLE);
        }

        var result = new CompletableFuture<Void>();
        long started = System.nanoTime();
        try {
            current.send(new ProducerRecord<>(topic, topology.partition(event.roomId()), event.roomId(), payload),
                    (metadata, failure) -> Thread.startVirtualThread(() -> {
                        // 在独立虚拟线程完成回调，避免熔断器锁竞争阻塞单一 Kafka Sender I/O 线程。
                        slot.release();
                        if (failure == null) {
                            enqueue.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
                            result.complete(null);
                        } else {
                            result.completeExceptionally(
                                    RoomMessageFailure.dependency(MESSAGE_SUBMISSION_UNKNOWN, KAFKA, failure));
                        }
                    }));
        } catch (RuntimeException failure) {
            slot.release();
            throw switch (failure) {
                case KafkaException kafkaFailure ->
                        RoomMessageFailure.dependency(MESSAGE_SUBMISSION_UNKNOWN, KAFKA, kafkaFailure);
                case IllegalStateException closed ->
                        RoomMessageFailure.dependency(ROOM_MESSAGES_UNAVAILABLE, KAFKA, closed);
                default -> new RoomMessageFailure(ROOM_MESSAGES_UNAVAILABLE);
            };
        }
        return result;
    }
}
